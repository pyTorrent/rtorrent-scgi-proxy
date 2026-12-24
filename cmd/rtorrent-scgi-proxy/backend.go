package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"sync"
	"syscall"
	"time"
)

const (
	// A client that gave up after waiting this long says as much about the backend as a timeout.
	abandonedIsFailureAfter = 3 * time.Second
	probeCacheTTL           = 5 * time.Second
	dialRetryDelay          = 50 * time.Millisecond
)

type outcome int

const (
	outcomeNeutral outcome = iota
	outcomeSuccess
	outcomeFailure
)

// backendState holds the runtime state of one rTorrent: its request slots and a circuit
// breaker. rTorrent serves SCGI from a single thread and keeps accepting connections in the
// kernel backlog while it hangs, so without a breaker every retry is queued and later executed.
type backendState struct {
	Backend
	sem       chan struct{}
	threshold int
	cooldown  time.Duration

	mu        sync.Mutex
	failures  int
	openUntil time.Time
	trial     bool
	lastReply time.Time

	probeMu   sync.Mutex
	lastProbe probeResult
}

type probeResult struct {
	at        time.Time
	err       error
	elapsed   time.Duration
	fromCalls bool
}

func newBackendState(cfg Config, b Backend) *backendState {
	st := &backendState{Backend: b, threshold: cfg.FailureThreshold, cooldown: cfg.FailureCooldown}
	if cfg.MaxConcurrentPerBackend > 0 {
		st.sem = make(chan struct{}, cfg.MaxConcurrentPerBackend)
	}
	return st
}

// admit reports whether a request may go to the backend. While the breaker is open it
// returns the time left; after the cooldown exactly one trial request is let through.
func (b *backendState) admit() (trial bool, retryIn time.Duration, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.openUntil.IsZero() {
		return false, 0, true
	}
	if left := time.Until(b.openUntil); left > 0 {
		return false, left, false
	}
	if b.trial {
		return false, b.cooldown, false
	}
	b.trial = true
	return true, 0, true
}

func (b *backendState) report(trial bool, o outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if trial {
		b.trial = false
	}
	switch o {
	case outcomeSuccess:
		b.failures = 0
		b.openUntil = time.Time{}
		b.lastReply = time.Now()
	case outcomeFailure:
		b.failures++
		if b.threshold > 0 && b.failures >= b.threshold {
			b.openUntil = time.Now().Add(b.cooldown)
		}
	}
}

func (b *backendState) suspended() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.openUntil.IsZero()
}

var errBackendBusy = errors.New("all backend slots are busy")

// acquire waits briefly for a slot: short bursts are normal and rTorrent drains them quickly.
func (b *backendState) acquire(ctx context.Context, wait time.Duration) error {
	if b.sem == nil {
		return nil
	}
	select {
	case b.sem <- struct{}{}:
		return nil
	default:
	}
	if wait <= 0 {
		return errBackendBusy
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case b.sem <- struct{}{}:
		return nil
	case <-timer.C:
		return errBackendBusy
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (b *backendState) release() {
	if b.sem != nil {
		<-b.sem
	}
}

// dialBackend retries only EAGAIN, which a unix socket returns at once when the listen
// backlog is full. TCP waits in that case.
func dialBackend(ctx context.Context, b Backend, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var d net.Dialer
	for {
		c, err := d.DialContext(ctx, b.Network, b.Address)
		if err == nil || !errors.Is(err, syscall.EAGAIN) {
			return c, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(dialRetryDelay):
		}
	}
}

// describeNetError gives clients a stable reason without exposing backend addresses.
func describeNetError(err error) string {
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return "connection reset"
	case errors.Is(err, os.ErrNotExist):
		return "socket does not exist, temporarily unavailable"
	case errors.Is(err, os.ErrPermission):
		return "permission denied"
	case isTimeout(err):
		return "connection timed out"
	}
	return "temporarily unavailable"
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) ||
		(errors.As(err, &ne) && ne.Timeout())
}

const probeBody = `<?xml version="1.0"?><methodCall><methodName>system.client_version</methodName></methodCall>`

// callBackend asks rTorrent for its version. A bare connect is not enough, because the
// kernel accepts connections for a hung process.
func callBackend(ctx context.Context, b Backend, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := dialBackend(ctx, b, timeout)
	if err != nil {
		return err
	}
	defer c.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(deadline)
	}
	header, err := buildSCGIHeader(map[string]string{"REQUEST_METHOD": "POST", "REQUEST_URI": b.URI, "CONTENT_TYPE": "text/xml"}, len(probeBody))
	if err != nil {
		return err
	}
	if _, err := c.Write(append(header, probeBody...)); err != nil {
		return err
	}
	var one [1]byte
	if _, err := io.ReadFull(c, one[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("empty response")
		}
		return err
	}
	return nil
}

// probe is cached and collapses concurrent callers, so scrapes never pile up on a slow
// rTorrent. A recent answer to real traffic is used instead of a new call.
func (b *backendState) probe(ctx context.Context, timeout time.Duration) probeResult {
	b.mu.Lock()
	last := b.lastReply
	b.mu.Unlock()
	if time.Since(last) < probeCacheTTL {
		return probeResult{at: last, fromCalls: true}
	}
	b.probeMu.Lock()
	defer b.probeMu.Unlock()
	if time.Since(b.lastProbe.at) < probeCacheTTL {
		return b.lastProbe
	}
	started := time.Now()
	err := callBackend(ctx, b.Backend, timeout)
	res := probeResult{at: time.Now(), err: err, elapsed: time.Since(started)}
	if errors.Is(err, context.Canceled) {
		return res // the caller left; this says nothing about the backend
	}
	if err == nil {
		b.report(false, outcomeSuccess)
	}
	b.lastProbe = res
	return res
}

func probeError(err error) string {
	if isTimeout(err) {
		return "no response (timed out)"
	}
	if err.Error() == "empty response" {
		return "empty response"
	}
	return describeNetError(err)
}

func (s *Server) backendNames() []string {
	names := make([]string, 0, len(s.backends))
	for name := range s.backends {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (s *Server) probeAll(ctx context.Context) map[string]probeResult {
	out := make(map[string]probeResult, len(s.backends))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, st := range s.backends {
		wg.Add(1)
		go func(name string, st *backendState) {
			defer wg.Done()
			res := st.probe(ctx, s.cfg.DialTimeout)
			mu.Lock()
			out[name] = res
			mu.Unlock()
		}(name, st)
	}
	wg.Wait()
	return out
}

func (r probeResult) row() map[string]any {
	row := map[string]any{"status": "ok", "probe_ms": r.elapsed.Milliseconds(), "source": "probe"}
	if r.fromCalls {
		row["source"] = "traffic"
	}
	if r.err != nil {
		row["status"] = "error"
		row["error"] = probeError(r.err)
	}
	return row
}

func (b *backendState) unavailableMessage(retryIn time.Duration) string {
	return fmt.Sprintf("rTorrent backend %s is not responding, temporarily unavailable; next attempt in %s",
		b.Name, max(retryIn, 100*time.Millisecond).Round(100*time.Millisecond))
}
