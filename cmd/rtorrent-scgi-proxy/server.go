package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os/signal"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	copyBufferSize         = 32 * 1024
	maxResponseHeaderBytes = 16 * 1024
	lingerTimeout          = 2 * time.Second
	lingerMaxBytes         = 1024 * 1024
	maxPoliteRejects       = 64
	statusClientGone       = 499
)

var (
	errClientGone    = errors.New("client disconnected")
	errShuttingDown  = errors.New("proxy is shutting down")
	errRequestTooOld = errors.New("request timeout exceeded")
)

type Server struct {
	cfg      Config
	allow    AllowRules
	backends map[string]*backendState
	metrics  *Metrics
	ctx      context.Context // canceled when remaining requests must be dropped
}

func newServer(ctx context.Context, cfg Config, allow AllowRules) (*Server, error) {
	if cfg.Backends == nil {
		backends, err := parseBackends(cfg.BackendsConfig, Backend{Name: "default", Network: cfg.TargetNetwork, Address: cfg.TargetAddress, URI: cfg.TargetURI})
		if err != nil {
			return nil, err
		}
		cfg.Backends = backends
	}
	if cfg.ResponseTimeout <= 0 {
		cfg.ResponseTimeout = cfg.WriteTimeout
	}
	if cfg.metrics == nil {
		cfg.metrics = &Metrics{}
	}
	s := &Server{cfg: cfg, allow: allow, backends: map[string]*backendState{}, metrics: cfg.metrics, ctx: ctx}
	for name, b := range cfg.Backends {
		s.backends[name] = newBackendState(ctx, cfg, b)
	}
	return s, nil
}

func runServer(cfg Config) error {
	allowRule, err := parseAllowRules(cfg.AllowNet)
	if err != nil {
		return fmt.Errorf("ALLOW_NET error: %w", err)
	}
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen error on %s: %w", cfg.ListenAddr, err)
	}
	defer ln.Close()

	if err := cfg.setupRPCLogger(); err != nil {
		return fmt.Errorf("RPC log error: %w", err)
	}
	if cfg.rpcLogFile != nil {
		defer cfg.rpcLogFile.Close()
	}
	if err := cfg.setupAccessLogger(); err != nil {
		return fmt.Errorf("access log error: %w", err)
	}
	if cfg.accessLogFile != nil {
		defer cfg.accessLogFile.Close()
	}

	stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	forceCtx, force := context.WithCancelCause(context.Background())
	defer force(nil)

	s, err := newServer(forceCtx, cfg, allowRule)
	if err != nil {
		return err
	}
	var control *http.Server
	if cfg.ControlListenAddr != "" && (cfg.HealthcheckEnabled || cfg.MetricsEnabled || cfg.ControlAPIEnabled) {
		control = s.startControlServer()
	}

	log.Printf("rtorrent-scgi-proxy version=%s listening=%s control=%s backends=%s allow=%s system_proxy=%t debug_rpc=%t",
		version, cfg.ListenAddr, cfg.ControlListenAddr, strings.Join(s.backendNames(), ","), cfg.AllowNet, cfg.SystemProxyEnabled, cfg.DebugRPCEnabled)
	if cfg.StartupDiagnostics {
		// In the background: probing a dead backend must not delay the first requests.
		go s.logStartupDiagnostics(stopCtx)
	}
	context.AfterFunc(stopCtx, func() { _ = ln.Close() })

	var wg sync.WaitGroup
	s.acceptLoop(stopCtx, ln, &wg)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(cfg.ShutdownTimeout):
		log.Printf("shutdown timeout after %s, dropping active requests", cfg.ShutdownTimeout)
		force(errShuttingDown)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
	if control != nil {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = control.Shutdown(c)
		cancel()
	}
	return nil
}

func (s *Server) acceptLoop(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) {
	var slots chan struct{}
	if s.cfg.MaxConcurrentRequests > 0 {
		slots = make(chan struct{}, s.cfg.MaxConcurrentRequests)
	}
	rejects := make(chan struct{}, maxPoliteRejects)
	reject := func(c net.Conn, status, msg string) {
		s.metrics.RejectedTotal.Add(1)
		select {
		case rejects <- struct{}{}:
			go func() {
				defer func() { <-rejects }()
				defer c.Close()
				s.refuse(c, c, status, msg)
			}()
		default:
			c.Close()
		}
	}
	backoff := time.Duration(0)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			// Typically EMFILE. Without a pause this loop burns a core and floods the log.
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			log.Printf("accept error: %v; retrying in %s", err, backoff)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			continue
		}
		backoff = 0
		// Checked before taking a slot, so blocked hosts cannot use up the limit.
		if !s.allow.Allows(remoteIP(conn.RemoteAddr().String())) {
			log.Printf("blocked remote=%s", conn.RemoteAddr())
			logAccess(s.cfg, accessEntry{kind: "rpc", remote: conn.RemoteAddr().String(), method: "SCGI", status: 403, handled: "rejected"})
			reject(conn, "403 Forbidden", "source ip not allowed")
			continue
		}
		if slots != nil {
			select {
			case slots <- struct{}{}:
			default:
				reject(conn, "503 Service Unavailable", "proxy is busy, temporarily unavailable: too many concurrent requests")
				continue
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if slots != nil {
				defer func() { <-slots }()
			}
			s.handleConn(conn)
		}()
	}
}

func remoteIP(addr string) net.IP {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host, _, _ = strings.Cut(host, "%") // IPv6 zone
	return net.ParseIP(host)
}

// refuse answers before the request was fully read. Closing with unread input makes the
// kernel send RST, which can destroy the answer, so the rest is drained for a moment.
func (s *Server) refuse(client net.Conn, rest io.Reader, status, msg string) {
	s.sendFault(client, status, msg)
	if cw, ok := client.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	_ = client.SetReadDeadline(time.Now().Add(lingerTimeout))
	_, _ = io.CopyN(io.Discard, rest, lingerMaxBytes)
}

// sendFault puts the reason in an XML-RPC fault. SCGI clients usually parse the body and
// ignore the Status line, so plain text would reach the user as a broken response.
func (s *Server) sendFault(client net.Conn, status, msg string) int {
	code, _ := strconv.Atoi(strings.SplitN(status, " ", 2)[0])
	_ = client.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
	return writeXMLRPCFault(client, status, -32000-code, msg)
}

func (s *Server) handleConn(client net.Conn) {
	defer client.Close()
	started := time.Now()
	entry := accessEntry{kind: "rpc", remote: client.RemoteAddr().String(), method: "SCGI"}
	silent := false
	defer func() {
		if r := recover(); r != nil {
			log.Printf("panic remote=%s: %v\n%s", entry.remote, r, debug.Stack())
			entry.status = 500
		}
		if !silent {
			entry.duration = time.Since(started)
			logAccess(s.cfg, entry)
		}
	}()

	br := bufio.NewReader(client)
	refuse := func(code int, text, msg string) {
		entry.status = code
		entry.handled = "rejected"
		s.metrics.RejectedTotal.Add(1)
		s.refuse(client, br, fmt.Sprintf("%d %s", code, text), msg)
	}

	_ = client.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout))
	if _, err := br.Peek(1); errors.Is(err, io.EOF) {
		silent = true // a port check, not a request
		return
	}
	raw, err := readNetstring(br, s.cfg.MaxHeaderBytes)
	if err != nil {
		log.Printf("netstring error remote=%s err=%v", entry.remote, err)
		if isTimeout(err) {
			refuse(408, "Request Timeout", "request header timed out")
		} else {
			refuse(400, "Bad Request", "invalid scgi netstring")
		}
		return
	}
	headers, err := parseSCGIHeaders(raw)
	if err != nil {
		log.Printf("header error remote=%s err=%v", entry.remote, err)
		refuse(400, "Bad Request", "invalid scgi headers")
		return
	}

	// Authorization comes before the body, so nobody can make the proxy buffer data without a token.
	entry.path = headers["REQUEST_URI"]
	token, name, err := extractRoute(headers["REQUEST_URI"])
	if err != nil {
		log.Printf("invalid route remote=%s", entry.remote)
		refuse(403, "Forbidden", "invalid route")
		return
	}
	st := s.backends[name]
	backendToken := ""
	if st != nil {
		entry.backend = name
		backendToken = st.Token
	}
	if !tokenAllowed(token, s.cfg.Token, backendToken) {
		log.Printf("invalid token remote=%s", entry.remote)
		refuse(403, "Forbidden", "invalid token")
		return
	}
	if st == nil {
		log.Printf("unknown backend remote=%s backend=%s", entry.remote, name)
		refuse(404, "Not Found", "unknown backend")
		return
	}

	length, err := strconv.Atoi(headers["CONTENT_LENGTH"])
	if err != nil || length < 0 {
		refuse(400, "Bad Request", "invalid content length")
		return
	}
	if length > s.cfg.MaxContentBytes {
		refuse(413, "Content Too Large", fmt.Sprintf("request of %d bytes exceeds the proxy limit of %d", length, s.cfg.MaxContentBytes))
		return
	}
	entry.requestBytes = length
	body := make([]byte, length)
	if err := readProgress(client, br, body, s.cfg.ReadTimeout); err != nil {
		if isTimeout(err) {
			refuse(408, "Request Timeout", "request body timed out")
		} else {
			refuse(400, "Bad Request", "could not read body")
		}
		return
	}

	entry.rpcMethod = scanMethodName(body)
	logRPC := func(handled string) {
		if !s.cfg.DebugRPCEnabled {
			return
		}
		var params []string
		if s.cfg.RPCLogIncludeParams && !matchesAny(entry.rpcMethod, s.cfg.RPCLogRedactMethods) {
			params = rpcParamStrings(body)
		}
		logRPCRequest(s.cfg, entry.remote, name, headers["REQUEST_URI"], entry.rpcMethod, params, len(body), handled)
	}

	if err := checkRPCBody(s.cfg, st.Backend, body); err != nil {
		metricError(s.cfg, name)
		entry.status, entry.handled = 200, "denied"
		logRPC("denied")
		_ = client.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
		entry.responseBytes = writeXMLRPCFault(client, "200 OK", -32601, err.Error())
		return
	}

	// Local methods need no backend slot, so host statistics work while rTorrent hangs.
	if s.cfg.SystemProxyEnabled && strings.HasPrefix(entry.rpcMethod, "proxy.system.") {
		value, handled, err := localSystemMethod(s.cfg, entry.rpcMethod, rpcParamStrings(body))
		if handled {
			metricLocal(s.cfg)
			entry.status, entry.handled = 200, "local"
			logRPC("local")
			_ = client.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
			if err != nil {
				entry.handled = "fault"
				log.Printf("system proxy error remote=%s err=%v", entry.remote, err)
				entry.responseBytes = writeXMLRPCFault(client, "200 OK", -32500, err.Error())
				return
			}
			entry.responseBytes = writeXMLRPCStruct(client, value)
			return
		}
	}

	logRPC("upstream")
	entry.handled = "upstream"
	res := s.forward(client, br, st, headers, body)
	entry.status, entry.responseBytes = res.status, res.bytes
	if res.err != nil {
		log.Printf("upstream error remote=%s backend=%s method=%s status=%d duration=%s err=%v",
			entry.remote, name, safeLogValue(entry.rpcMethod), res.status, time.Since(started).Round(time.Millisecond), res.err)
	}
}

// readProgress fills buf, extending the deadline whenever data arrives. A slow but moving
// upload is fine, a stalled one is not.
func readProgress(c net.Conn, r io.Reader, buf []byte, idle time.Duration) error {
	for len(buf) > 0 {
		_ = c.SetReadDeadline(time.Now().Add(idle))
		n, err := r.Read(buf)
		buf = buf[n:]
		if err != nil && len(buf) > 0 {
			return err
		}
	}
	return nil
}

type forwardResult struct {
	status int
	bytes  int
	err    error
}

func (s *Server) forward(client net.Conn, br *bufio.Reader, st *backendState, headers map[string]string, body []byte) forwardResult {
	metricRequest(s.cfg, st.Name)
	fail := func(code int, text, msg string, err error) forwardResult {
		metricError(s.cfg, st.Name)
		return forwardResult{status: code, bytes: s.sendFault(client, fmt.Sprintf("%d %s", code, text), msg), err: err}
	}
	gone := func() forwardResult {
		addMetric(&s.metrics.ClientAborts, st.Name)
		return forwardResult{status: statusClientGone, err: errClientGone}
	}

	ctx, cancel := context.WithCancelCause(s.ctx)
	defer cancel(nil)
	if s.cfg.RequestTimeout > 0 {
		timer := time.AfterFunc(s.cfg.RequestTimeout, func() { cancel(errRequestTooOld) })
		defer timer.Stop()
	}

	if !st.admit() {
		addMetric(&s.metrics.FastFailures, st.Name)
		return fail(503, "Service Unavailable", fmt.Sprintf("rTorrent backend %s is not responding, temporarily unavailable", st.Name), errors.New("backend suspended after repeated failures"))
	}
	verdict := outcomeNeutral
	defer func() { st.report(verdict) }()

	answered := make(chan struct{})
	go s.watchClient(client, br, answered, cancel)

	if err := st.acquire(ctx, s.cfg.QueueTimeout); err != nil {
		if errors.Is(err, errClientGone) {
			return gone()
		}
		return fail(503, "Service Unavailable", fmt.Sprintf("rTorrent backend %s is busy, temporarily unavailable", st.Name), err)
	}
	defer st.release()

	sent := time.Now()
	defer func() { s.metrics.observe(st.Name, time.Since(sent)) }()

	// interrupted translates the reason of a canceled context into an answer.
	interrupted := func(err error) forwardResult {
		switch cause := context.Cause(ctx); {
		case errors.Is(cause, errClientGone):
			if time.Since(sent) >= abandonedIsFailureAfter {
				verdict = outcomeFailure
			}
			return gone()
		case errors.Is(cause, errShuttingDown):
			return fail(503, "Service Unavailable", "proxy is restarting, temporarily unavailable", cause)
		case errors.Is(cause, errRequestTooOld):
			verdict = outcomeFailure
			addMetric(&s.metrics.Timeouts, st.Name)
			return fail(504, "Gateway Timeout", fmt.Sprintf("rTorrent backend %s timed out", st.Name), cause)
		}
		if !isUnreachable(err) {
			verdict = outcomeFailure
		}
		if isTimeout(err) {
			addMetric(&s.metrics.Timeouts, st.Name)
			return fail(504, "Gateway Timeout", fmt.Sprintf("rTorrent backend %s timed out", st.Name), err)
		}
		return fail(502, "Bad Gateway", fmt.Sprintf("rTorrent backend %s: %s", st.Name, describeNetError(err)), err)
	}

	upstream, err := dialBackend(ctx, st.Backend, s.cfg.DialTimeout)
	if err != nil {
		return interrupted(err)
	}
	defer upstream.Close()
	defer context.AfterFunc(ctx, func() { upstream.Close() })()

	header, err := buildSCGIHeader(upstreamHeaders(headers, st.URI), len(body))
	if err != nil {
		return fail(500, "Internal Server Error", "could not build upstream request", err)
	}
	_ = upstream.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
	request := net.Buffers{header, body}
	if _, err := request.WriteTo(upstream); err != nil {
		return interrupted(err)
	}

	bufp := copyBuffers.Get().(*[]byte)
	defer copyBuffers.Put(bufp)
	buf := *bufp

	// The first bytes may take long, because rTorrent answers only after running the command.
	// They are held until the header is complete, so a failure here can still become a fault.
	_ = upstream.SetReadDeadline(time.Now().Add(s.cfg.ResponseTimeout))
	filled := 0
	headerEnd := -1
	eof := false
	for headerEnd < 0 && !eof && filled < maxResponseHeaderBytes {
		n, err := upstream.Read(buf[filled:])
		filled += n
		headerEnd = responseHeaderEnd(buf[:filled])
		if errors.Is(err, io.EOF) {
			eof = true
		} else if err != nil {
			return interrupted(err)
		}
	}
	if filled == 0 {
		verdict = outcomeFailure
		return fail(502, "Bad Gateway", fmt.Sprintf("empty response from rTorrent backend %s", st.Name), errors.New("empty response"))
	}
	verdict = outcomeSuccess
	close(answered)

	remaining := int64(-1) // unknown: read until EOF
	if headerEnd >= 0 {
		if n, ok := responseContentLength(buf[:headerEnd]); ok {
			remaining = n + int64(headerEnd)
		}
	}
	res := forwardResult{status: 200}
	chunk := buf[:filled]
	for {
		if remaining >= 0 && int64(len(chunk)) > remaining {
			chunk = chunk[:remaining]
		}
		if len(chunk) > 0 {
			_ = client.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
			n, err := client.Write(chunk)
			res.bytes += n
			if err != nil {
				addMetric(&s.metrics.ClientAborts, st.Name)
				res.status, res.err = statusClientGone, fmt.Errorf("client write: %w", err)
				return res
			}
			if remaining >= 0 {
				remaining -= int64(n)
			}
		}
		// Done as soon as the announced length is delivered, even if rTorrent keeps the socket open.
		if remaining == 0 {
			return res
		}
		if eof {
			break
		}
		_ = upstream.SetReadDeadline(time.Now().Add(s.cfg.WriteTimeout))
		n, err := upstream.Read(buf)
		chunk = buf[:n]
		if errors.Is(err, io.EOF) {
			eof = true
		} else if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				err = cause
			}
			metricError(s.cfg, st.Name)
			if isTimeout(err) || errors.Is(err, errRequestTooOld) {
				addMetric(&s.metrics.Timeouts, st.Name)
			}
			// Part of the answer is already sent; the client sees it is shorter than Content-Length.
			res.status, res.err = 502, fmt.Errorf("response cut off: %w", err)
			return res
		}
	}
	if remaining > 0 {
		metricError(s.cfg, st.Name)
		res.status, res.err = 502, fmt.Errorf("response cut off: %d bytes missing", remaining)
	}
	return res
}

var copyBuffers = sync.Pool{New: func() any { b := make([]byte, copyBufferSize); return &b }}

// watchClient cancels the request when the client leaves before an answer, which frees the
// slot instead of holding it for a response nobody will read. It ends when client is closed.
func (s *Server) watchClient(client net.Conn, br *bufio.Reader, answered <-chan struct{}, cancel context.CancelCauseFunc) {
	_ = client.SetReadDeadline(time.Time{})
	_, err := io.Copy(io.Discard, br)
	if err == nil && !s.cfg.ClientAbortDetection {
		return // only the sending side was closed
	}
	select {
	case <-answered:
	default:
		cancel(errClientGone)
	}
}

func responseHeaderEnd(b []byte) int {
	end := -1
	for _, sep := range []string{"\r\n\r\n", "\n\n"} {
		if i := bytes.Index(b, []byte(sep)); i >= 0 && (end < 0 || i+len(sep) < end) {
			end = i + len(sep)
		}
	}
	return end
}

func responseContentLength(header []byte) (int64, bool) {
	for _, line := range strings.Split(string(header), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(k), "Content-Length") {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 63)
			return n, err == nil && n >= 0
		}
	}
	return 0, false
}

// forwardedHeaders is everything rTorrent may use. The rest is dropped: cookies and
// Authorization are none of its business, and older versions refuse headers over 2000 bytes.
var forwardedHeaders = []string{
	"CONTENT_TYPE", "REQUEST_METHOD", "SERVER_PROTOCOL", "ACCEPT_ENCODING",
	"HTTP_ACCEPT_ENCODING", "UNTRUSTED_CONNECTION",
}

func upstreamHeaders(in map[string]string, uri string) map[string]string {
	out := map[string]string{
		"REQUEST_URI": uri, "DOCUMENT_URI": uri, "SCRIPT_NAME": uri,
		"PATH_INFO": "", "QUERY_STRING": "",
	}
	for _, k := range forwardedHeaders {
		if v, ok := in[k]; ok && len(v) <= 256 {
			out[k] = v
		}
	}
	return out
}

func buildSCGIHeader(headers map[string]string, contentLength int) ([]byte, error) {
	keys := make([]string, 0, len(headers))
	for k := range headers {
		if k != "CONTENT_LENGTH" && k != "SCGI" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var hb bytes.Buffer
	writePair(&hb, "CONTENT_LENGTH", strconv.Itoa(contentLength))
	writePair(&hb, "SCGI", "1")
	for _, k := range keys {
		if strings.IndexByte(k, 0) >= 0 || strings.IndexByte(headers[k], 0) >= 0 {
			return nil, fmt.Errorf("header contains NUL: %q", k)
		}
		writePair(&hb, k, headers[k])
	}
	out := make([]byte, 0, hb.Len()+16)
	out = strconv.AppendInt(out, int64(hb.Len()), 10)
	out = append(out, ':')
	out = append(out, hb.Bytes()...)
	return append(out, ','), nil
}
