package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// placeholderToken is the token from the example files.
const placeholderToken = "change-me-long-random-token"

type Metrics struct {
	RequestsTotal   atomic.Uint64
	ErrorsTotal     atomic.Uint64
	LocalTotal      atomic.Uint64
	RejectedTotal   atomic.Uint64
	BackendRequests sync.Map // name -> *atomic.Uint64
	BackendErrors   sync.Map
	Timeouts        sync.Map
	ClientAborts    sync.Map
	FastFailures    sync.Map
	DurationMicros  sync.Map
	DurationCount   sync.Map
}

func (m *Metrics) observe(backend string, d time.Duration) {
	v, _ := m.DurationMicros.LoadOrStore(backend, &atomic.Uint64{})
	v.(*atomic.Uint64).Add(uint64(d.Microseconds()))
	addMetric(&m.DurationCount, backend)
}

func (s *Server) startControlServer() *http.Server {
	cfg := s.cfg
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { s.handleHealth(w, r, false) })
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) { s.handleHealth(w, r, true) })
	mux.HandleFunc("/api/backends", func(w http.ResponseWriter, r *http.Request) { handleAPIBackends(w, r, cfg) })
	mux.HandleFunc("/api/backends/", s.handleAPIBackendDetail)
	mux.HandleFunc("/api/version", func(w http.ResponseWriter, r *http.Request) { handleAPIVersion(w, r, cfg) })
	mux.HandleFunc("/api/status", s.handleAPIStatus)
	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) { handleAPIConfig(w, r, cfg) })
	mux.HandleFunc("/api/system", func(w http.ResponseWriter, r *http.Request) { handleAPISystem(w, r, cfg) })
	mux.HandleFunc("/api/system/disk", func(w http.ResponseWriter, r *http.Request) { handleAPISystemDisk(w, r, cfg) })
	mux.HandleFunc("/api/probe", s.handleAPIProbe)
	mux.HandleFunc("/metrics", s.handleMetrics)
	handler := http.Handler(mux)
	if cfg.AccessLogEnabled {
		handler = accessLogMiddleware(cfg, handler)
	}
	srv := &http.Server{
		Addr: cfg.ControlListenAddr, Handler: handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      cfg.DialTimeout + 15*time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("control server error: %v", err)
		}
	}()
	return srv
}

func controlRemoteAllowed(r *http.Request, allowNet string) bool {
	rules, err := parseAllowRules(allowNet)
	return err == nil && rules.Allows(remoteIP(r.RemoteAddr))
}

func (s *Server) backendRow(name string, res probeResult) map[string]any {
	st := s.backends[name]
	row := res.row()
	row["read_only"] = st.ReadOnly
	row["suspended"] = st.suspended()
	return row
}

func (s *Server) handleAPIBackendDetail(w http.ResponseWriter, r *http.Request) {
	if !requireAPI(w, r, s.cfg) {
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/backends/")
	st := s.backends[name]
	if st == nil {
		http.NotFound(w, r)
		return
	}
	out := s.backendRow(name, st.probe(r.Context(), s.cfg.DialTimeout))
	out["name"] = st.Name
	out["uri"] = st.URI
	out["token"] = backendTokenMode(s.cfg, st.Backend)
	if s.cfg.ControlAPIExposeBackends {
		out["network"] = st.Network
		out["address"] = st.Address
	}
	writeJSON(w, out)
}

func (s *Server) handleAPIStatus(w http.ResponseWriter, r *http.Request) {
	if !requireAPI(w, r, s.cfg) {
		return
	}
	backends := map[string]any{}
	for name, res := range s.probeAll(r.Context()) {
		backends[name] = s.backendRow(name, res)
	}
	cfg, m := s.cfg, s.metrics
	writeJSON(w, map[string]any{"status": "ok", "version": version, "proxy": cfg.ListenAddr, "control": cfg.ControlListenAddr, "system_proxy": cfg.SystemProxyEnabled, "debug_rpc": cfg.DebugRPCEnabled, "access_log": cfg.AccessLogEnabled,
		"requests_total": m.RequestsTotal.Load(), "errors_total": m.ErrorsTotal.Load(), "local_requests_total": m.LocalTotal.Load(), "rejected_total": m.RejectedTotal.Load(), "backends": backends})
}

func (s *Server) handleAPIProbe(w http.ResponseWriter, r *http.Request) {
	if !requireAPI(w, r, s.cfg) {
		return
	}
	out := map[string]any{}
	for name, res := range s.probeAll(r.Context()) {
		row := res.row()
		row["connect_ms"] = row["probe_ms"] // former name
		out[name] = row
	}
	writeJSON(w, map[string]any{"backends": out})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request, ready bool) {
	if !s.cfg.HealthcheckEnabled {
		http.NotFound(w, r)
		return
	}
	if s.cfg.HealthcheckTokenRequired && !httpTokenOK(r, s.cfg.Token, true) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	backends := map[string]string{}
	status, code := "ok", http.StatusOK
	if ready {
		for name, res := range s.probeAll(r.Context()) {
			backends[name] = "ok"
			if res.err != nil {
				backends[name] = "error"
				if !s.backends[name].Implicit {
					status, code = "error", http.StatusServiceUnavailable
				}
			}
		}
	} else {
		for name := range s.backends {
			backends[name] = "configured"
		}
	}
	writeJSONStatus(w, code, map[string]any{"status": status, "version": version, "backends": backends})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.MetricsEnabled {
		http.NotFound(w, r)
		return
	}
	if s.cfg.MetricsTokenRequired && !httpTokenOK(r, s.cfg.Token, true) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	probes := s.probeAll(r.Context())
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	m := s.metrics
	total := func(name, kind string, v uint64) { fmt.Fprintf(w, "# TYPE %s %s\n%s %d\n", name, kind, name, v) }
	total("rpc_requests_total", "counter", m.RequestsTotal.Load())
	total("rpc_errors_total", "counter", m.ErrorsTotal.Load())
	total("rpc_local_requests_total", "counter", m.LocalTotal.Load())
	total("rpc_rejected_total", "counter", m.RejectedTotal.Load())
	names := s.backendNames()
	perBackend := func(metric, kind string, value func(name string) any) {
		fmt.Fprintf(w, "# TYPE %s %s\n", metric, kind)
		for _, name := range names {
			fmt.Fprintf(w, "%s{backend=%q} %v\n", metric, name, value(name))
		}
	}
	boolean := func(b bool) any {
		if b {
			return 1
		}
		return 0
	}
	counter := func(m *sync.Map) func(string) any { return func(n string) any { return loadMetric(m, n) } }
	perBackend("rpc_backend_up", "gauge", func(n string) any { return boolean(probes[n].err == nil) })
	perBackend("rpc_backend_suspended", "gauge", func(n string) any { return boolean(s.backends[n].suspended()) })
	perBackend("rpc_backend_inflight", "gauge", func(n string) any { return len(s.backends[n].sem) })
	perBackend("rpc_backend_requests_total", "counter", counter(&m.BackendRequests))
	perBackend("rpc_backend_errors_total", "counter", counter(&m.BackendErrors))
	perBackend("rpc_backend_timeouts_total", "counter", counter(&m.Timeouts))
	perBackend("rpc_backend_client_aborts_total", "counter", counter(&m.ClientAborts))
	perBackend("rpc_backend_fast_failures_total", "counter", counter(&m.FastFailures))
	fmt.Fprint(w, "# TYPE rpc_backend_duration_seconds summary\n")
	for _, n := range names {
		fmt.Fprintf(w, "rpc_backend_duration_seconds_sum{backend=%q} %g\n", n, float64(loadMetric(&m.DurationMicros, n))/1e6)
		fmt.Fprintf(w, "rpc_backend_duration_seconds_count{backend=%q} %d\n", n, loadMetric(&m.DurationCount, n))
	}
}

func (s *Server) logStartupDiagnostics(ctx context.Context) {
	cfg := s.cfg
	log.Printf("startup config source config_file=%q env_file=%q", emptyDash(cfg.ConfigFile), emptyDash(cfg.EnvFile))
	log.Printf("startup listener proxy=%s control=%s health_enabled=%t health_token_required=%t metrics_enabled=%t metrics_token_required=%t",
		cfg.ListenAddr, emptyDash(cfg.ControlListenAddr), cfg.HealthcheckEnabled, cfg.HealthcheckTokenRequired, cfg.MetricsEnabled, cfg.MetricsTokenRequired)
	log.Printf("startup security allow_net=%q token_configured=%t rpc_acl_allow=%s rpc_acl_deny=%s",
		cfg.AllowNet, cfg.Token != "", patternSummary(cfg.RPCAllowMethods), patternSummary(cfg.RPCDenyMethods))
	if cfg.Token == placeholderToken {
		log.Printf("startup security warning: TOKEN is the public example value, change it")
	}
	log.Printf("startup limits max_header_bytes=%d max_content_bytes=%d max_concurrent_requests=%d max_concurrent_per_backend=%d",
		cfg.MaxHeaderBytes, cfg.MaxContentBytes, cfg.MaxConcurrentRequests, cfg.MaxConcurrentPerBackend)
	log.Printf("startup timeouts scgi_connect=%s scgi_read=%s scgi_write=%s scgi_response=%s request=%s queue=%s shutdown=%s",
		cfg.DialTimeout, cfg.ReadTimeout, cfg.WriteTimeout, cfg.ResponseTimeout, cfg.RequestTimeout, cfg.QueueTimeout, cfg.ShutdownTimeout)
	log.Printf("startup failure_handling threshold=%d suspend_after=%s cooldown=%s client_abort_detection=%t", cfg.FailureThreshold, cfg.SuspendAfter, cfg.FailureCooldown, cfg.ClientAbortDetection)
	log.Printf("startup system_proxy enabled=%t disk_paths=%q", cfg.SystemProxyEnabled, cfg.SystemProxyDiskPaths)
	log.Printf("startup debug_rpc enabled=%t path=%q include_params=%t redact_methods=%s",
		cfg.DebugRPCEnabled, emptyDash(cfg.RPCLogPath), cfg.RPCLogIncludeParams, patternSummary(cfg.RPCLogRedactMethods))
	log.Printf("startup access_log enabled=%t path=%q include_health=%t include_metrics=%t",
		cfg.AccessLogEnabled, emptyDash(cfg.AccessLogPath), cfg.AccessLogIncludeHealth, cfg.AccessLogIncludeMetrics)
	log.Printf("startup control_api enabled=%t allow_net=%q token_required=%t expose_backend_addresses=%t",
		cfg.ControlAPIEnabled, cfg.ControlAPIAllowNet, cfg.ControlAPITokenRequired, cfg.ControlAPIExposeBackends)

	probes := s.probeAll(ctx)
	if ctx.Err() != nil {
		return
	}
	for _, name := range s.backendNames() {
		b, res := s.backends[name].Backend, probes[name]
		status := "status=ok"
		if res.err != nil {
			status = fmt.Sprintf("status=error error=%q", res.err.Error())
		}
		log.Printf("startup backend name=%s network=%s address=%s uri=%s read_only=%t token=%s probe=rpc probe_time=%s %s",
			b.Name, b.Network, b.Address, b.URI, b.ReadOnly, backendTokenMode(cfg, b), res.elapsed.Round(time.Millisecond), status)
	}
}

func sortedBackendNames(backends map[string]Backend) []string {
	names := make([]string, 0, len(backends))
	for name := range backends {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

type accessEntry struct {
	kind, remote, backend, method, path, rpcMethod, handled string
	status, responseBytes, requestBytes                     int
	duration                                                time.Duration
}

func logAccess(cfg Config, e accessEntry) {
	if !cfg.AccessLogEnabled || cfg.accessLogger == nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "type=%s remote=%s method=%s path=%s status=%d duration_ms=%d",
		safeLogValue(e.kind), safeLogValue(e.remote), safeLogValue(e.method), safeLogValue(redactTokenInProxyURI(e.path)), e.status, e.duration.Milliseconds())
	if e.backend != "" {
		b.WriteString(" backend=" + safeLogValue(e.backend))
	}
	if e.rpcMethod != "" {
		b.WriteString(" rpc_method=" + safeLogValue(e.rpcMethod))
	}
	if e.handled != "" {
		b.WriteString(" handled=" + safeLogValue(e.handled))
	}
	if e.requestBytes > 0 {
		fmt.Fprintf(&b, " request_bytes=%d", e.requestBytes)
	}
	if e.responseBytes > 0 {
		fmt.Fprintf(&b, " response_bytes=%d", e.responseBytes)
	}
	cfg.accessLogger.Println(b.String())
}

func logRPCRequest(cfg Config, remote, backend, uri, method string, params []string, bodyBytes int, handled string) {
	if !cfg.DebugRPCEnabled || cfg.rpcLogger == nil {
		return
	}
	line := fmt.Sprintf("remote=%s backend=%s route=%s method=%s body_bytes=%d handled=%s",
		safeLogValue(remote), safeLogValue(backend), safeLogValue(redactTokenInProxyURI(uri)), safeLogValue(method), bodyBytes, handled)
	if cfg.RPCLogIncludeParams {
		value := strings.Join(params, ",")
		if matchesAny(method, cfg.RPCLogRedactMethods) {
			value = "<redacted>"
		}
		line += " params=" + safeLogValue(value)
	}
	cfg.rpcLogger.Println(line)
}

// redactTokenInProxyURI hides the token wherever /proxy/ appears, since malformed routes are
// logged as well. The query is dropped because it may hold ?token=.
func redactTokenInProxyURI(uri string) string {
	path, _, _ := strings.Cut(uri, "?")
	const prefix = "/proxy/"
	i := strings.Index(path, prefix)
	if i < 0 {
		return path
	}
	head, rest := path[:i+len(prefix)], path[i+len(prefix):]
	if rest == "" {
		return path
	}
	if _, tail, ok := strings.Cut(rest, "/"); ok {
		return head + "<redacted>/" + tail
	}
	return head + "<redacted>"
}

// localSystemMethod runs the proxy.system.* methods, which are answered without rTorrent.
func localSystemMethod(cfg Config, method string, params []string) (value map[string]any, handled bool, err error) {
	switch method {
	case "proxy.system.info":
		value, err = readSystemInfo(cfg, "/")
	case "proxy.system.load":
		value, err = readLoadavg()
	case "proxy.system.cpu":
		value, err = readCPUPercent()
	case "proxy.system.mem":
		value, err = readMeminfo()
	case "proxy.system.disk":
		path := "/"
		if len(params) > 0 && strings.TrimSpace(params[0]) != "" {
			path = strings.TrimSpace(params[0])
		}
		value, err = readDiskUsage(cfg, path)
	case "proxy.system.uptime":
		value, err = readUptime()
	default:
		return nil, false, nil
	}
	return value, true, err
}

func rpcParamStrings(body []byte) []string {
	_, params, err := parseXMLRPCCall(body)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(params))
	for _, p := range params {
		out = append(out, strings.Join(stringsIn(p), " "))
	}
	return out
}

const cpuSampleInterval = 100 * time.Millisecond

var cpuSampler struct {
	sync.Mutex
	at      time.Time
	last    cpuStat
	percent float64
}

// readCPUPercent measures the load since the previous call. It sleeps only when there is no
// recent sample to compare with.
func readCPUPercent() (map[string]any, error) {
	c := &cpuSampler
	c.Lock()
	defer c.Unlock()
	age := time.Since(c.at)
	if age < cpuSampleInterval {
		return map[string]any{"percent": c.percent}, nil
	}
	prev := c.last
	if age > time.Minute {
		first, err := readCPUStat()
		if err != nil {
			return nil, err
		}
		prev = first
		time.Sleep(cpuSampleInterval)
	}
	cur, err := readCPUStat()
	if err != nil {
		return nil, err
	}
	c.percent = 0
	// idle can go backwards slightly on some kernels
	if total := float64(cur.total) - float64(prev.total); total > 0 {
		idle := float64(cur.idle) - float64(prev.idle)
		c.percent = round(min(max((total-idle)/total*100, 0), 100), 2)
	}
	c.at, c.last = time.Now(), cur
	return map[string]any{"percent": c.percent}, nil
}

func writeXMLRPCStruct(w net.Conn, value map[string]any) int {
	return writeXMLResponse(w, "200 OK", `<?xml version="1.0"?><methodResponse><params><param><value>`+xmlRPCValueString(value)+`</value></param></params></methodResponse>`)
}

func writeXMLRPCFault(w net.Conn, status string, code int, msg string) int {
	return writeXMLResponse(w, status, fmt.Sprintf(`<?xml version="1.0"?><methodResponse><fault><value><struct><member><name>faultCode</name><value><int>%d</int></value></member><member><name>faultString</name><value><string>%s</string></value></member></struct></value></fault></methodResponse>`, code, xmlEscape(msg)))
}

func writeXMLResponse(w net.Conn, status, body string) int {
	n, _ := io.WriteString(w, fmt.Sprintf("Status: %s\r\nContent-Type: text/xml\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body))
	return n
}
