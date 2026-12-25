package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testRequest(headers map[string]string, body []byte) ([]byte, error) {
	h, err := buildSCGIHeader(headers, len(body))
	return append(h, body...), err
}

func testServer(t testing.TB, cfg Config, rules AllowRules) *Server {
	t.Helper()
	s, err := newServer(context.Background(), cfg, rules)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func rpc(method string, params ...string) string {
	var b strings.Builder
	b.WriteString(`<?xml version='1.0'?><methodCall><methodName>` + method + `</methodName><params>`)
	for _, p := range params {
		b.WriteString("<param><value><string>" + xmlEscape(p) + "</string></value></param>")
	}
	b.WriteString("</params></methodCall>")
	return b.String()
}

// fakeRtorrent reads each request and passes the open connection to reply.
func fakeRtorrent(t testing.TB, network string, reply func(c net.Conn, headers map[string]string, body string)) (string, *atomic.Int32) {
	t.Helper()
	addr := "127.0.0.1:0"
	if network == "unix" {
		addr = filepath.Join(t.TempDir(), "rt.sock")
	}
	ln, err := net.Listen(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	calls := &atomic.Int32{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				br := bufio.NewReader(c)
				raw, err := readNetstring(br, 65536)
				if err != nil {
					return
				}
				h, err := parseSCGIHeaders(raw)
				if err != nil {
					return
				}
				n, _ := strconv.Atoi(h["CONTENT_LENGTH"])
				body := make([]byte, n)
				if _, err := io.ReadFull(br, body); err != nil {
					return
				}
				calls.Add(1)
				reply(c, h, string(body))
			}()
		}
	}()
	return ln.Addr().String(), calls
}

func okReply(c net.Conn, _ map[string]string, _ string) {
	io.WriteString(c, "Status: 200 OK\r\nContent-Type: text/xml\r\nContent-Length: 2\r\n\r\nok")
}

func hang(c net.Conn, _ map[string]string, _ string) { io.Copy(io.Discard, c) }

func testConfig(network, addr string) Config {
	return Config{
		Token: "secret", TargetNetwork: network, TargetAddress: addr, TargetURI: "/RPC2", AllowNet: "127.0.0.1",
		ReadTimeout: time.Second, WriteTimeout: time.Second, DialTimeout: time.Second, ResponseTimeout: time.Second,
		RequestTimeout: 10 * time.Second, QueueTimeout: 100 * time.Millisecond, ShutdownTimeout: time.Second,
		ClientAbortDetection: true, FailureThreshold: 3, FailureCooldown: 200 * time.Millisecond, SuspendAfter: 100 * time.Millisecond,
		MaxHeaderBytes: 4096, MaxContentBytes: 1 << 20, MaxConcurrentRequests: 32, MaxConcurrentPerBackend: 4,
	}
}

func startProxy(t testing.TB, cfg Config) (*Server, string) {
	t.Helper()
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	rules, _ := parseAllowRules(cfg.AllowNet)
	s := testServer(t, cfg, rules)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); ln.Close() })
	var wg sync.WaitGroup
	go s.acceptLoop(ctx, ln, &wg)
	return s, ln.Addr().String()
}

func call(t testing.TB, addr, path, body string) string {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	req, _ := testRequest(map[string]string{"REQUEST_URI": path}, []byte(body))
	if _, err := c.Write(req); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(resp)
}

func wantFault(t testing.TB, resp, status, text string) {
	t.Helper()
	if !strings.HasPrefix(resp, "Status: "+status) || !strings.Contains(resp, "<fault>") || !strings.Contains(resp, text) {
		t.Fatalf("want fault %s %q, got %q", status, text, resp)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out waiting: " + what)
}

func TestHungBackendIsSuspendedAndRecoversAtOnce(t *testing.T) {
	release := make(chan struct{})
	addr, calls := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		<-release
		okReply(c, h, b)
	})
	cfg := testConfig("tcp", addr)
	cfg.ResponseTimeout = 50 * time.Millisecond
	s, proxy := startProxy(t, cfg)
	st := s.backends["default"]
	st.checkTimeout = 10 * time.Second
	for i := 0; i < 3; i++ {
		wantFault(t, call(t, proxy, "/proxy/secret", rpc("x")), "504", "timed out")
	}
	eventually(t, "suspension", st.suspended)
	before, started := calls.Load(), time.Now()
	wantFault(t, call(t, proxy, "/proxy/secret", rpc("x")), "503", "temporarily unavailable")
	if time.Since(started) > 40*time.Millisecond || calls.Load() != before {
		t.Fatalf("suspended backend was contacted: calls=%d after %s", calls.Load(), time.Since(started))
	}
	close(release)
	eventually(t, "recovery", func() bool { return !st.suspended() })
	if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "ok") {
		t.Fatalf("no recovery: %q", resp)
	}
}

// Heavy calls that always outlast the client must not block the light ones.
func TestSlowButAliveBackendIsNotSuspended(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		if strings.Contains(b, "heavy") {
			hang(c, h, b)
			return
		}
		time.Sleep(20 * time.Millisecond)
		okReply(c, h, b)
	})
	cfg := testConfig("tcp", addr)
	cfg.ResponseTimeout = 60 * time.Millisecond
	_, proxy := startProxy(t, cfg)
	for i := 0; i < 12; i++ {
		wantFault(t, call(t, proxy, "/proxy/secret", rpc("heavy")), "504", "timed out")
	}
	if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "ok") {
		t.Fatalf("got %q", resp)
	}
}

func TestBusyBackendStaysReady(t *testing.T) {
	var slow atomic.Bool
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		if slow.Load() {
			hang(c, h, b)
			return
		}
		okReply(c, h, b)
	})
	s, proxy := startProxy(t, testConfig("tcp", addr))
	call(t, proxy, "/proxy/secret", rpc("x"))
	slow.Store(true)
	st := s.backends["default"]
	st.mu.Lock()
	st.lastReply = time.Now().Add(-2 * probeCacheTTL)
	st.mu.Unlock()
	if res := st.probe(context.Background(), 50*time.Millisecond); res.err != nil || !res.busy {
		t.Fatalf("%+v", res)
	}
}

func TestClientDisconnectFreesBackendSlot(t *testing.T) {
	closed := make(chan struct{})
	addr, calls := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		hang(c, h, b)
		close(closed)
	})
	cfg := testConfig("tcp", addr)
	cfg.ResponseTimeout = 30 * time.Second
	s, proxy := startProxy(t, cfg)
	c, _ := net.Dial("tcp", proxy)
	req, _ := testRequest(map[string]string{"REQUEST_URI": "/proxy/secret"}, []byte(rpc("x")))
	c.Write(req)
	eventually(t, "request upstream", func() bool { return calls.Load() == 1 })
	c.Close()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream connection still open")
	}
	eventually(t, "slot release", func() bool { return len(s.backends["default"].sem) == 0 })
}

func TestHalfClosedClientStillServedWhenDetectionIsOff(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		time.Sleep(100 * time.Millisecond)
		okReply(c, h, b)
	})
	cfg := testConfig("tcp", addr)
	cfg.ClientAbortDetection = false
	_, proxy := startProxy(t, cfg)
	c, _ := net.Dial("tcp", proxy)
	defer c.Close()
	req, _ := testRequest(map[string]string{"REQUEST_URI": "/proxy/secret"}, []byte(rpc("x")))
	c.Write(req)
	c.(*net.TCPConn).CloseWrite()
	if resp, _ := io.ReadAll(c); !strings.HasSuffix(string(resp), "ok") {
		t.Fatalf("got %q", resp)
	}
}

func TestSlowButMovingResponseIsNotCut(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, _ map[string]string, _ string) {
		io.WriteString(c, "Status: 200 OK\r\nContent-Length: 6\r\n\r\n")
		for i := 0; i < 6; i++ {
			time.Sleep(60 * time.Millisecond)
			io.WriteString(c, "x")
		}
	})
	cfg := testConfig("tcp", addr)
	cfg.ResponseTimeout, cfg.WriteTimeout = 200*time.Millisecond, 200*time.Millisecond
	_, proxy := startProxy(t, cfg)
	if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "xxxxxx") {
		t.Fatalf("got %q", resp)
	}
}

func TestResponseEndsAtContentLengthWithoutEOF(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) { okReply(c, h, b); hang(c, h, b) })
	_, proxy := startProxy(t, testConfig("tcp", addr))
	started := time.Now()
	if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "ok") || time.Since(started) > 500*time.Millisecond {
		t.Fatalf("got %q after %s", resp, time.Since(started))
	}
}

func TestLargeResponseIsIntact(t *testing.T) {
	want := strings.Repeat("0123456789abcdef", 200_000)
	addr, _ := fakeRtorrent(t, "unix", func(c net.Conn, _ map[string]string, _ string) {
		fmt.Fprintf(c, "Status: 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(want), want)
	})
	_, proxy := startProxy(t, testConfig("unix", addr))
	if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "\r\n\r\n"+want) {
		t.Fatalf("response damaged, %d bytes", len(resp))
	}
}

func TestBackendFailuresBecomeFaults(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := ln.Addr().String()
	ln.Close()
	_, proxy := startProxy(t, testConfig("tcp", dead))
	wantFault(t, call(t, proxy, "/proxy/secret", rpc("x")), "502", "connection refused")

	addr, _ := fakeRtorrent(t, "tcp", func(net.Conn, map[string]string, string) {})
	_, proxy = startProxy(t, testConfig("tcp", addr))
	wantFault(t, call(t, proxy, "/proxy/secret", rpc("x")), "502", "empty response")
}

func TestBusyBackendQueuesBriefly(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) {
		if strings.Contains(b, "slow") {
			time.Sleep(400 * time.Millisecond)
		} else {
			time.Sleep(30 * time.Millisecond)
		}
		okReply(c, h, b)
	})
	cfg := testConfig("tcp", addr)
	cfg.MaxConcurrentPerBackend = 1
	s, proxy := startProxy(t, cfg)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp := call(t, proxy, "/proxy/secret", rpc("x")); !strings.HasSuffix(resp, "ok") {
				t.Errorf("short burst failed: %q", resp)
			}
		}()
	}
	wg.Wait()
	wg.Add(1)
	go func() { defer wg.Done(); call(t, proxy, "/proxy/secret", rpc("slow")) }()
	eventually(t, "slot in use", func() bool { return len(s.backends["default"].sem) == 1 })
	wantFault(t, call(t, proxy, "/proxy/secret", rpc("x")), "503", "busy")
	wg.Wait()
}

func TestRejectionsReachTheClient(t *testing.T) {
	addr, calls := fakeRtorrent(t, "tcp", okReply)
	_, proxy := startProxy(t, testConfig("tcp", addr))
	big := strings.Repeat("x", 300_000)
	wantFault(t, call(t, proxy, "/proxy/wrong", big), "403", "invalid token")
	wantFault(t, call(t, proxy, "/proxy/wrong/nope", rpc("x")), "403", "invalid token")
	wantFault(t, call(t, proxy, "/proxy/secret/nope", rpc("x")), "404", "unknown backend")
	wantFault(t, call(t, proxy, "/other", rpc("x")), "403", "invalid route")
	wantFault(t, call(t, proxy, "/proxy/secret", strings.Repeat("x", 1<<20+1)), "413", "exceeds")
	cfg := testConfig("tcp", addr)
	cfg.AllowNet = "10.0.0.1"
	_, blocked := startProxy(t, cfg)
	wantFault(t, call(t, blocked, "/proxy/secret", big), "403", "source ip")
	if calls.Load() != 0 {
		t.Fatal("rejected request reached rTorrent")
	}
}

func TestUpstreamGetsOnlyNeededHeaders(t *testing.T) {
	got := make(chan map[string]string, 1)
	addr, _ := fakeRtorrent(t, "tcp", func(c net.Conn, h map[string]string, b string) { got <- h; okReply(c, h, b) })
	_, proxy := startProxy(t, testConfig("tcp", addr))
	c, _ := net.Dial("tcp", proxy)
	defer c.Close()
	req, _ := testRequest(map[string]string{"REQUEST_URI": "/proxy/secret", "CONTENT_TYPE": "application/json", "HTTP_COOKIE": "a=b", "HTTP_AUTHORIZATION": "x"}, []byte("{}"))
	c.Write(req)
	io.ReadAll(c)
	h := <-got
	if h["CONTENT_TYPE"] != "application/json" || h["REQUEST_URI"] != "/RPC2" || h["HTTP_COOKIE"] != "" || h["HTTP_AUTHORIZATION"] != "" {
		t.Fatalf("headers: %v", h)
	}
}

func multicall(name string, params ...string) string {
	var p strings.Builder
	for _, s := range params {
		p.WriteString("<value><string>" + xmlEscape(s) + "</string></value>")
	}
	return `<methodCall><methodName>system.multicall</methodName><params><param><value><array><data><value><struct>` +
		`<member><name>methodName</name><value><string>` + name + `</string></value></member>` +
		`<member><name>params</name><value><array><data>` + p.String() + `</data></array></value></member>` +
		`</struct></value></data></array></value></param></params></methodCall>`
}

func TestPolicyCannotBeBypassed(t *testing.T) {
	ro := Backend{Name: "ro", ReadOnly: true}
	rw := Backend{Name: "rw"}
	deny := Config{RPCDenyMethods: []string{"execute*", "d.erase"}}
	allow := Config{RPCAllowMethods: []string{"d.multicall2", "d.name", "system.multicall", "load.*"}}
	cases := []struct {
		name string
		cfg  Config
		b    Backend
		body string
		ok   bool
	}{
		{"ro read", Config{}, ro, rpc("d.name", "HASH"), true},
		{"ro list", Config{}, ro, rpc("d.multicall2", "", "main", "d.hash=", "d.custom=py_ratio_group", "d.is_open="), true},
		{"ro rutorrent trackers", Config{}, ro, rpc("d.multicall2", "", "main", `cat="$t.multicall=d.hash=,t.scrape_complete=,cat={#}"`), true},
		{"ro batch", Config{}, ro, multicall("d.name", "HASH"), true},
		{"ro erase", Config{}, ro, rpc("d.erase", "HASH"), false},
		{"ro setter", Config{}, ro, rpc("d.custom1.set", "HASH", "x"), false},
		{"ro legacy setter", Config{}, ro, rpc("d.set_custom1", "HASH", "x"), false},
		{"ro recheck", Config{}, ro, rpc("d.check_hash", "HASH"), false},
		{"ro throttle", Config{}, ro, rpc("throttle.global_down.max_rate.set", "", "1"), false},
		{"ro erase in list", Config{}, ro, rpc("d.multicall2", "", "main", "d.erase="), false},
		{"ro erase in filter", Config{}, ro, rpc("d.multicall.filtered", "", "main", "d.erase=", "d.name="), false},
		{"ro nested execute", Config{}, ro, rpc("d.multicall2", "", "main", "cat=$execute.capture=id"), false},
		{"ro nested escaped", Config{}, ro, rpc("d.multicall2", "", "main", `cat="\$exec\ute.capture=id"`), false},
		{"ro nested list", Config{}, ro, rpc("d.multicall2", "", "main", "cat=(execute.capture,id)"), false},
		{"ro branch", Config{}, ro, rpc("branch", "", "d.name=", "d.erase="), false},
		{"ro batch erase", Config{}, ro, multicall("d.erase", "HASH"), false},
		{"ro garbage", Config{}, ro, "not xml", false},
		{"ro json", Config{}, ro, `{"jsonrpc":"2.0","method":"d.erase"}`, false},
		{"ro comment", Config{}, ro, `<methodCall><methodName>d.erase<!-- -->d</methodName></methodCall>`, false},
		{"ro cdata", Config{}, ro, `<methodCall><methodName>d.erase<![CDATA[d]]></methodName></methodCall>`, false},
		{"ro two methods", Config{}, ro, `<methodCall><methodName>d.erase</methodName><methodName>d.name</methodName></methodCall>`, false},
		{"deny direct", deny, rw, rpc("execute.throw", "", "id"), false},
		{"deny batch", deny, rw, multicall("execute.throw", "", "id"), false},
		{"deny load command", deny, rw, rpc("load.start", "", "http://x/a.torrent", "execute.nothrow=id"), false},
		{"deny via method.insert", deny, rw, rpc("method.insert", "", "x", "simple", "execute.nothrow=id"), false},
		{"deny leaves others", deny, rw, rpc("d.start", "HASH"), true},
		{"deny label", deny, rw, rpc("d.custom1.set", "HASH", "tv=hd"), true},
		{"allow list", allow, rw, rpc("d.multicall2", "", "main", "d.name="), true},
		{"allow list other", allow, rw, rpc("d.multicall2", "", "main", "d.hash="), false},
		{"allow load url", allow, rw, rpc("load.normal", "", "http://x/?passkey=1"), true},
		{"allow load command", allow, rw, rpc("load.normal", "", "http://x/", "d.erase="), false},
		{"no policy garbage", Config{}, rw, "not xml", true},
	}
	for _, c := range cases {
		if err := checkRPCBody(c.cfg, c.b, []byte(c.body)); (err == nil) != c.ok {
			t.Errorf("%s: err=%v, want ok=%t", c.name, err, c.ok)
		}
	}
}

func TestReadOnlyCoversPyTorrentReads(t *testing.T) {
	for _, m := range strings.Fields(`d.base_path d.bitfield d.check_hash= d.chunks_hashed d.completed_bytes d.is_open d.peers_connected
		d.timestamp.finished d.tracker_size d.session_file d.views.has f.priority f.range_first p.is_snubbed t.is_enabled t.scrape_complete
		network.port_open network.open_sockets network.http.current_open network.max_open_files throttle.global_down.max_rate
		throttle.max_uploads.div pieces.hash.on_completion pieces.memory.max dht.mode system.hostname system.time_seconds session.path directory.default`) {
		if want := m != "d.check_hash="; isReadOnlyRPCMethod(strings.TrimSuffix(m, "=")) != want {
			t.Errorf("%s: want read-only=%t", m, want)
		}
	}
}

func TestLocalMethodsWorkWhileBackendIsDown(t *testing.T) {
	cfg := testConfig("tcp", "127.0.0.1:1")
	cfg.SystemProxyEnabled, cfg.SystemProxyDiskPaths = true, "/"
	_, proxy := startProxy(t, cfg)
	for i := 0; i < 5; i++ {
		call(t, proxy, "/proxy/secret", rpc("x"))
	}
	if resp := call(t, proxy, "/proxy/secret", rpc("proxy.system.disk", "/")); !strings.Contains(resp, "total_bytes") {
		t.Fatalf("got %q", resp)
	}
}

func TestReadyReportsHungBackend(t *testing.T) {
	addr, _ := fakeRtorrent(t, "tcp", hang)
	good, calls := fakeRtorrent(t, "tcp", okReply)
	cfg := testConfig("tcp", addr)
	cfg.HealthcheckEnabled, cfg.MetricsEnabled = true, true
	cfg.DialTimeout = 100 * time.Millisecond
	cfg.BackendsConfig = "good=tcp://" + good
	cfg.targetExplicit = true
	s, _ := startProxy(t, cfg)
	get := func(h func(w *httptest.ResponseRecorder)) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h(w)
		return w
	}
	r := httptest.NewRequest("GET", "/ready", nil)
	w := get(func(w *httptest.ResponseRecorder) { s.handleHealth(w, r, true) })
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"default": "error"`) || !strings.Contains(w.Body.String(), `"good": "ok"`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	w = get(func(w *httptest.ResponseRecorder) { s.handleMetrics(w, r) })
	if !strings.Contains(w.Body.String(), `rpc_backend_up{backend="default"} 0`) || !strings.Contains(w.Body.String(), `rpc_backend_up{backend="good"} 1`) {
		t.Fatal(w.Body)
	}
	if calls.Load() != 1 {
		t.Fatalf("probe is not cached: %d calls", calls.Load())
	}
	s.backends["default"].Implicit = true
	if w = get(func(w *httptest.ResponseRecorder) { s.handleHealth(w, r, true) }); w.Code != 200 {
		t.Fatalf("unconfigured default backend breaks readiness: %d", w.Code)
	}
}

func TestTokenIsNeverLogged(t *testing.T) {
	for _, uri := range []string{"/proxy/secret", "/proxy/secret/rt1", "//proxy/secret/a/b", "/x/proxy/secret?token=secret", "/api?token=secret"} {
		if got := redactTokenInProxyURI(uri); strings.Contains(got, "secret") {
			t.Errorf("%s -> %s", uri, got)
		}
	}
}

func TestConfigPrecedenceAndValueWithEquals(t *testing.T) {
	dir := t.TempDir()
	yaml, env := filepath.Join(dir, "c.yaml"), filepath.Join(dir, "c.env")
	os.WriteFile(yaml, []byte("token: \"abc=\"\nlisten_addr: \"127.0.0.1:1\"\nresponse_timeout: \"40s\"\n"), 0600)
	os.WriteFile(env, []byte("LISTEN_ADDR=127.0.0.1:2\n"), 0600)
	cfg := loadConfigWithFiles(yaml, env)
	if cfg.Token != "abc=" || cfg.ListenAddr != "127.0.0.1:2" || cfg.ResponseTimeout != 40*time.Second {
		t.Fatalf("token=%q listen=%q response=%s", cfg.Token, cfg.ListenAddr, cfg.ResponseTimeout)
	}
	cfg.AllowNet = "nonsense"
	if cfg.validate() == nil {
		t.Fatal("bad ALLOW_NET passed --check-config")
	}
}

func BenchmarkForward(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 1<<20)
	addr, _ := fakeRtorrent(b, "tcp", func(c net.Conn, _ map[string]string, _ string) {
		fmt.Fprintf(c, "Status: 200 OK\r\nContent-Length: %d\r\n\r\n", len(payload))
		c.Write(payload)
	})
	_, proxy := startProxy(b, testConfig("tcp", addr))
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		call(b, proxy, "/proxy/secret", rpc("x"))
	}
}
