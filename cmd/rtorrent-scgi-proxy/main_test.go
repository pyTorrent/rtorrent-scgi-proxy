package main

import (
	"bufio"
	"bytes"
	"io"
	"log"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestCLIHelpAndVersion(t *testing.T) {
	oldVersion := version
	version = "9.9.9-test"
	defer func() { version = oldVersion }()

	var out bytes.Buffer
	if !handleCLIArgs([]string{"-h"}, &out) {
		t.Fatal("-h should be handled")
	}
	if !strings.Contains(out.String(), "Usage:") || !strings.Contains(out.String(), "BACKENDS") {
		t.Fatalf("unexpected help output: %q", out.String())
	}

	out.Reset()
	if !handleCLIArgs([]string{"--version"}, &out) {
		t.Fatal("--version should be handled")
	}
	if strings.TrimSpace(out.String()) != "rtorrent-scgi-proxy 9.9.9-test" {
		t.Fatalf("unexpected version output: %q", out.String())
	}

	out.Reset()
	if handleCLIArgs(nil, &out) {
		t.Fatal("empty args should not be handled")
	}
}

func TestParseSCGIHeaders(t *testing.T) {
	raw := []byte("CONTENT_LENGTH\x000\x00SCGI\x001\x00REQUEST_URI\x00/proxy/token\x00")
	h, err := parseSCGIHeaders(raw)
	if err != nil {
		t.Fatalf("parseSCGIHeaders returned error: %v", err)
	}
	if h["CONTENT_LENGTH"] != "0" || h["SCGI"] != "1" || h["REQUEST_URI"] != "/proxy/token" {
		t.Fatalf("unexpected headers: %#v", h)
	}
}

func TestBuildSCGIRequestRoundTrip(t *testing.T) {
	body := []byte("<methodCall/>")
	req, err := buildSCGIRequest(map[string]string{
		"CONTENT_LENGTH": "999",
		"SCGI":           "1",
		"REQUEST_URI":    "/RPC2",
	}, body)
	if err != nil {
		t.Fatalf("buildSCGIRequest returned error: %v", err)
	}
	br := bufio.NewReader(strings.NewReader(string(req)))
	raw, err := readNetstring(br, 4096)
	if err != nil {
		t.Fatalf("readNetstring returned error: %v", err)
	}
	h, err := parseSCGIHeaders(raw)
	if err != nil {
		t.Fatalf("parseSCGIHeaders returned error: %v", err)
	}
	if h["CONTENT_LENGTH"] != "13" || h["REQUEST_URI"] != "/RPC2" {
		t.Fatalf("unexpected rewritten headers: %#v", h)
	}
	gotBody, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if string(gotBody) != string(body) {
		t.Fatalf("unexpected body: %q", gotBody)
	}
}

func TestAllowRules(t *testing.T) {
	rules, err := parseAllowRules("10.0.0.0/8, 192.168.1.10")
	if err != nil {
		t.Fatalf("parseAllowRules returned error: %v", err)
	}
	if !rules.Allows(net.ParseIP("10.2.3.4")) {
		t.Fatal("CIDR rule should allow 10.2.3.4")
	}
	if !rules.Allows(net.ParseIP("192.168.1.10")) {
		t.Fatal("single IP rule should allow 192.168.1.10")
	}
	if rules.Allows(net.ParseIP("172.16.0.1")) {
		t.Fatal("rules should block 172.16.0.1")
	}
}

func TestEndToEndProxy(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("upstream listen: %v", err)
	}
	defer upstream.Close()

	upstreamDone := make(chan error, 1)
	go func() {
		conn, err := upstream.Accept()
		if err != nil {
			upstreamDone <- err
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		raw, err := readNetstring(br, 4096)
		if err != nil {
			upstreamDone <- err
			return
		}
		h, err := parseSCGIHeaders(raw)
		if err != nil {
			upstreamDone <- err
			return
		}
		if h["REQUEST_URI"] != "/RPC2" {
			upstreamDone <- unexpectedErr("REQUEST_URI", h["REQUEST_URI"])
			return
		}
		cl, err := parseContentLength(h["CONTENT_LENGTH"], 1024)
		if err != nil {
			upstreamDone <- err
			return
		}
		if _, err := io.CopyN(io.Discard, br, int64(cl)); err != nil {
			upstreamDone <- err
			return
		}
		_, err = io.WriteString(conn, "Status: 200 OK\r\nContent-Type: text/xml\r\nContent-Length: 2\r\n\r\nok")
		upstreamDone <- err
	}()

	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	defer proxy.Close()

	cfg := Config{
		Token:           "secret",
		TargetNetwork:   "tcp",
		TargetAddress:   upstream.Addr().String(),
		TargetURI:       "/RPC2",
		ReadTimeout:     time.Second,
		WriteTimeout:    time.Second,
		DialTimeout:     time.Second,
		MaxHeaderBytes:  4096,
		MaxContentBytes: 1024,
	}
	rules, err := parseAllowRules("127.0.0.1")
	if err != nil {
		t.Fatalf("parseAllowRules: %v", err)
	}

	go func() {
		conn, err := proxy.Accept()
		if err == nil {
			handleConn(conn, cfg, rules, nil)
		}
	}()

	client, err := net.Dial("tcp", proxy.Addr().String())
	if err != nil {
		t.Fatalf("client dial: %v", err)
	}
	defer client.Close()

	req, err := buildSCGIRequest(map[string]string{
		"CONTENT_LENGTH": "0",
		"SCGI":           "1",
		"REQUEST_URI":    "/proxy/secret",
	}, []byte("ping"))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if _, err := client.Write(req); err != nil {
		t.Fatalf("client write: %v", err)
	}
	resp, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if !strings.Contains(string(resp), "ok") {
		t.Fatalf("unexpected response: %q", resp)
	}
	if err := <-upstreamDone; err != nil {
		t.Fatalf("upstream error: %v", err)
	}
}

type unexpectedError string

func (e unexpectedError) Error() string { return string(e) }

func unexpectedErr(field, got string) error {
	return unexpectedError(field + "=" + got)
}

func TestLocalSystemProxyMethods(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()

	cfg := Config{SystemProxyEnabled: true, SystemProxyDiskPaths: "/"}
	body := []byte(`<?xml version="1.0"?><methodCall><methodName>proxy.system.load</methodName></methodCall>`)

	done := make(chan error, 1)
	go func() {
		handled, err := handleLocalSystemMethod(server, cfg, body)
		server.Close()
		if err != nil {
			done <- err
			return
		}
		if !handled {
			done <- unexpectedError("method was not handled")
			return
		}
		done <- nil
	}()

	resp, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("handleLocalSystemMethod: %v", err)
	}
	if !strings.Contains(string(resp), "Status: 200 OK") || !strings.Contains(string(resp), "load1") {
		t.Fatalf("unexpected response: %q", resp)
	}
}

func TestLocalSystemProxyUnknownMethodFallsThrough(t *testing.T) {
	cfg := Config{SystemProxyEnabled: true, SystemProxyDiskPaths: "/"}
	body := []byte(`<?xml version="1.0"?><methodCall><methodName>d.multicall2</methodName></methodCall>`)
	handled, err := handleLocalSystemMethod(nil, cfg, body)
	if err != nil {
		t.Fatalf("handleLocalSystemMethod returned error: %v", err)
	}
	if handled {
		t.Fatal("unknown method should be forwarded to upstream")
	}
}

func TestDiskPathAllowlist(t *testing.T) {
	_, err := cleanAllowedDiskPath("/var/lib/rtorrent", "/etc")
	if err == nil {
		t.Fatal("expected path outside allowlist to be rejected")
	}
	got, err := cleanAllowedDiskPath("/var/lib", "/var/lib/rtorrent")
	if err != nil {
		t.Fatalf("expected allowed path: %v", err)
	}
	if got != "/var/lib/rtorrent" {
		t.Fatalf("unexpected clean path: %s", got)
	}
}

func TestExtractRouteDefaultAndNamedBackend(t *testing.T) {
	token, backend, err := extractRoute("/proxy/secret")
	if err != nil {
		t.Fatalf("extractRoute default returned error: %v", err)
	}
	if token != "secret" || backend != "default" {
		t.Fatalf("unexpected default route token=%q backend=%q", token, backend)
	}

	token, backend, err = extractRoute("/proxy/secret/rt2")
	if err != nil {
		t.Fatalf("extractRoute named returned error: %v", err)
	}
	if token != "secret" || backend != "rt2" {
		t.Fatalf("unexpected named route token=%q backend=%q", token, backend)
	}
}

func TestParseBackendsKeepsDefaultCompatibility(t *testing.T) {
	backends, err := parseBackends("rt1=tcp://127.0.0.1:5001,rt2=tcp://127.0.0.1:5002|/RPC2", Backend{
		Name: "default", Network: "tcp", Address: "127.0.0.1:5000", URI: "/RPC2",
	})
	if err != nil {
		t.Fatalf("parseBackends returned error: %v", err)
	}
	if backends["default"].Address != "127.0.0.1:5000" {
		t.Fatalf("default backend should keep legacy TARGET_ADDRESS, got %#v", backends["default"])
	}
	if backends["rt1"].Address != "127.0.0.1:5001" || backends["rt2"].Address != "127.0.0.1:5002" {
		t.Fatalf("unexpected named backends: %#v", backends)
	}
}

func TestParseBackendsRejectsUnsafeBackendNamesAndWildcardHosts(t *testing.T) {
	fallback := Backend{Name: "default", Network: "tcp", Address: "127.0.0.1:5000", URI: "/RPC2"}
	if _, err := parseBackends("bad/name=tcp://127.0.0.1:5001", fallback); err == nil {
		t.Fatal("expected invalid backend name to be rejected")
	}
	if _, err := parseBackends("rt1=tcp://0.0.0.0:5001", fallback); err == nil {
		t.Fatal("expected wildcard backend host to be rejected")
	}
}

func TestEndToEndNamedBackend(t *testing.T) {
	upstreamDefault, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("default upstream listen: %v", err)
	}
	defer upstreamDefault.Close()

	upstreamNamed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("named upstream listen: %v", err)
	}
	defer upstreamNamed.Close()

	namedDone := make(chan error, 1)
	go func() {
		conn, err := upstreamNamed.Accept()
		if err != nil {
			namedDone <- err
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		raw, err := readNetstring(br, 4096)
		if err != nil {
			namedDone <- err
			return
		}
		h, err := parseSCGIHeaders(raw)
		if err != nil {
			namedDone <- err
			return
		}
		if h["REQUEST_URI"] != "/RPC2" {
			namedDone <- unexpectedErr("REQUEST_URI", h["REQUEST_URI"])
			return
		}
		cl, err := parseContentLength(h["CONTENT_LENGTH"], 1024)
		if err != nil {
			namedDone <- err
			return
		}
		if _, err := io.CopyN(io.Discard, br, int64(cl)); err != nil {
			namedDone <- err
			return
		}
		_, err = io.WriteString(conn, "Status: 200 OK\r\nContent-Type: text/xml\r\nContent-Length: 5\r\n\r\nnamed")
		namedDone <- err
	}()

	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	defer proxy.Close()

	cfg := Config{
		Token:           "secret",
		TargetNetwork:   "tcp",
		TargetAddress:   upstreamDefault.Addr().String(),
		TargetURI:       "/RPC2",
		BackendsConfig:  "rt2=tcp://" + upstreamNamed.Addr().String(),
		ReadTimeout:     time.Second,
		WriteTimeout:    time.Second,
		DialTimeout:     time.Second,
		MaxHeaderBytes:  4096,
		MaxContentBytes: 1024,
	}
	if err := cfg.validate(); err != nil {
		t.Fatalf("cfg.validate: %v", err)
	}
	rules, err := parseAllowRules("127.0.0.1")
	if err != nil {
		t.Fatalf("parseAllowRules: %v", err)
	}

	go func() {
		conn, err := proxy.Accept()
		if err == nil {
			handleConn(conn, cfg, rules, nil)
		}
	}()

	client, err := net.Dial("tcp", proxy.Addr().String())
	if err != nil {
		t.Fatalf("client dial: %v", err)
	}
	defer client.Close()

	req, err := buildSCGIRequest(map[string]string{
		"CONTENT_LENGTH": "0",
		"SCGI":           "1",
		"REQUEST_URI":    "/proxy/secret/rt2",
	}, []byte("ping"))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if _, err := client.Write(req); err != nil {
		t.Fatalf("client write: %v", err)
	}
	resp, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if !strings.Contains(string(resp), "named") {
		t.Fatalf("unexpected response: %q", resp)
	}
	if err := <-namedDone; err != nil {
		t.Fatalf("named upstream error: %v", err)
	}
}

func TestRPCDebugLogRedactsTokenAndLogsMethod(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{
		DebugRPCEnabled: true,
		rpcLogger:       log.New(&out, "", 0),
	}
	logRPCRequest(cfg, "127.0.0.1:1234", "rt1", "/proxy/super-secret/rt1", "d.multicall2", []string{"sensitive"}, 123, false)
	line := out.String()
	if !strings.Contains(line, `backend="rt1"`) || !strings.Contains(line, `method="d.multicall2"`) || !strings.Contains(line, "handled=upstream") {
		t.Fatalf("missing expected fields: %q", line)
	}
	if strings.Contains(line, "super-secret") || strings.Contains(line, "sensitive") {
		t.Fatalf("log leaked token or params: %q", line)
	}
	if !strings.Contains(line, `/proxy/<redacted>/rt1`) {
		t.Fatalf("token was not redacted: %q", line)
	}
}

func TestRPCDebugLogCanIncludeParamsExplicitly(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{
		DebugRPCEnabled:     true,
		RPCLogIncludeParams: true,
		rpcLogger:           log.New(&out, "", 0),
	}
	logRPCRequest(cfg, "127.0.0.1:1234", "default", "/proxy/token", "proxy.system.disk", []string{"/home"}, 50, true)
	line := out.String()
	if !strings.Contains(line, `params="/home"`) || !strings.Contains(line, "handled=local") {
		t.Fatalf("missing params/local fields: %q", line)
	}
	if strings.Contains(line, "token") {
		t.Fatalf("log leaked token: %q", line)
	}
}

func TestRPCLogPathMustBeAbsolute(t *testing.T) {
	cfg := Config{
		Token:           "secret",
		TargetNetwork:   "tcp",
		TargetAddress:   "127.0.0.1:5000",
		TargetURI:       "/RPC2",
		MaxHeaderBytes:  4096,
		MaxContentBytes: 4096,
		RPCLogPath:      "relative.log",
	}
	if err := cfg.validate(); err == nil {
		t.Fatal("expected relative RPC_LOG_PATH to be rejected")
	}
}

func TestBackendTokenAndReadOnlyPolicy(t *testing.T) {
	backends, err := parseBackends("rt1=tcp://127.0.0.1:5001", Backend{Name: "default", Network: "tcp", Address: "127.0.0.1:5000", URI: "/RPC2"})
	if err != nil {
		t.Fatalf("parseBackends: %v", err)
	}
	b := backends["rt1"]
	b.Token = "tok1"
	b.ReadOnly = true
	if !tokenAllowed("tok1", "global", b.Token) || !tokenAllowed("global", "global", b.Token) || tokenAllowed("bad", "global", b.Token) {
		t.Fatal("unexpected tokenAllowed result")
	}
	if err := checkRPCPolicy(Config{}, b, "d.multicall2"); err != nil {
		t.Fatalf("read method should be allowed: %v", err)
	}
	if err := checkRPCPolicy(Config{}, b, "d.erase"); err == nil {
		t.Fatal("write method should be denied for read-only backend")
	}
}

func TestEmptyACLAllowsCommonRPCMethods(t *testing.T) {
	cfg := Config{RPCAllowMethods: csvList("[]"), RPCDenyMethods: csvList("[]")}
	b := Backend{Name: "rt1"}
	for _, method := range []string{"system.client_version", "d.multicall2", "download_list"} {
		if err := checkRPCPolicy(cfg, b, method); err != nil {
			t.Fatalf("%s should be allowed with empty ACL: %v", method, err)
		}
	}
}

func TestConfigFileParsesBackends(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/config.yaml"
	body := `TOKEN: secret
LISTEN_ADDR: 127.0.0.1:5050
backends:
  movies:
    url: tcp://127.0.0.1:5000
    read_only: true
    token: movie-token
  series:
    url: tcp://127.0.0.1:5001
`
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	vals, err := readConfigFile(path)
	if err != nil {
		t.Fatalf("readConfigFile: %v", err)
	}
	if !strings.Contains(vals["BACKENDS"], "movies=tcp://127.0.0.1:5000") || !strings.Contains(vals["BACKENDS"], "series=tcp://127.0.0.1:5001") {
		t.Fatalf("BACKENDS not parsed: %#v", vals)
	}
	if vals["BACKEND_TOKENS"] != "movies=movie-token" || vals["READ_ONLY_BACKENDS"] != "movies" {
		t.Fatalf("backend options not parsed: %#v", vals)
	}
}

func TestLogRedactsParamsForConfiguredMethods(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{DebugRPCEnabled: true, RPCLogIncludeParams: true, RPCLogRedactMethods: []string{"system.*"}, rpcLogger: log.New(&out, "", 0)}
	logRPCRequest(cfg, "127.0.0.1:1", "default", "/proxy/token", "system.method.set_key", []string{"secret"}, 1, false)
	line := out.String()
	if strings.Contains(line, "secret") || !strings.Contains(line, "<redacted>") {
		t.Fatalf("params not redacted: %q", line)
	}
}

func TestReadConfigFileYAMLListsAndNestedSections(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "config-*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(`listen_addr: "127.0.0.1:5050"
token: "localproxy"
allow_net:
  - "127.0.0.1"
  - "10.0.0.0/8"
backends:
  rt1:
    url: "tcp://127.0.0.1:5000"
    read_only: true
system_proxy:
  enabled: true
  disk_paths:
    - "/"
    - "/home"
rpc_acl:
  allow_methods: []
  deny_methods:
    - "execute.*"
    - "system.method.*"
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	vals, err := readConfigFile(f.Name())
	if err != nil {
		t.Fatalf("readConfigFile returned error: %v", err)
	}
	if vals["ALLOW_NET"] != "10.0.0.0/8,127.0.0.1" {
		t.Fatalf("unexpected ALLOW_NET: %q", vals["ALLOW_NET"])
	}
	if vals["SYSTEM_PROXY_DISK_PATHS"] != "/,/home" {
		t.Fatalf("unexpected SYSTEM_PROXY_DISK_PATHS: %q", vals["SYSTEM_PROXY_DISK_PATHS"])
	}
	if vals["RPC_DENY_METHODS"] != "execute.*,system.method.*" {
		t.Fatalf("unexpected RPC_DENY_METHODS: %q", vals["RPC_DENY_METHODS"])
	}
	if vals["BACKENDS"] != "rt1=tcp://127.0.0.1:5000" {
		t.Fatalf("unexpected BACKENDS: %q", vals["BACKENDS"])
	}
	if vals["READ_ONLY_BACKENDS"] != "rt1" {
		t.Fatalf("unexpected READ_ONLY_BACKENDS: %q", vals["READ_ONLY_BACKENDS"])
	}
}

func TestControlAPIAllowsLocalWithoutTokenWhenConfigured(t *testing.T) {
	cfg := Config{
		Token:                   "secret",
		ControlAPIEnabled:       true,
		ControlAPITokenRequired: false,
		ControlAPIAllowNet:      "127.0.0.1",
		Backends: map[string]Backend{
			"default": {Name: "default", Network: "tcp", Address: "127.0.0.1:5000", URI: "/RPC2"},
		},
	}
	r := httptest.NewRequest("GET", "http://127.0.0.1/api/backends", nil)
	r.RemoteAddr = "127.0.0.1:12345"
	if !apiAllowed(r, cfg) {
		t.Fatal("local control API request should be allowed without token")
	}
}

func TestAccessLogIncludesControlPath(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{AccessLogEnabled: true, accessLogger: log.New(&out, "", 0)}
	logAccess(cfg, "control", "127.0.0.1:1", "", "GET", "/api/status", "", 200, time.Millisecond, 12, 0)
	line := out.String()
	if !strings.Contains(line, `type="control"`) || !strings.Contains(line, `path="/api/status"`) || !strings.Contains(line, "status=200") {
		t.Fatalf("unexpected access log: %q", line)
	}
}

func TestConfigFileParsesAPIAndAccessLog(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "config-*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(`token: secret
api:
  enabled: true
  allow_net:
    - "127.0.0.1"
    - "10.0.0.0/8"
  token_required: false
  expose_backend_addresses: true
access_log:
  enabled: true
  path: "/var/log/rtorrent-scgi-proxy/access.log"
  include_health: true
  include_metrics: false
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	vals, err := readConfigFile(f.Name())
	if err != nil {
		t.Fatalf("readConfigFile returned error: %v", err)
	}
	if vals["CONTROL_API_ALLOW_NET"] != "10.0.0.0/8,127.0.0.1" || vals["CONTROL_API_EXPOSE_BACKEND_ADDRESSES"] != "true" {
		t.Fatalf("unexpected api values: %#v", vals)
	}
	if vals["ACCESS_LOG_PATH"] != "/var/log/rtorrent-scgi-proxy/access.log" || vals["ACCESS_LOG_INCLUDE_METRICS"] != "false" {
		t.Fatalf("unexpected access_log values: %#v", vals)
	}
}
