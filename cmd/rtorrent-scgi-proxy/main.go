package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var version = "dev"

type Config struct {
	ConfigFile               string
	EnvFile                  string
	ListenAddr               string
	Token                    string
	TargetNetwork            string
	TargetAddress            string
	TargetURI                string
	BackendsConfig           string
	BackendTokensConfig      string
	Backends                 map[string]Backend
	AllowNet                 string
	ReadTimeout              time.Duration
	WriteTimeout             time.Duration
	DialTimeout              time.Duration
	MaxHeaderBytes           int
	MaxContentBytes          int
	SystemProxyEnabled       bool
	SystemProxyDiskPaths     string
	DebugRPCEnabled          bool
	RPCLogPath               string
	RPCLogIncludeParams      bool
	RPCLogRedactMethods      []string
	HealthcheckEnabled       bool
	HealthcheckTokenRequired bool
	MetricsEnabled           bool
	MetricsTokenRequired     bool
	StartupDiagnostics       bool
	ControlListenAddr        string
	MaxConcurrentRequests    int
	MaxConcurrentPerBackend  int
	ReadOnlyBackends         map[string]bool
	RPCAllowMethods          []string
	RPCDenyMethods           []string
	rpcLogger                *log.Logger
	rpcLogFile               *os.File
	AccessLogEnabled         bool
	AccessLogPath            string
	AccessLogIncludeHealth   bool
	AccessLogIncludeMetrics  bool
	accessLogger             *log.Logger
	accessLogFile            *os.File
	ControlAPIEnabled        bool
	ControlAPITokenRequired  bool
	ControlAPIAllowNet       string
	ControlAPIExposeBackends bool
	metrics                  *Metrics
}

type Backend struct {
	Name     string
	Network  string
	Address  string
	URI      string
	Token    string
	ReadOnly bool
}

type Metrics struct {
	RequestsTotal   atomic.Uint64
	ErrorsTotal     atomic.Uint64
	LocalTotal      atomic.Uint64
	BackendRequests sync.Map // name -> *atomic.Uint64
	BackendErrors   sync.Map // name -> *atomic.Uint64
}

type AllowRule struct {
	any bool
	ip  net.IP
	net *net.IPNet
}

func main() {
	cfgPath, envPath, checkConfig, handled := parseCLIArgs(os.Args[1:], os.Stdout)
	if handled {
		return
	}
	cfg := loadConfigWithFiles(cfgPath, envPath)
	if err := cfg.validate(); err != nil {
		log.Fatalf("config error: %v", err)
	}
	if checkConfig {
		if err := cfg.checkRuntimeAccess(); err != nil {
			log.Fatalf("runtime access error: %v", err)
		}
		fmt.Println("config ok")
		return
	}
	if err := runServer(cfg); err != nil {
		log.Fatalf("server error: %v", err)
	}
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
	cfg.metrics = &Metrics{}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var control *http.Server
	if cfg.ControlListenAddr != "" && (cfg.HealthcheckEnabled || cfg.MetricsEnabled || cfg.ControlAPIEnabled) {
		control = startControlServer(ctx, cfg)
	}

	log.Printf("rtorrent-scgi-proxy version=%s listening=%s control=%s backends=%s allow=%s system_proxy=%t debug_rpc=%t",
		version, cfg.ListenAddr, cfg.ControlListenAddr, backendNames(cfg.Backends), cfg.AllowNet, cfg.SystemProxyEnabled, cfg.DebugRPCEnabled)
	if cfg.StartupDiagnostics {
		logStartupDiagnostics(cfg)
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var wg sync.WaitGroup
	var globalSem chan struct{}
	if cfg.MaxConcurrentRequests > 0 {
		globalSem = make(chan struct{}, cfg.MaxConcurrentRequests)
	}
	backendSems := map[string]chan struct{}{}
	if cfg.MaxConcurrentPerBackend > 0 {
		for name := range cfg.Backends {
			backendSems[name] = make(chan struct{}, cfg.MaxConcurrentPerBackend)
		}
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				wg.Wait()
				if control != nil {
					shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = control.Shutdown(shutdownCtx)
					cancel()
				}
				return nil
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}
		if globalSem != nil {
			select {
			case globalSem <- struct{}{}:
			default:
				writeSimpleResponse(conn, "503 Service Unavailable", "too many concurrent requests\n")
				conn.Close()
				continue
			}
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			if globalSem != nil {
				defer func() { <-globalSem }()
			}
			handleConn(c, cfg, allowRule, backendSems)
		}(conn)
	}
}

func handleCLIArgs(args []string, out io.Writer) bool {
	_, _, _, handled := parseCLIArgs(args, out)
	return handled
}

func parseCLIArgs(args []string, out io.Writer) (configFile, envFile string, checkConfig bool, handled bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch arg {
		case "-h", "--help":
			printHelp(out)
			return "", "", false, true
		case "-v", "--version":
			fprintf(out, "rtorrent-scgi-proxy %s\n", version)
			return "", "", false, true
		case "--check-config":
			checkConfig = true
		case "--config":
			if i+1 >= len(args) {
				log.Fatal("--config requires a path")
			}
			i++
			configFile = args[i]
		case "--env-file":
			if i+1 >= len(args) {
				log.Fatal("--env-file requires a path")
			}
			i++
			envFile = args[i]
		default:
			if strings.HasPrefix(arg, "--config=") {
				configFile = strings.TrimPrefix(arg, "--config=")
			} else if strings.HasPrefix(arg, "--env-file=") {
				envFile = strings.TrimPrefix(arg, "--env-file=")
			} else {
				log.Fatalf("unknown flag: %s", arg)
			}
		}
	}
	return configFile, envFile, checkConfig, false
}

func printHelp(out io.Writer) {
	fprintf(out, `rtorrent-scgi-proxy %s

Usage:
  rtorrent-scgi-proxy [flags]

Flags:
  -h, --help            Show this help and exit.
  -v, --version         Show version and exit.
  --check-config        Validate config and exit.
  --config PATH         Load config file.
  --env-file PATH       Load .env file before environment variables.

Configuration can come from a config file, .env file, or environment variables.
Environment variables override file values.

Core:
  LISTEN_ADDR, TOKEN, TARGET_NETWORK, TARGET_ADDRESS, TARGET_URI, BACKENDS
  CONFIG_FILE, ENV_FILE, ALLOW_NET

Security and limits:
  BACKEND_TOKENS, READ_ONLY_BACKENDS, RPC_ALLOW_METHODS, RPC_DENY_METHODS
  MAX_BODY_BYTES, MAX_HEADER_BYTES, MAX_CONCURRENT_REQUESTS, MAX_CONCURRENT_PER_BACKEND
  SCGI_CONNECT_TIMEOUT, SCGI_READ_TIMEOUT, SCGI_WRITE_TIMEOUT

Local system XML-RPC:
  SYSTEM_PROXY_ENABLED, SYSTEM_PROXY_DISK_PATHS

Debug logging:
  DEBUG_RPC, RPC_LOG_PATH, RPC_LOG_INCLUDE_PARAMS, RPC_LOG_REDACT_METHODS

Control HTTP API:
  CONTROL_LISTEN_ADDR, HEALTHCHECK_ENABLED, HEALTHCHECK_TOKEN_REQUIRED
  METRICS_ENABLED, METRICS_TOKEN_REQUIRED
  CONTROL_API_ENABLED, CONTROL_API_ALLOW_NET, CONTROL_API_TOKEN_REQUIRED

Access logging:
  ACCESS_LOG_ENABLED, ACCESS_LOG_PATH, ACCESS_LOG_INCLUDE_HEALTH, ACCESS_LOG_INCLUDE_METRICS

Startup diagnostics:
  STARTUP_DIAGNOSTICS=true logs one-time startup diagnostics and backend TCP probes.

Routes:
  /proxy/<TOKEN>           Default backend
  /proxy/<TOKEN>/<name>    Named backend from BACKENDS
`, version)
}

func fprintf(out io.Writer, format string, args ...any) {
	if out == nil {
		return
	}
	_, _ = fmt.Fprintf(out, format, args...)
}

func loadConfig() Config {
	return loadConfigWithFiles("", "")
}

func loadConfigWithFiles(configPath, envPath string) Config {
	if envPath == "" {
		envPath = strings.TrimSpace(os.Getenv("ENV_FILE"))
	}
	fileVals := map[string]string{}
	if envPath != "" {
		vals, err := readKeyValueFile(envPath)
		if err != nil {
			log.Fatalf("ENV_FILE error: %v", err)
		}
		mergeMap(fileVals, vals)
	}
	if configPath == "" {
		configPath = strings.TrimSpace(os.Getenv("CONFIG_FILE"))
	}
	if configPath != "" {
		vals, err := readConfigFile(configPath)
		if err != nil {
			log.Fatalf("CONFIG_FILE error: %v", err)
		}
		mergeMap(fileVals, vals)
	}
	get := func(key, def string) string {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
		if v := strings.TrimSpace(fileVals[key]); v != "" {
			return v
		}
		return def
	}
	return Config{
		ConfigFile:               configPath,
		EnvFile:                  envPath,
		ListenAddr:               get("LISTEN_ADDR", "127.0.0.1:5050"),
		Token:                    get("TOKEN", ""),
		TargetNetwork:            get("TARGET_NETWORK", "tcp"),
		TargetAddress:            get("TARGET_ADDRESS", "127.0.0.1:5000"),
		TargetURI:                get("TARGET_URI", "/RPC2"),
		BackendsConfig:           get("BACKENDS", ""),
		BackendTokensConfig:      get("BACKEND_TOKENS", ""),
		AllowNet:                 get("ALLOW_NET", "127.0.0.1"),
		ReadTimeout:              durationValue("SCGI_READ_TIMEOUT", get("SCGI_READ_TIMEOUT", get("READ_TIMEOUT", "15s")), 15*time.Second),
		WriteTimeout:             durationValue("SCGI_WRITE_TIMEOUT", get("SCGI_WRITE_TIMEOUT", get("WRITE_TIMEOUT", "30s")), 30*time.Second),
		DialTimeout:              durationValue("SCGI_CONNECT_TIMEOUT", get("SCGI_CONNECT_TIMEOUT", get("DIAL_TIMEOUT", "5s")), 5*time.Second),
		MaxHeaderBytes:           intValue("MAX_HEADER_BYTES", get("MAX_HEADER_BYTES", "65536"), 64*1024),
		MaxContentBytes:          intValue("MAX_BODY_BYTES", get("MAX_BODY_BYTES", get("MAX_CONTENT_BYTES", "10485760")), 10*1024*1024),
		SystemProxyEnabled:       boolValue("SYSTEM_PROXY_ENABLED", get("SYSTEM_PROXY_ENABLED", "false"), false),
		SystemProxyDiskPaths:     get("SYSTEM_PROXY_DISK_PATHS", "/"),
		DebugRPCEnabled:          boolValue("DEBUG_RPC", get("DEBUG_RPC", "false"), false),
		RPCLogPath:               strings.TrimSpace(get("RPC_LOG_PATH", "")),
		RPCLogIncludeParams:      boolValue("RPC_LOG_INCLUDE_PARAMS", get("RPC_LOG_INCLUDE_PARAMS", "false"), false),
		RPCLogRedactMethods:      csvList(get("RPC_LOG_REDACT_METHODS", "system.*,execute.*,load.*,d.custom*")),
		HealthcheckEnabled:       boolValue("HEALTHCHECK_ENABLED", get("HEALTHCHECK_ENABLED", "false"), false),
		HealthcheckTokenRequired: boolValue("HEALTHCHECK_TOKEN_REQUIRED", get("HEALTHCHECK_TOKEN_REQUIRED", "false"), false),
		MetricsEnabled:           boolValue("METRICS_ENABLED", get("METRICS_ENABLED", "false"), false),
		MetricsTokenRequired:     boolValue("METRICS_TOKEN_REQUIRED", get("METRICS_TOKEN_REQUIRED", "false"), false),
		StartupDiagnostics:       boolValue("STARTUP_DIAGNOSTICS", get("STARTUP_DIAGNOSTICS", "true"), true),
		ControlListenAddr:        get("CONTROL_LISTEN_ADDR", "127.0.0.1:5051"),
		MaxConcurrentRequests:    intValue("MAX_CONCURRENT_REQUESTS", get("MAX_CONCURRENT_REQUESTS", "64"), 64),
		MaxConcurrentPerBackend:  intValue("MAX_CONCURRENT_PER_BACKEND", get("MAX_CONCURRENT_PER_BACKEND", "16"), 16),
		ReadOnlyBackends:         listSet(get("READ_ONLY_BACKENDS", "")),
		RPCAllowMethods:          csvList(get("RPC_ALLOW_METHODS", "")),
		RPCDenyMethods:           csvList(get("RPC_DENY_METHODS", "")),
		AccessLogEnabled:         boolValue("ACCESS_LOG_ENABLED", get("ACCESS_LOG_ENABLED", "false"), false),
		AccessLogPath:            strings.TrimSpace(get("ACCESS_LOG_PATH", "")),
		AccessLogIncludeHealth:   boolValue("ACCESS_LOG_INCLUDE_HEALTH", get("ACCESS_LOG_INCLUDE_HEALTH", "true"), true),
		AccessLogIncludeMetrics:  boolValue("ACCESS_LOG_INCLUDE_METRICS", get("ACCESS_LOG_INCLUDE_METRICS", "false"), false),
		ControlAPIEnabled:        boolValue("CONTROL_API_ENABLED", get("CONTROL_API_ENABLED", "true"), true),
		ControlAPITokenRequired:  boolValue("CONTROL_API_TOKEN_REQUIRED", get("CONTROL_API_TOKEN_REQUIRED", "false"), false),
		ControlAPIAllowNet:       get("CONTROL_API_ALLOW_NET", get("ALLOW_NET", "127.0.0.1")),
		ControlAPIExposeBackends: boolValue("CONTROL_API_EXPOSE_BACKEND_ADDRESSES", get("CONTROL_API_EXPOSE_BACKEND_ADDRESSES", "false"), false),
	}
}

func mergeMap(dst, src map[string]string) {
	for k, v := range src {
		dst[k] = v
	}
}

func (c *Config) validate() error {
	if c.Token == "" {
		return errors.New("TOKEN is required")
	}
	if strings.Contains(c.Token, "/") || strings.ContainsAny(c.Token, "\x00\r\n") {
		return errors.New("TOKEN must not contain slash, NUL or newlines")
	}
	backends, err := parseBackends(c.BackendsConfig, Backend{
		Name:    "default",
		Network: c.TargetNetwork,
		Address: c.TargetAddress,
		URI:     c.TargetURI,
	})
	if err != nil {
		return err
	}
	backendTokens, err := parseNameValueList(c.BackendTokensConfig)
	if err != nil {
		return fmt.Errorf("BACKEND_TOKENS: %w", err)
	}
	for name, token := range backendTokens {
		b, ok := backends[name]
		if !ok {
			return fmt.Errorf("BACKEND_TOKENS references unknown backend: %s", name)
		}
		if strings.Contains(token, "/") || strings.ContainsAny(token, "\x00\r\n") {
			return fmt.Errorf("backend token for %s is invalid", name)
		}
		b.Token = token
		backends[name] = b
	}
	for name := range c.ReadOnlyBackends {
		b, ok := backends[name]
		if !ok {
			return fmt.Errorf("READ_ONLY_BACKENDS references unknown backend: %s", name)
		}
		b.ReadOnly = true
		backends[name] = b
	}
	c.Backends = backends
	if c.MaxHeaderBytes < 1024 || c.MaxHeaderBytes > 1024*1024 {
		return errors.New("MAX_HEADER_BYTES must be between 1024 and 1048576")
	}
	if c.MaxContentBytes < 0 || c.MaxContentBytes > 128*1024*1024 {
		return errors.New("MAX_BODY_BYTES/MAX_CONTENT_BYTES must be between 0 and 134217728")
	}
	if c.MaxConcurrentRequests < 0 || c.MaxConcurrentRequests > 100000 {
		return errors.New("MAX_CONCURRENT_REQUESTS must be between 0 and 100000")
	}
	if c.MaxConcurrentPerBackend < 0 || c.MaxConcurrentPerBackend > 100000 {
		return errors.New("MAX_CONCURRENT_PER_BACKEND must be between 0 and 100000")
	}
	if c.ControlListenAddr != "" {
		if _, _, err := net.SplitHostPort(c.ControlListenAddr); err != nil {
			return fmt.Errorf("CONTROL_LISTEN_ADDR must be host:port: %w", err)
		}
	}
	if c.SystemProxyEnabled {
		if _, err := parseAllowedDiskPaths(c.SystemProxyDiskPaths); err != nil {
			return fmt.Errorf("SYSTEM_PROXY_DISK_PATHS: %w", err)
		}
	}
	if c.RPCLogPath != "" {
		if !filepath.IsAbs(c.RPCLogPath) {
			return errors.New("RPC_LOG_PATH must be an absolute path")
		}
	}
	if c.AccessLogPath != "" {
		if !filepath.IsAbs(c.AccessLogPath) {
			return errors.New("ACCESS_LOG_PATH must be an absolute path")
		}
	}
	if c.ControlAPIEnabled {
		if _, err := parseAllowRules(c.ControlAPIAllowNet); err != nil {
			return fmt.Errorf("CONTROL_API_ALLOW_NET error: %w", err)
		}
	}
	return nil
}

func (c Config) checkRuntimeAccess() error {
	if c.DebugRPCEnabled && c.RPCLogPath != "" {
		if err := checkLogPathAccess("RPC_LOG_PATH", c.RPCLogPath); err != nil {
			return err
		}
	}
	if c.AccessLogEnabled && c.AccessLogPath != "" {
		if err := checkLogPathAccess("ACCESS_LOG_PATH", c.AccessLogPath); err != nil {
			return err
		}
	}
	return nil
}

func checkLogPathAccess(label, path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("%s directory %s: %w", label, dir, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("%s %s: %w", label, path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("%s %s close: %w", label, path, err)
	}
	return nil
}

func (c *Config) setupRPCLogger() error {
	if !c.DebugRPCEnabled {
		return nil
	}
	if c.RPCLogPath == "" {
		c.rpcLogger = log.New(os.Stderr, "rpc-debug ", log.LstdFlags|log.LUTC)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.RPCLogPath), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(c.RPCLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	c.rpcLogFile = f
	c.rpcLogger = log.New(f, "", log.LstdFlags|log.LUTC)
	return nil
}

func (c *Config) setupAccessLogger() error {
	if !c.AccessLogEnabled {
		return nil
	}
	if c.AccessLogPath == "" {
		c.accessLogger = log.New(os.Stderr, "access ", log.LstdFlags|log.LUTC)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.AccessLogPath), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(c.AccessLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	c.accessLogFile = f
	c.accessLogger = log.New(f, "", log.LstdFlags|log.LUTC)
	return nil
}

func handleConn(client net.Conn, cfg Config, allow AllowRules, backendSems map[string]chan struct{}) {
	defer client.Close()

	accessStarted := time.Now()
	accessStatus := 0
	accessBackend := ""
	accessMethod := ""
	accessRoute := ""
	accessHandled := ""
	accessReqBytes := 0
	defer func() {
		if accessStatus == 0 {
			accessStatus = 500
		}
		logAccess(cfg, "rpc", client.RemoteAddr().String(), accessBackend, "SCGI", accessRoute, accessMethod, accessStatus, time.Since(accessStarted), 0, accessReqBytes, accessHandled)
	}()

	if cfg.Backends == nil {
		backends, err := parseBackends(cfg.BackendsConfig, Backend{Name: "default", Network: cfg.TargetNetwork, Address: cfg.TargetAddress, URI: cfg.TargetURI})
		if err != nil {
			accessStatus = 500
			writeSimpleResponse(client, "500 Internal Server Error", "invalid backend config\n")
			log.Printf("backend config error: %v", err)
			return
		}
		cfg.Backends = backends
	}

	remoteIP, _, err := net.SplitHostPort(client.RemoteAddr().String())
	if err != nil || !allow.Allows(net.ParseIP(remoteIP)) {
		accessStatus = 403
		writeSimpleResponse(client, "403 Forbidden", "source ip not allowed\n")
		log.Printf("blocked remote=%s", client.RemoteAddr())
		return
	}

	_ = client.SetReadDeadline(time.Now().Add(cfg.ReadTimeout))
	br := bufio.NewReader(client)

	headersRaw, err := readNetstring(br, cfg.MaxHeaderBytes)
	if err != nil {
		accessStatus = 400
		writeSimpleResponse(client, "400 Bad Request", "invalid scgi netstring\n")
		log.Printf("netstring error remote=%s err=%v", client.RemoteAddr(), err)
		return
	}

	headers, err := parseSCGIHeaders(headersRaw)
	if err != nil {
		accessStatus = 400
		writeSimpleResponse(client, "400 Bad Request", "invalid scgi headers\n")
		log.Printf("header error remote=%s err=%v", client.RemoteAddr(), err)
		return
	}

	cl, err := parseContentLength(headers["CONTENT_LENGTH"], cfg.MaxContentBytes)
	if err != nil {
		accessStatus = 400
		writeSimpleResponse(client, "400 Bad Request", "invalid content length\n")
		return
	}

	body := make([]byte, cl)
	accessReqBytes = cl
	if _, err := io.ReadFull(br, body); err != nil {
		accessStatus = 400
		writeSimpleResponse(client, "400 Bad Request", "could not read body\n")
		return
	}

	accessRoute = redactTokenInProxyURI(headers["REQUEST_URI"])
	token, backendName, err := extractRoute(headers["REQUEST_URI"])
	if err != nil {
		accessStatus = 403
		writeSimpleResponse(client, "403 Forbidden", "invalid route\n")
		log.Printf("invalid route remote=%s", client.RemoteAddr())
		return
	}

	accessBackend = backendName
	backend, ok := cfg.Backends[backendName]
	if !ok {
		accessStatus = 404
		writeSimpleResponse(client, "404 Not Found", "unknown backend\n")
		log.Printf("unknown backend remote=%s backend=%s", client.RemoteAddr(), backendName)
		return
	}
	if !tokenAllowed(token, cfg.Token, backend.Token) {
		accessStatus = 403
		writeSimpleResponse(client, "403 Forbidden", "invalid token\n")
		log.Printf("invalid token remote=%s backend=%s", client.RemoteAddr(), backendName)
		return
	}
	if sem := backendSems[backendName]; sem != nil {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			accessStatus = 503
			writeSimpleResponse(client, "503 Service Unavailable", "too many concurrent requests for backend\n")
			return
		}
	}

	rpcMethod, rpcParams, rpcParseErr := parseXMLRPCMethod(body)
	if rpcParseErr != nil {
		rpcMethod = "<invalid-xmlrpc>"
	}
	accessMethod = rpcMethod

	if err := checkRPCPolicy(cfg, backend, rpcMethod); err != nil {
		metricError(cfg, backendName)
		accessHandled = "upstream"
		logRPCRequest(cfg, client.RemoteAddr().String(), backendName, headers["REQUEST_URI"], rpcMethod, rpcParams, len(body), false)
		accessStatus = 200
		accessHandled = "fault"
		writeXMLRPCFault(client, -32601, err.Error())
		return
	}

	if cfg.SystemProxyEnabled {
		handled, err := handleLocalSystemMethod(client, cfg, body)
		if err != nil {
			logRPCRequest(cfg, client.RemoteAddr().String(), backendName, headers["REQUEST_URI"], rpcMethod, rpcParams, len(body), true)
			accessStatus = 200
			accessHandled = "fault"
			writeXMLRPCFault(client, -32500, err.Error())
			log.Printf("system proxy error remote=%s err=%v", client.RemoteAddr(), err)
			return
		}
		if handled {
			accessStatus = 200
			accessHandled = "local"
			metricLocal(cfg)
			logRPCRequest(cfg, client.RemoteAddr().String(), backendName, headers["REQUEST_URI"], rpcMethod, rpcParams, len(body), true)
			return
		}
	}

	logRPCRequest(cfg, client.RemoteAddr().String(), backendName, headers["REQUEST_URI"], rpcMethod, rpcParams, len(body), false)

	rewritten := cloneMap(headers)
	rewritten["REQUEST_URI"] = backend.URI
	rewritten["DOCUMENT_URI"] = backend.URI
	rewritten["SCRIPT_NAME"] = backend.URI
	rewritten["PATH_INFO"] = ""
	rewritten["QUERY_STRING"] = ""

	outReq, err := buildSCGIRequest(rewritten, body)
	if err != nil {
		accessStatus = 500
		writeSimpleResponse(client, "500 Internal Server Error", "could not build upstream request\n")
		log.Printf("build request error: %v", err)
		return
	}

	upstream, err := net.DialTimeout(backend.Network, backend.Address, cfg.DialTimeout)
	if err != nil {
		metricError(cfg, backendName)
		accessStatus = 502
		writeSimpleResponse(client, "502 Bad Gateway", "upstream connect failed\n")
		log.Printf("upstream dial error backend=%s target=%s:%s err=%v", backend.Name, backend.Network, backend.Address, err)
		return
	}
	defer upstream.Close()

	_ = upstream.SetDeadline(time.Now().Add(cfg.WriteTimeout))
	if _, err := upstream.Write(outReq); err != nil {
		metricError(cfg, backendName)
		accessStatus = 502
		writeSimpleResponse(client, "502 Bad Gateway", "upstream write failed\n")
		log.Printf("upstream write error: %v", err)
		return
	}

	_ = client.SetWriteDeadline(time.Now().Add(cfg.WriteTimeout))
	metricRequest(cfg, backendName)
	if _, err := io.Copy(client, upstream); err != nil {
		accessStatus = 502
		metricError(cfg, backendName)
		log.Printf("copy error remote=%s err=%v", client.RemoteAddr(), err)
		return
	}
	accessStatus = 200
}

func logRPCRequest(cfg Config, remote, backend, uri, method string, params []string, bodyBytes int, local bool) {
	if !cfg.DebugRPCEnabled || cfg.rpcLogger == nil {
		return
	}
	fields := []string{
		"remote=" + safeLogValue(remote),
		"backend=" + safeLogValue(backend),
		"route=" + safeLogValue(redactTokenInProxyURI(uri)),
		"method=" + safeLogValue(method),
		"body_bytes=" + strconv.Itoa(bodyBytes),
	}
	if local {
		fields = append(fields, "handled=local")
	} else {
		fields = append(fields, "handled=upstream")
	}
	if cfg.RPCLogIncludeParams {
		paramValue := strings.Join(params, ",")
		if matchesAny(method, cfg.RPCLogRedactMethods) {
			paramValue = "<redacted>"
		}
		fields = append(fields, "params="+safeLogValue(paramValue))
	}
	cfg.rpcLogger.Println(strings.Join(fields, " "))
}

func logAccess(cfg Config, kind, remote, backend, method, path, rpcMethod string, status int, duration time.Duration, responseBytes, requestBytes int, handledOpt ...string) {
	if !cfg.AccessLogEnabled || cfg.accessLogger == nil {
		return
	}
	handled := ""
	if len(handledOpt) > 0 {
		handled = handledOpt[0]
	}
	fields := []string{
		"type=" + safeLogValue(kind),
		"remote=" + safeLogValue(remote),
		"method=" + safeLogValue(method),
		"path=" + safeLogValue(redactTokenInProxyURI(path)),
		"status=" + strconv.Itoa(status),
		"duration_ms=" + strconv.FormatInt(duration.Milliseconds(), 10),
	}
	if backend != "" {
		fields = append(fields, "backend="+safeLogValue(backend))
	}
	if rpcMethod != "" {
		fields = append(fields, "rpc_method="+safeLogValue(rpcMethod))
	}
	if handled != "" {
		fields = append(fields, "handled="+safeLogValue(handled))
	}
	if requestBytes > 0 {
		fields = append(fields, "request_bytes="+strconv.Itoa(requestBytes))
	}
	if responseBytes > 0 {
		fields = append(fields, "response_bytes="+strconv.Itoa(responseBytes))
	}
	cfg.accessLogger.Println(strings.Join(fields, " "))
}

func tokenAllowed(got, global, backendToken string) bool {
	if backendToken != "" && constantTimeEqual(got, backendToken) {
		return true
	}
	return global != "" && constantTimeEqual(got, global)
}

func checkRPCPolicy(cfg Config, b Backend, method string) error {
	if method == "<invalid-xmlrpc>" || strings.TrimSpace(method) == "" {
		return nil
	}
	if matchesAny(method, cfg.RPCDenyMethods) {
		return fmt.Errorf("RPC method denied: %s", method)
	}
	if len(cfg.RPCAllowMethods) > 0 && !matchesAny(method, cfg.RPCAllowMethods) {
		return fmt.Errorf("RPC method not allowed: %s", method)
	}
	if b.ReadOnly && !isReadOnlyRPCMethod(method) {
		return fmt.Errorf("backend %s is read-only; method denied: %s", b.Name, method)
	}
	return nil
}

func isReadOnlyRPCMethod(method string) bool {
	readPrefixes := []string{"d.", "t.", "f.", "p.", "throttle.", "view.", "cat.", "print", "download_list", "system.listMethods", "system.methodExist", "system.client_version", "system.library_version", "proxy.system."}
	writeDenied := []string{"d.erase", "d.delete", "d.close", "d.open", "d.start", "d.stop", "d.pause", "d.resume", "d.set_", "d.custom.set", "f.set_", "t.set_", "p.set_", "load.", "execute.", "system.method.", "schedule", "event."}
	if matchesAny(method, writeDenied) {
		return false
	}
	for _, p := range readPrefixes {
		if method == p || strings.HasPrefix(method, p) {
			return true
		}
	}
	return false
}

func matchesAny(method string, patterns []string) bool {
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if strings.HasSuffix(p, "*") {
			if strings.HasPrefix(method, strings.TrimSuffix(p, "*")) {
				return true
			}
			continue
		}
		if method == p {
			return true
		}
	}
	return false
}

func redactTokenInProxyURI(uri string) string {
	path, query, hasQuery := strings.Cut(uri, "?")
	const prefix = "/proxy/"
	if !strings.HasPrefix(path, prefix) {
		return path
	}
	rest := strings.TrimPrefix(path, prefix)
	parts := strings.Split(rest, "/")
	if len(parts) > 0 && parts[0] != "" {
		parts[0] = "<redacted>"
	}
	out := prefix + strings.Join(parts, "/")
	if hasQuery {
		out += "?" + query
	}
	return out
}

func safeLogValue(v string) string {
	v = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' || r == 0 {
			return ' '
		}
		return r
	}, v)
	return strconv.Quote(v)
}

func readNetstring(r *bufio.Reader, maxHeaderBytes int) ([]byte, error) {
	var lenBuf bytes.Buffer
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == ':' {
			break
		}
		if b < '0' || b > '9' {
			return nil, fmt.Errorf("invalid netstring length byte: %q", b)
		}
		if lenBuf.Len() > 10 {
			return nil, errors.New("netstring length too long")
		}
		lenBuf.WriteByte(b)
	}

	if lenBuf.Len() == 0 {
		return nil, errors.New("empty netstring length")
	}

	n, err := strconv.Atoi(lenBuf.String())
	if err != nil {
		return nil, err
	}
	if n < 0 || n > maxHeaderBytes {
		return nil, errors.New("netstring payload too large")
	}

	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}

	trailer, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if trailer != ',' {
		return nil, errors.New("missing netstring trailer comma")
	}

	return payload, nil
}

func parseSCGIHeaders(payload []byte) (map[string]string, error) {
	if len(payload) == 0 {
		return nil, errors.New("empty header payload")
	}
	parts := bytes.Split(payload, []byte{0})
	if len(parts) < 3 {
		return nil, errors.New("not enough header parts")
	}
	if len(parts[len(parts)-1]) != 0 {
		return nil, errors.New("headers must end with NUL")
	}

	headers := make(map[string]string)
	for i := 0; i < len(parts)-1; i += 2 {
		if i+1 >= len(parts)-1 {
			return nil, errors.New("odd number of header items")
		}
		k := string(parts[i])
		v := string(parts[i+1])
		if k == "" {
			return nil, errors.New("empty header name")
		}
		if strings.ContainsAny(k, "\r\n") {
			return nil, fmt.Errorf("invalid header name %q", k)
		}
		if _, exists := headers[k]; exists {
			return nil, fmt.Errorf("duplicate header %q", k)
		}
		headers[k] = v
	}

	if headers["CONTENT_LENGTH"] == "" {
		return nil, errors.New("missing CONTENT_LENGTH")
	}
	if headers["SCGI"] != "1" {
		return nil, errors.New("missing or invalid SCGI")
	}

	return headers, nil
}

func parseContentLength(s string, max int) (int, error) {
	cl, err := strconv.Atoi(s)
	if err != nil || cl < 0 || cl > max {
		return 0, errors.New("invalid CONTENT_LENGTH")
	}
	return cl, nil
}

func buildSCGIRequest(headers map[string]string, body []byte) ([]byte, error) {
	h := cloneMap(headers)
	h["CONTENT_LENGTH"] = strconv.Itoa(len(body))
	h["SCGI"] = "1"

	keys := make([]string, 0, len(h))
	for k := range h {
		if k == "CONTENT_LENGTH" || k == "SCGI" {
			continue
		}
		keys = append(keys, k)
	}
	sortStrings(keys)

	var hb bytes.Buffer
	writePair(&hb, "CONTENT_LENGTH", h["CONTENT_LENGTH"])
	writePair(&hb, "SCGI", "1")
	for _, k := range keys {
		v := h[k]
		if strings.IndexByte(k, 0) >= 0 || strings.IndexByte(v, 0) >= 0 {
			return nil, fmt.Errorf("header contains NUL: %q", k)
		}
		writePair(&hb, k, v)
	}

	var out bytes.Buffer
	out.WriteString(strconv.Itoa(hb.Len()))
	out.WriteByte(':')
	out.Write(hb.Bytes())
	out.WriteByte(',')
	out.Write(body)
	return out.Bytes(), nil
}

func writePair(b *bytes.Buffer, k, v string) {
	b.WriteString(k)
	b.WriteByte(0)
	b.WriteString(v)
	b.WriteByte(0)
}

func extractToken(uri string) (string, error) {
	token, _, err := extractRoute(uri)
	return token, err
}

func extractRoute(uri string) (string, string, error) {
	clean := strings.SplitN(uri, "?", 2)[0]
	clean = strings.TrimSpace(clean)
	const prefix = "/proxy/"
	if !strings.HasPrefix(clean, prefix) {
		return "", "", errors.New("uri must start with /proxy/")
	}
	rest := strings.TrimPrefix(clean, prefix)
	parts := strings.Split(rest, "/")
	if len(parts) < 1 || parts[0] == "" || strings.ContainsAny(parts[0], "\x00\r\n") {
		return "", "", errors.New("invalid token path")
	}
	if len(parts) > 2 || (len(parts) == 2 && parts[1] == "") {
		return "", "", errors.New("invalid backend path")
	}
	backend := "default"
	if len(parts) == 2 {
		backend = parts[1]
		if err := validateBackendName(backend); err != nil {
			return "", "", err
		}
	}
	return parts[0], backend, nil
}

func parseBackends(spec string, fallback Backend) (map[string]Backend, error) {
	if fallback.Network == "" {
		fallback.Network = "tcp"
	}
	if fallback.URI == "" {
		fallback.URI = "/RPC2"
	}
	if err := validateBackend(fallback); err != nil {
		return nil, fmt.Errorf("default backend: %w", err)
	}
	out := map[string]Backend{"default": fallback}
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return out, nil
	}
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		b, err := parseBackendSpec(item, fallback.URI)
		if err != nil {
			return nil, err
		}
		if _, exists := out[b.Name]; exists && b.Name != "default" {
			return nil, fmt.Errorf("duplicate backend: %s", b.Name)
		}
		out[b.Name] = b
	}
	return out, nil
}

func parseBackendSpec(item, defaultURI string) (Backend, error) {
	name, rest, ok := strings.Cut(item, "=")
	if !ok {
		return Backend{}, fmt.Errorf("backend must use name=target syntax: %s", item)
	}
	name = strings.TrimSpace(name)
	if err := validateBackendName(name); err != nil {
		return Backend{}, err
	}
	parts := strings.Split(strings.TrimSpace(rest), "|")
	target := strings.TrimSpace(parts[0])
	uri := defaultURI
	if len(parts) > 2 {
		return Backend{}, fmt.Errorf("invalid backend %s: too many | separators", name)
	}
	if len(parts) == 2 && strings.TrimSpace(parts[1]) != "" {
		uri = strings.TrimSpace(parts[1])
	}
	b := Backend{Name: name, URI: uri}
	switch {
	case strings.HasPrefix(target, "tcp://"):
		b.Network = "tcp"
		b.Address = strings.TrimPrefix(target, "tcp://")
	case strings.HasPrefix(target, "unix://"):
		b.Network = "unix"
		b.Address = strings.TrimPrefix(target, "unix://")
	default:
		return Backend{}, fmt.Errorf("backend %s target must start with tcp:// or unix://", name)
	}
	if err := validateBackend(b); err != nil {
		return Backend{}, fmt.Errorf("backend %s: %w", name, err)
	}
	return b, nil
}

func validateBackend(b Backend) error {
	if err := validateBackendName(b.Name); err != nil {
		return err
	}
	if b.Network != "tcp" && b.Network != "unix" {
		return errors.New("network must be tcp or unix")
	}
	if b.Address == "" {
		return errors.New("address is required")
	}
	if !strings.HasPrefix(b.URI, "/") || strings.ContainsAny(b.URI, "\x00\r\n") {
		return errors.New("URI must start with / and not contain control characters")
	}
	if b.Network == "tcp" {
		host, port, err := net.SplitHostPort(b.Address)
		if err != nil {
			return fmt.Errorf("tcp address must be host:port: %w", err)
		}
		if port == "" {
			return errors.New("tcp address port is required")
		}
		if host == "" || host == "*" || strings.ContainsAny(host, "\x00\r\n \t") {
			return errors.New("tcp backend host is invalid")
		}
		if ip := net.ParseIP(host); ip != nil && (ip.IsUnspecified() || ip.IsMulticast()) {
			return errors.New("tcp backend host must not be wildcard or multicast")
		}
	}
	if b.Network == "unix" && !filepath.IsAbs(b.Address) {
		return errors.New("unix backend path must be absolute")
	}
	return nil
}

func validateBackendName(name string) error {
	if name == "" || len(name) > 64 {
		return errors.New("backend name must be 1-64 characters")
	}
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return fmt.Errorf("invalid backend name: %s", name)
	}
	return nil
}

func logStartupDiagnostics(cfg Config) {
	log.Printf("startup config source config_file=%q env_file=%q", emptyDash(cfg.ConfigFile), emptyDash(cfg.EnvFile))
	log.Printf("startup listener proxy=%s control=%s health_enabled=%t health_token_required=%t metrics_enabled=%t metrics_token_required=%t",
		cfg.ListenAddr, emptyDash(cfg.ControlListenAddr), cfg.HealthcheckEnabled, cfg.HealthcheckTokenRequired, cfg.MetricsEnabled, cfg.MetricsTokenRequired)
	log.Printf("startup security allow_net=%q token_configured=%t rpc_acl_allow=%s rpc_acl_deny=%s",
		cfg.AllowNet, cfg.Token != "", patternSummary(cfg.RPCAllowMethods), patternSummary(cfg.RPCDenyMethods))
	log.Printf("startup limits max_header_bytes=%d max_content_bytes=%d max_concurrent_requests=%d max_concurrent_per_backend=%d",
		cfg.MaxHeaderBytes, cfg.MaxContentBytes, cfg.MaxConcurrentRequests, cfg.MaxConcurrentPerBackend)
	log.Printf("startup timeouts scgi_connect=%s scgi_read=%s scgi_write=%s",
		cfg.DialTimeout, cfg.ReadTimeout, cfg.WriteTimeout)
	log.Printf("startup system_proxy enabled=%t disk_paths=%q", cfg.SystemProxyEnabled, cfg.SystemProxyDiskPaths)
	log.Printf("startup debug_rpc enabled=%t path=%q include_params=%t redact_methods=%s",
		cfg.DebugRPCEnabled, emptyDash(cfg.RPCLogPath), cfg.RPCLogIncludeParams, patternSummary(cfg.RPCLogRedactMethods))
	log.Printf("startup access_log enabled=%t path=%q include_health=%t include_metrics=%t",
		cfg.AccessLogEnabled, emptyDash(cfg.AccessLogPath), cfg.AccessLogIncludeHealth, cfg.AccessLogIncludeMetrics)
	log.Printf("startup control_api enabled=%t allow_net=%q token_required=%t expose_backend_addresses=%t",
		cfg.ControlAPIEnabled, cfg.ControlAPIAllowNet, cfg.ControlAPITokenRequired, cfg.ControlAPIExposeBackends)

	names := strings.Split(backendNames(cfg.Backends), ",")
	for _, name := range names {
		if name == "" {
			continue
		}
		b := cfg.Backends[name]
		started := time.Now()
		err := probeBackend(b, cfg.DialTimeout)
		elapsed := time.Since(started)
		if err != nil {
			log.Printf("startup backend name=%s network=%s address=%s uri=%s read_only=%t token=%s probe=tcp_connect status=error connect_time=%s error=%q",
				b.Name, b.Network, b.Address, b.URI, b.ReadOnly, backendTokenMode(cfg, b), elapsed.Round(time.Millisecond), err.Error())
			continue
		}
		log.Printf("startup backend name=%s network=%s address=%s uri=%s read_only=%t token=%s probe=tcp_connect status=ok connect_time=%s",
			b.Name, b.Network, b.Address, b.URI, b.ReadOnly, backendTokenMode(cfg, b), elapsed.Round(time.Millisecond))
	}
}

func backendTokenMode(cfg Config, b Backend) string {
	if b.Token != "" {
		return "backend"
	}
	if cfg.Token != "" {
		return "global"
	}
	return "none"
}

func patternSummary(patterns []string) string {
	clean := make([]string, 0, len(patterns))
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p != "" && p != "[]" {
			clean = append(clean, p)
		}
	}
	if len(clean) == 0 {
		return "none"
	}
	return strings.Join(clean, ",")
}

func emptyDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func backendNames(backends map[string]Backend) string {
	names := make([]string, 0, len(backends))
	for name := range backends {
		names = append(names, name)
	}
	sortStrings(names)
	return strings.Join(names, ",")
}

type AllowRules []AllowRule

func parseAllowRules(s string) (AllowRules, error) {
	parts := strings.Split(s, ",")
	rules := make(AllowRules, 0, len(parts))
	for _, part := range parts {
		rule, err := parseAllowRule(part)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	if len(rules) == 0 {
		return nil, errors.New("empty allow rules")
	}
	return rules, nil
}

func parseAllowRule(s string) (AllowRule, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return AllowRule{}, errors.New("empty allow rule")
	}
	if s == "*" || s == "0.0.0.0/0" || s == "::/0" {
		return AllowRule{any: true}, nil
	}
	if strings.Contains(s, "/") {
		_, n, err := net.ParseCIDR(s)
		if err != nil {
			return AllowRule{}, err
		}
		return AllowRule{net: n}, nil
	}
	ip := net.ParseIP(s)
	if ip == nil {
		return AllowRule{}, fmt.Errorf("invalid IP: %s", s)
	}
	return AllowRule{ip: ip}, nil
}

func (rs AllowRules) Allows(ip net.IP) bool {
	for _, r := range rs {
		if r.Allows(ip) {
			return true
		}
	}
	return false
}

func (r AllowRule) Allows(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if r.any {
		return true
	}
	if r.ip != nil {
		return r.ip.Equal(ip)
	}
	if r.net != nil {
		return r.net.Contains(ip)
	}
	return false
}

func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func cloneMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func writeSimpleResponse(w net.Conn, status, body string) {
	resp := fmt.Sprintf("Status: %s\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body)
	_, _ = io.WriteString(w, resp)
}

func readKeyValueFile(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for i, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", i+1)
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		v = strings.Trim(v, `"'`)
		if k == "" {
			return nil, fmt.Errorf("line %d: empty key", i+1)
		}
		out[k] = v
	}
	return out, nil
}

func readConfigFile(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	section := ""
	backendName := ""
	listKey := ""

	for i, raw := range strings.Split(string(b), "\n") {
		line := stripYAMLComment(raw)
		if strings.TrimSpace(line) == "" {
			continue
		}
		indent := leadingSpaces(line)
		trimmed := strings.TrimSpace(line)

		if strings.Contains(trimmed, "=") && indent == 0 {
			kv, err := readKeyValueLine(trimmed, i+1)
			if err != nil {
				return nil, err
			}
			for k, v := range kv {
				out[k] = v
			}
			section, backendName, listKey = "", "", ""
			continue
		}

		if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
			if listKey == "" {
				return nil, fmt.Errorf("line %d: list item without list key", i+1)
			}
			item := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
			item = cleanYAMLScalar(item)
			if item != "" {
				out[listKey] = addCSV(out[listKey], item)
			}
			continue
		}

		k, v, ok := strings.Cut(trimmed, ":")
		if !ok {
			return nil, fmt.Errorf("line %d: expected key: value", i+1)
		}
		key := strings.TrimSpace(k)
		val := cleanYAMLScalar(v)
		if key == "" {
			return nil, fmt.Errorf("line %d: empty key", i+1)
		}

		if indent == 0 {
			backendName = ""
			listKey = ""
			if val == "" {
				if env := yamlTopListKey(key); env != "" {
					section = ""
					listKey = env
					continue
				}
				section = key
				continue
			}
			section = ""
			out[yamlTopKey(key)] = val
			continue
		}

		if section == "backends" {
			listKey = ""
			if indent == 2 && val == "" {
				backendName = key
				continue
			}
			if backendName == "" {
				return nil, fmt.Errorf("line %d: backend property without backend name", i+1)
			}
			if indent < 4 {
				return nil, fmt.Errorf("line %d: expected backend property indentation", i+1)
			}
			cur := parseBackendConfigOut(out, backendName)
			switch strings.ToLower(key) {
			case "url":
				cur.url = val
			case "uri":
				cur.uri = val
			case "token":
				cur.token = val
			case "read_only", "readonly":
				cur.readOnly = boolValue(key, val, false)
			default:
				return nil, fmt.Errorf("line %d: unknown backend key %q", i+1, key)
			}
			addBackendConfig(out, backendName, cur.url, cur.uri, cur.readOnly, cur.token)
			continue
		}

		if section != "" {
			env := yamlNestedKey(section, key)
			if val == "" {
				if isCSVConfigKey(env) {
					listKey = env
					continue
				}
				return nil, fmt.Errorf("line %d: empty nested value for %q", i+1, key)
			}
			listKey = ""
			out[env] = val
			continue
		}

		return nil, fmt.Errorf("line %d: unexpected indentation", i+1)
	}
	return out, nil
}

func stripYAMLComment(s string) string {
	inSingle := false
	inDouble := false
	for i, r := range s {
		switch r {
		case '\'':
			if !inDouble {
				inSingle = !inSingle
			}
		case '"':
			if !inSingle {
				inDouble = !inDouble
			}
		case '#':
			if !inSingle && !inDouble {
				return strings.TrimRight(s[:i], " \t")
			}
		}
	}
	return strings.TrimRight(s, " \t")
}

func leadingSpaces(s string) int {
	count := 0
	for _, r := range s {
		if r != ' ' {
			break
		}
		count++
	}
	return count
}

func cleanYAMLScalar(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	return strings.Trim(s, `"'`)
}

func yamlTopKey(k string) string {
	switch strings.ToLower(k) {
	case "listen_addr":
		return "LISTEN_ADDR"
	case "control_listen_addr":
		return "CONTROL_LISTEN_ADDR"
	case "token":
		return "TOKEN"
	case "target_network":
		return "TARGET_NETWORK"
	case "target_address":
		return "TARGET_ADDRESS"
	case "target_uri":
		return "TARGET_URI"
	case "allow_net":
		return "ALLOW_NET"
	case "read_timeout":
		return "READ_TIMEOUT"
	case "write_timeout":
		return "WRITE_TIMEOUT"
	case "dial_timeout":
		return "DIAL_TIMEOUT"
	case "max_header_bytes":
		return "MAX_HEADER_BYTES"
	case "max_content_bytes":
		return "MAX_CONTENT_BYTES"
	case "max_body_bytes":
		return "MAX_BODY_BYTES"
	case "max_concurrent_requests":
		return "MAX_CONCURRENT_REQUESTS"
	case "max_concurrent_per_backend":
		return "MAX_CONCURRENT_PER_BACKEND"
	case "startup_diagnostics":
		return "STARTUP_DIAGNOSTICS"
	case "read_only_backends":
		return "READ_ONLY_BACKENDS"
	case "access_log_enabled":
		return "ACCESS_LOG_ENABLED"
	case "access_log_path":
		return "ACCESS_LOG_PATH"
	case "control_api_enabled":
		return "CONTROL_API_ENABLED"
	case "control_api_allow_net":
		return "CONTROL_API_ALLOW_NET"
	case "control_api_token_required":
		return "CONTROL_API_TOKEN_REQUIRED"
	case "rpc_allow_methods":
		return "RPC_ALLOW_METHODS"
	case "rpc_deny_methods":
		return "RPC_DENY_METHODS"
	default:
		return toEnvKey(k)
	}
}

func yamlTopListKey(k string) string {
	env := yamlTopKey(k)
	if isCSVConfigKey(env) {
		return env
	}
	return ""
}

func yamlNestedKey(section, key string) string {
	s := strings.ToLower(section)
	k := strings.ToLower(key)
	switch s {
	case "system_proxy":
		switch k {
		case "enabled":
			return "SYSTEM_PROXY_ENABLED"
		case "disk_paths":
			return "SYSTEM_PROXY_DISK_PATHS"
		}
	case "health":
		switch k {
		case "enabled":
			return "HEALTHCHECK_ENABLED"
		case "token_required":
			return "HEALTHCHECK_TOKEN_REQUIRED"
		}
	case "metrics":
		switch k {
		case "enabled":
			return "METRICS_ENABLED"
		case "token_required":
			return "METRICS_TOKEN_REQUIRED"
		}
	case "debug_rpc":
		switch k {
		case "enabled":
			return "DEBUG_RPC"
		case "path":
			return "RPC_LOG_PATH"
		case "include_params":
			return "RPC_LOG_INCLUDE_PARAMS"
		case "redact_methods":
			return "RPC_LOG_REDACT_METHODS"
		}
	case "rpc_acl":
		switch k {
		case "allow_methods":
			return "RPC_ALLOW_METHODS"
		case "deny_methods":
			return "RPC_DENY_METHODS"
		}
	case "access_log":
		switch k {
		case "enabled":
			return "ACCESS_LOG_ENABLED"
		case "path":
			return "ACCESS_LOG_PATH"
		case "include_health":
			return "ACCESS_LOG_INCLUDE_HEALTH"
		case "include_metrics":
			return "ACCESS_LOG_INCLUDE_METRICS"
		}
	case "api", "control_api":
		switch k {
		case "enabled":
			return "CONTROL_API_ENABLED"
		case "token_required":
			return "CONTROL_API_TOKEN_REQUIRED"
		case "allow_net":
			return "CONTROL_API_ALLOW_NET"
		case "expose_backend_addresses":
			return "CONTROL_API_EXPOSE_BACKEND_ADDRESSES"
		}
	}
	return toEnvKey(section + "_" + key)
}

func isCSVConfigKey(env string) bool {
	switch env {
	case "ALLOW_NET", "CONTROL_API_ALLOW_NET", "SYSTEM_PROXY_DISK_PATHS", "RPC_LOG_REDACT_METHODS", "RPC_ALLOW_METHODS", "RPC_DENY_METHODS", "READ_ONLY_BACKENDS":
		return true
	default:
		return false
	}
}

type backendConfigTmp struct {
	url, uri, token string
	readOnly        bool
}

func parseBackendConfigOut(out map[string]string, name string) backendConfigTmp {
	cur := backendConfigTmp{}
	for _, item := range csvList(out["BACKENDS"]) {
		n, rest, ok := strings.Cut(item, "=")
		if ok && n == name {
			parts := strings.Split(rest, "|")
			cur.url = parts[0]
			if len(parts) > 1 {
				cur.uri = parts[1]
			}
		}
	}
	for k, v := range parseNameValueListNoErr(out["BACKEND_TOKENS"]) {
		if k == name {
			cur.token = v
		}
	}
	cur.readOnly = listSet(out["READ_ONLY_BACKENDS"])[name]
	return cur
}

func addBackendConfig(out map[string]string, name, url, uri string, readOnly bool, token string) {
	if url != "" {
		items := []string{}
		for _, item := range csvList(out["BACKENDS"]) {
			if !strings.HasPrefix(item, name+"=") {
				items = append(items, item)
			}
		}
		val := name + "=" + url
		if uri != "" {
			val += "|" + uri
		}
		items = append(items, val)
		out["BACKENDS"] = strings.Join(items, ",")
	}
	if token != "" {
		out["BACKEND_TOKENS"] = setNameValue(out["BACKEND_TOKENS"], name, token)
	}
	if readOnly {
		out["READ_ONLY_BACKENDS"] = addCSV(out["READ_ONLY_BACKENDS"], name)
	}
}

func readKeyValueLine(line string, n int) (map[string]string, error) {
	k, v, ok := strings.Cut(line, "=")
	if !ok {
		return nil, fmt.Errorf("line %d: expected KEY=VALUE", n)
	}
	return map[string]string{strings.TrimSpace(k): strings.Trim(strings.TrimSpace(v), `"'`)}, nil
}

func toEnvKey(k string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.ReplaceAll(k, "-", "_"), ".", "_"))
}

func durationValue(key, val string, def time.Duration) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return def
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", key, val, err)
	}
	return d
}
func intValue(key, val string, def int) int {
	val = strings.TrimSpace(val)
	if val == "" {
		return def
	}
	i, err := strconv.Atoi(val)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", key, val, err)
	}
	return i
}
func boolValue(key, val string, def bool) bool {
	val = strings.TrimSpace(strings.ToLower(val))
	if val == "" {
		return def
	}
	switch val {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		log.Fatalf("invalid %s=%q: expected true/false", key, val)
	}
	return def
}
func csvList(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" || s == "[]" || strings.EqualFold(s, "null") {
		return nil
	}
	out := []string{}
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
func listSet(s string) map[string]bool {
	out := map[string]bool{}
	for _, p := range csvList(s) {
		out[p] = true
	}
	return out
}
func parseNameValueList(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, item := range csvList(s) {
		k, v, ok := strings.Cut(item, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid item %q", item)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}
func parseNameValueListNoErr(s string) map[string]string { m, _ := parseNameValueList(s); return m }
func setNameValue(s, name, val string) string {
	m := parseNameValueListNoErr(s)
	m[name] = val
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sortStrings(keys)
	parts := []string{}
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ",")
}
func addCSV(s, val string) string {
	set := listSet(s)
	set[val] = true
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sortStrings(keys)
	return strings.Join(keys, ",")
}

type accessLogResponseWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (w *accessLogResponseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *accessLogResponseWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

func startControlServer(ctx context.Context, cfg Config) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { handleHealth(w, r, cfg, false) })
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) { handleHealth(w, r, cfg, true) })
	mux.HandleFunc("/api/backends", func(w http.ResponseWriter, r *http.Request) { handleAPIBackends(w, r, cfg) })
	mux.HandleFunc("/api/backends/", func(w http.ResponseWriter, r *http.Request) { handleAPIBackendDetail(w, r, cfg) })
	mux.HandleFunc("/api/version", func(w http.ResponseWriter, r *http.Request) { handleAPIVersion(w, r, cfg) })
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) { handleAPIStatus(w, r, cfg) })
	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) { handleAPIConfig(w, r, cfg) })
	mux.HandleFunc("/api/system", func(w http.ResponseWriter, r *http.Request) { handleAPISystem(w, r, cfg) })
	mux.HandleFunc("/api/system/disk", func(w http.ResponseWriter, r *http.Request) { handleAPISystemDisk(w, r, cfg) })
	mux.HandleFunc("/api/probe", func(w http.ResponseWriter, r *http.Request) { handleAPIProbe(w, r, cfg) })
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) { handleMetrics(w, r, cfg) })
	handler := http.Handler(mux)
	if cfg.AccessLogEnabled {
		handler = accessLogMiddleware(cfg, handler)
	}
	srv := &http.Server{Addr: cfg.ControlListenAddr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = srv.Shutdown(c)
		cancel()
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("control server error: %v", err)
		}
	}()
	return srv
}

func accessLogMiddleware(cfg Config, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cfg.AccessLogIncludeHealth && (r.URL.Path == "/health" || r.URL.Path == "/ready") {
			next.ServeHTTP(w, r)
			return
		}
		if !cfg.AccessLogIncludeMetrics && r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		lrw := &accessLogResponseWriter{ResponseWriter: w}
		started := time.Now()
		next.ServeHTTP(lrw, r)
		status := lrw.status
		if status == 0 {
			status = http.StatusOK
		}
		logAccess(cfg, "control", r.RemoteAddr, "", r.Method, r.URL.RequestURI(), "", status, time.Since(started), lrw.bytes, 0)
	})
}

func apiAllowed(r *http.Request, cfg Config) bool {
	if !cfg.ControlAPIEnabled {
		return false
	}
	if !controlRemoteAllowed(r, cfg.ControlAPIAllowNet) {
		return false
	}
	if cfg.ControlAPITokenRequired && !httpTokenOK(r, cfg.Token, true) {
		return false
	}
	return true
}

func controlRemoteAllowed(r *http.Request, allowNet string) bool {
	remoteIP, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		remoteIP = r.RemoteAddr
	}
	rules, err := parseAllowRules(allowNet)
	if err != nil {
		return false
	}
	return rules.Allows(net.ParseIP(remoteIP))
}

func requireAPI(w http.ResponseWriter, r *http.Request, cfg Config) bool {
	if apiAllowed(r, cfg) {
		return true
	}
	http.Error(w, "forbidden", http.StatusForbidden)
	return false
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func handleAPIVersion(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	writeJSON(w, map[string]any{"name": "rtorrent-scgi-proxy", "version": version, "go": runtime.Version()})
}

func handleAPIBackends(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	type item struct {
		Name     string `json:"name"`
		URI      string `json:"uri"`
		ReadOnly bool   `json:"read_only"`
		Token    string `json:"token"`
		Network  string `json:"network,omitempty"`
		Address  string `json:"address,omitempty"`
	}
	items := []item{}
	for _, name := range strings.Split(backendNames(cfg.Backends), ",") {
		if name == "" {
			continue
		}
		b := cfg.Backends[name]
		it := item{Name: name, URI: b.URI, ReadOnly: b.ReadOnly, Token: backendTokenMode(cfg, b)}
		if cfg.ControlAPIExposeBackends {
			it.Network = b.Network
			it.Address = b.Address
		}
		items = append(items, it)
	}
	writeJSON(w, map[string]any{"backends": items})
}

func handleAPIBackendDetail(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/backends/")
	if name == "" || strings.Contains(name, "/") {
		http.NotFound(w, r)
		return
	}
	b, ok := cfg.Backends[name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	status := "ok"
	errMsg := ""
	started := time.Now()
	if err := probeBackend(b, cfg.DialTimeout); err != nil {
		status = "error"
		errMsg = err.Error()
	}
	out := map[string]any{"name": b.Name, "uri": b.URI, "read_only": b.ReadOnly, "token": backendTokenMode(cfg, b), "status": status, "probe_ms": time.Since(started).Milliseconds()}
	if errMsg != "" {
		out["error"] = errMsg
	}
	if cfg.ControlAPIExposeBackends {
		out["network"] = b.Network
		out["address"] = b.Address
	}
	writeJSON(w, out)
}

func handleAPIStatus(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	backends := map[string]any{}
	for _, name := range strings.Split(backendNames(cfg.Backends), ",") {
		if name == "" {
			continue
		}
		b := cfg.Backends[name]
		started := time.Now()
		err := probeBackend(b, cfg.DialTimeout)
		st := map[string]any{"status": "ok", "probe_ms": time.Since(started).Milliseconds(), "read_only": b.ReadOnly}
		if err != nil {
			st["status"] = "error"
			st["error"] = err.Error()
		}
		backends[name] = st
	}
	m := cfg.metrics
	var req, errs, local uint64
	if m != nil {
		req = m.RequestsTotal.Load()
		errs = m.ErrorsTotal.Load()
		local = m.LocalTotal.Load()
	}
	writeJSON(w, map[string]any{"status": "ok", "version": version, "proxy": cfg.ListenAddr, "control": cfg.ControlListenAddr, "system_proxy": cfg.SystemProxyEnabled, "debug_rpc": cfg.DebugRPCEnabled, "access_log": cfg.AccessLogEnabled, "requests_total": req, "errors_total": errs, "local_requests_total": local, "backends": backends})
}

func handleAPIConfig(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	writeJSON(w, map[string]any{
		"listen_addr":         cfg.ListenAddr,
		"control_listen_addr": cfg.ControlListenAddr,
		"target_uri":          cfg.TargetURI,
		"allow_net":           csvList(cfg.AllowNet),
		"control_api":         map[string]any{"enabled": cfg.ControlAPIEnabled, "allow_net": csvList(cfg.ControlAPIAllowNet), "token_required": cfg.ControlAPITokenRequired, "expose_backend_addresses": cfg.ControlAPIExposeBackends},
		"timeouts":            map[string]string{"connect": cfg.DialTimeout.String(), "read": cfg.ReadTimeout.String(), "write": cfg.WriteTimeout.String()},
		"limits":              map[string]int{"max_header_bytes": cfg.MaxHeaderBytes, "max_content_bytes": cfg.MaxContentBytes, "max_concurrent_requests": cfg.MaxConcurrentRequests, "max_concurrent_per_backend": cfg.MaxConcurrentPerBackend},
		"system_proxy":        map[string]any{"enabled": cfg.SystemProxyEnabled, "disk_paths": csvList(cfg.SystemProxyDiskPaths)},
		"health":              map[string]bool{"enabled": cfg.HealthcheckEnabled, "token_required": cfg.HealthcheckTokenRequired},
		"metrics":             map[string]bool{"enabled": cfg.MetricsEnabled, "token_required": cfg.MetricsTokenRequired},
		"debug_rpc":           map[string]any{"enabled": cfg.DebugRPCEnabled, "path": cfg.RPCLogPath != "", "include_params": cfg.RPCLogIncludeParams, "redact_methods": cfg.RPCLogRedactMethods},
		"access_log":          map[string]any{"enabled": cfg.AccessLogEnabled, "path": cfg.AccessLogPath != "", "include_health": cfg.AccessLogIncludeHealth, "include_metrics": cfg.AccessLogIncludeMetrics},
		"rpc_acl":             map[string]any{"allow_methods": cfg.RPCAllowMethods, "deny_methods": cfg.RPCDenyMethods},
	})
}

func handleAPISystem(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	info, err := readSystemInfo(cfg, "/")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, info)
}

func handleAPISystemDisk(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		path = "/"
	}
	disk, err := readDiskUsage(cfg, path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, disk)
}

func handleAPIProbe(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !requireAPI(w, r, cfg) {
		return
	}
	out := map[string]any{}
	for _, name := range strings.Split(backendNames(cfg.Backends), ",") {
		if name == "" {
			continue
		}
		b := cfg.Backends[name]
		started := time.Now()
		err := probeBackend(b, cfg.DialTimeout)
		row := map[string]any{"status": "ok", "connect_ms": time.Since(started).Milliseconds()}
		if err != nil {
			row["status"] = "error"
			row["error"] = err.Error()
		}
		out[name] = row
	}
	writeJSON(w, map[string]any{"backends": out})
}

func handleHealth(w http.ResponseWriter, r *http.Request, cfg Config, ready bool) {
	if !cfg.HealthcheckEnabled {
		http.NotFound(w, r)
		return
	}
	if cfg.HealthcheckTokenRequired && !httpTokenOK(r, cfg.Token, true) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, "{\"status\":\"ok\",\"version\":%q,\"backends\":{", version)
	names := strings.Split(backendNames(cfg.Backends), ",")
	for i, n := range names {
		if i > 0 {
			fmt.Fprint(w, ",")
		}
		b := cfg.Backends[n]
		status := "configured"
		if ready {
			if err := probeBackend(b, cfg.DialTimeout); err != nil {
				status = "error"
			} else {
				status = "ok"
			}
		}
		fmt.Fprintf(w, "%q:%q", n, status)
	}
	fmt.Fprint(w, "}}\n")
}

func handleMetrics(w http.ResponseWriter, r *http.Request, cfg Config) {
	if !cfg.MetricsEnabled {
		http.NotFound(w, r)
		return
	}
	if cfg.MetricsTokenRequired && !httpTokenOK(r, cfg.Token, true) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	m := cfg.metrics
	if m == nil {
		m = &Metrics{}
	}
	fmt.Fprintf(w, "rpc_requests_total %d\n", m.RequestsTotal.Load())
	fmt.Fprintf(w, "rpc_errors_total %d\n", m.ErrorsTotal.Load())
	fmt.Fprintf(w, "rpc_local_requests_total %d\n", m.LocalTotal.Load())
	for _, name := range strings.Split(backendNames(cfg.Backends), ",") {
		fmt.Fprintf(w, "rpc_backend_up{backend=%q} %d\n", name, backendUp(cfg.Backends[name], cfg.DialTimeout))
		fmt.Fprintf(w, "rpc_backend_requests_total{backend=%q} %d\n", name, loadMetric(&m.BackendRequests, name))
		fmt.Fprintf(w, "rpc_backend_errors_total{backend=%q} %d\n", name, loadMetric(&m.BackendErrors, name))
	}
}

func httpTokenOK(r *http.Request, token string, allowQuery bool) bool {
	if token == "" {
		return false
	}
	auth := r.Header.Get("Authorization")
	if strings.HasPrefix(auth, "Bearer ") && constantTimeEqual(strings.TrimSpace(strings.TrimPrefix(auth, "Bearer ")), token) {
		return true
	}
	if allowQuery && constantTimeEqual(r.URL.Query().Get("token"), token) {
		return true
	}
	return false
}
func probeBackend(b Backend, timeout time.Duration) error {
	c, err := net.DialTimeout(b.Network, b.Address, timeout)
	if err != nil {
		return err
	}
	_ = c.Close()
	return nil
}
func backendUp(b Backend, timeout time.Duration) int {
	if probeBackend(b, timeout) == nil {
		return 1
	}
	return 0
}
func metricRequest(cfg Config, backend string) {
	if cfg.metrics == nil {
		return
	}
	cfg.metrics.RequestsTotal.Add(1)
	addMetric(&cfg.metrics.BackendRequests, backend)
}
func metricError(cfg Config, backend string) {
	if cfg.metrics == nil {
		return
	}
	cfg.metrics.ErrorsTotal.Add(1)
	addMetric(&cfg.metrics.BackendErrors, backend)
}
func metricLocal(cfg Config) {
	if cfg.metrics == nil {
		return
	}
	cfg.metrics.RequestsTotal.Add(1)
	cfg.metrics.LocalTotal.Add(1)
}
func addMetric(m *sync.Map, key string) {
	v, _ := m.LoadOrStore(key, &atomic.Uint64{})
	v.(*atomic.Uint64).Add(1)
}
func loadMetric(m *sync.Map, key string) uint64 {
	if v, ok := m.Load(key); ok {
		return v.(*atomic.Uint64).Load()
	}
	return 0
}

func getenv(key, def string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return def
	}
	return val
}

func durationEnv(key string, def time.Duration) time.Duration {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return def
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", key, val, err)
	}
	return d
}

func intEnv(key string, def int) int {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return def
	}
	i, err := strconv.Atoi(val)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", key, val, err)
	}
	return i
}

func boolEnv(key string, def bool) bool {
	val := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	if val == "" {
		return def
	}
	switch val {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		log.Fatalf("invalid %s=%q: expected true/false", key, val)
	}
	return def
}

type xmlRPCMethodCall struct {
	MethodName string        `xml:"methodName"`
	Params     []xmlRPCParam `xml:"params>param"`
}

type xmlRPCParam struct {
	Value xmlRPCValue `xml:"value"`
}

type xmlRPCValue struct {
	String string `xml:"string"`
	Plain  string `xml:",chardata"`
}

func handleLocalSystemMethod(w net.Conn, cfg Config, body []byte) (bool, error) {
	method, params, err := parseXMLRPCMethod(body)
	if err != nil {
		return false, nil
	}

	switch method {
	case "proxy.system.info":
		info, err := readSystemInfo(cfg, "/")
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, info)
		return true, nil
	case "proxy.system.load":
		load, err := readLoadavg()
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, load)
		return true, nil
	case "proxy.system.cpu":
		cpu, err := readCPUPercent()
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, cpu)
		return true, nil
	case "proxy.system.mem":
		mem, err := readMeminfo()
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, mem)
		return true, nil
	case "proxy.system.disk":
		path := "/"
		if len(params) > 0 && strings.TrimSpace(params[0]) != "" {
			path = strings.TrimSpace(params[0])
		}
		disk, err := readDiskUsage(cfg, path)
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, disk)
		return true, nil
	case "proxy.system.uptime":
		uptime, err := readUptime()
		if err != nil {
			return true, err
		}
		writeXMLRPCStruct(w, uptime)
		return true, nil
	default:
		return false, nil
	}
}

func parseXMLRPCMethod(body []byte) (string, []string, error) {
	var call xmlRPCMethodCall
	if err := xml.Unmarshal(body, &call); err != nil {
		return "", nil, err
	}
	method := strings.TrimSpace(call.MethodName)
	if method == "" {
		return "", nil, errors.New("missing XML-RPC methodName")
	}
	params := make([]string, 0, len(call.Params))
	for _, p := range call.Params {
		v := strings.TrimSpace(p.Value.String)
		if v == "" {
			v = strings.TrimSpace(p.Value.Plain)
		}
		params = append(params, v)
	}
	return method, params, nil
}

func readSystemInfo(cfg Config, diskPath string) (map[string]any, error) {
	load, err := readLoadavg()
	if err != nil {
		return nil, err
	}
	cpu, err := readCPUPercent()
	if err != nil {
		return nil, err
	}
	mem, err := readMeminfo()
	if err != nil {
		return nil, err
	}
	disk, err := readDiskUsage(cfg, diskPath)
	if err != nil {
		return nil, err
	}
	uptime, err := readUptime()
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"load":   load,
		"cpu":    cpu,
		"memory": mem,
		"disk":   disk,
		"uptime": uptime,
	}, nil
}

func readLoadavg() (map[string]any, error) {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(b))
	if len(fields) < 3 {
		return nil, errors.New("invalid /proc/loadavg")
	}
	load1, _ := strconv.ParseFloat(fields[0], 64)
	load5, _ := strconv.ParseFloat(fields[1], 64)
	load15, _ := strconv.ParseFloat(fields[2], 64)
	return map[string]any{"load1": load1, "load5": load5, "load15": load15}, nil
}

func readCPUPercent() (map[string]any, error) {
	a, err := readCPUStat()
	if err != nil {
		return nil, err
	}
	time.Sleep(100 * time.Millisecond)
	b, err := readCPUStat()
	if err != nil {
		return nil, err
	}
	total := float64(b.total - a.total)
	idle := float64(b.idle - a.idle)
	percent := 0.0
	if total > 0 {
		percent = (total - idle) / total * 100
	}
	return map[string]any{"percent": round(percent, 2)}, nil
}

type cpuStat struct {
	total uint64
	idle  uint64
}

func readCPUStat() (cpuStat, error) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return cpuStat{}, err
	}
	line := strings.SplitN(string(b), "\n", 2)[0]
	fields := strings.Fields(line)
	if len(fields) < 8 || fields[0] != "cpu" {
		return cpuStat{}, errors.New("invalid /proc/stat")
	}
	var vals []uint64
	for _, f := range fields[1:] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return cpuStat{}, err
		}
		vals = append(vals, v)
	}
	var total uint64
	for _, v := range vals {
		total += v
	}
	idle := vals[3]
	if len(vals) > 4 {
		idle += vals[4]
	}
	return cpuStat{total: total, idle: idle}, nil
}

func readMeminfo() (map[string]any, error) {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return nil, err
	}
	vals := map[string]uint64{}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		key := strings.TrimSuffix(fields[0], ":")
		v, err := strconv.ParseUint(fields[1], 10, 64)
		if err == nil {
			vals[key] = v * 1024
		}
	}
	total := vals["MemTotal"]
	available := vals["MemAvailable"]
	used := uint64(0)
	if total > available {
		used = total - available
	}
	percent := 0.0
	if total > 0 {
		percent = float64(used) / float64(total) * 100
	}
	return map[string]any{
		"total_bytes":      total,
		"available_bytes":  available,
		"used_bytes":       used,
		"used_percent":     round(percent, 2),
		"swap_total_bytes": vals["SwapTotal"],
		"swap_free_bytes":  vals["SwapFree"],
	}, nil
}

func readDiskUsage(cfg Config, path string) (map[string]any, error) {
	clean, err := cleanAllowedDiskPath(cfg.SystemProxyDiskPaths, path)
	if err != nil {
		return nil, err
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(clean, &st); err != nil {
		return nil, err
	}
	total := st.Blocks * uint64(st.Bsize)
	free := st.Bavail * uint64(st.Bsize)
	used := total - free
	percent := 0.0
	if total > 0 {
		percent = float64(used) / float64(total) * 100
	}
	return map[string]any{"path": clean, "total_bytes": total, "free_bytes": free, "used_bytes": used, "used_percent": round(percent, 2)}, nil
}

func readUptime() (map[string]any, error) {
	b, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(b))
	if len(fields) < 1 {
		return nil, errors.New("invalid /proc/uptime")
	}
	seconds, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return nil, err
	}
	return map[string]any{"seconds": round(seconds, 2)}, nil
}

func parseAllowedDiskPaths(s string) ([]string, error) {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if !filepath.IsAbs(part) {
			return nil, fmt.Errorf("path must be absolute: %s", part)
		}
		clean, err := filepath.Abs(filepath.Clean(part))
		if err != nil {
			return nil, err
		}
		out = append(out, clean)
	}
	if len(out) == 0 {
		return nil, errors.New("at least one path is required")
	}
	return out, nil
}

func cleanAllowedDiskPath(allowedCSV, requested string) (string, error) {
	allowed, err := parseAllowedDiskPaths(allowedCSV)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(requested) {
		return "", errors.New("disk path must be absolute")
	}
	clean, err := filepath.Abs(filepath.Clean(requested))
	if err != nil {
		return "", err
	}
	for _, base := range allowed {
		if clean == base || strings.HasPrefix(clean, base+string(os.PathSeparator)) {
			return clean, nil
		}
	}
	return "", fmt.Errorf("disk path is not allowed: %s", clean)
}

func round(v float64, places int) float64 {
	pow := math.Pow(10, float64(places))
	return math.Round(v*pow) / pow
}

func writeXMLRPCStruct(w net.Conn, value map[string]any) {
	body := `<?xml version="1.0"?><methodResponse><params><param><value>` + xmlRPCValueString(value) + `</value></param></params></methodResponse>`
	writeXMLResponse(w, body)
}

func writeXMLRPCFault(w net.Conn, code int, msg string) {
	body := fmt.Sprintf(`<?xml version="1.0"?><methodResponse><fault><value><struct><member><name>faultCode</name><value><int>%d</int></value></member><member><name>faultString</name><value><string>%s</string></value></member></struct></value></fault></methodResponse>`, code, xmlEscape(msg))
	writeXMLResponse(w, body)
}

func writeXMLResponse(w net.Conn, body string) {
	resp := fmt.Sprintf("Status: 200 OK\r\nContent-Type: text/xml\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	_, _ = io.WriteString(w, resp)
}

func xmlRPCValueString(v any) string {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sortStrings(keys)
		var b strings.Builder
		b.WriteString("<struct>")
		for _, k := range keys {
			b.WriteString("<member><name>")
			b.WriteString(xmlEscape(k))
			b.WriteString("</name><value>")
			b.WriteString(xmlRPCValueString(x[k]))
			b.WriteString("</value></member>")
		}
		b.WriteString("</struct>")
		return b.String()
	case string:
		return "<string>" + xmlEscape(x) + "</string>"
	case uint64:
		return fmt.Sprintf("<i8>%d</i8>", x)
	case int:
		return fmt.Sprintf("<int>%d</int>", x)
	case float64:
		return "<double>" + strconv.FormatFloat(x, 'f', -1, 64) + "</double>"
	default:
		return "<string>" + xmlEscape(fmt.Sprint(x)) + "</string>"
	}
}

func xmlEscape(s string) string {
	var b strings.Builder
	if err := xml.EscapeText(&b, []byte(s)); err != nil {
		return ""
	}
	return b.String()
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		v := s[i]
		j := i - 1
		for j >= 0 && s[j] > v {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = v
	}
}
