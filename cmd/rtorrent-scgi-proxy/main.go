package main

import (
	"bufio"
	"bytes"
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
	"path/filepath"
	"runtime"
	"sort"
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
	targetExplicit           bool
	ResponseTimeout          time.Duration
	RequestTimeout           time.Duration
	QueueTimeout             time.Duration
	ShutdownTimeout          time.Duration
	ClientAbortDetection     bool
	FailureThreshold         int
	FailureCooldown          time.Duration
	SuspendAfter             time.Duration
}

type Backend struct {
	Name     string
	Network  string
	Address  string
	URI      string
	Token    string
	ReadOnly bool
	// Implicit marks the built-in default backend that nobody configured. It keeps working
	// for old setups but does not make the proxy report itself as not ready.
	Implicit bool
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

Slow or hung rTorrent:
  SCGI_RESPONSE_TIMEOUT, REQUEST_TIMEOUT, QUEUE_TIMEOUT, SHUTDOWN_TIMEOUT
  BACKEND_FAILURE_THRESHOLD, BACKEND_SUSPEND_AFTER, BACKEND_FAILURE_COOLDOWN, CLIENT_ABORT_DETECTION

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
  STARTUP_DIAGNOSTICS=true logs one-time startup diagnostics and backend probes.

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

func loadConfigWithFiles(configPath, envPath string) Config {
	if envPath == "" {
		envPath = strings.TrimSpace(os.Getenv("ENV_FILE"))
	}
	fileVals := map[string]string{}
	envVals := map[string]string{}
	if envPath != "" {
		vals, err := readKeyValueFile(envPath)
		if err != nil {
			log.Fatalf("ENV_FILE error: %v", err)
		}
		envVals = vals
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
	mergeMap(fileVals, envVals) // the .env file wins over the config file
	known := map[string]bool{"CONFIG_FILE": true, "ENV_FILE": true}
	get := func(key, def string) string {
		known[key] = true
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
		if v := strings.TrimSpace(fileVals[key]); v != "" {
			return v
		}
		return def
	}
	writeTimeout := get("SCGI_WRITE_TIMEOUT", get("WRITE_TIMEOUT", "30s"))
	cfg := Config{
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
		WriteTimeout:             durationValue("SCGI_WRITE_TIMEOUT", writeTimeout, 30*time.Second),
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
		// Before this option existed the write timeout also limited waiting for an answer.
		ResponseTimeout:      durationValue("SCGI_RESPONSE_TIMEOUT", get("SCGI_RESPONSE_TIMEOUT", get("RESPONSE_TIMEOUT", writeTimeout)), 30*time.Second),
		RequestTimeout:       durationValue("REQUEST_TIMEOUT", get("REQUEST_TIMEOUT", "5m"), 5*time.Minute),
		QueueTimeout:         durationValue("QUEUE_TIMEOUT", get("QUEUE_TIMEOUT", "2s"), 2*time.Second),
		ShutdownTimeout:      durationValue("SHUTDOWN_TIMEOUT", get("SHUTDOWN_TIMEOUT", "20s"), 20*time.Second),
		ClientAbortDetection: boolValue("CLIENT_ABORT_DETECTION", get("CLIENT_ABORT_DETECTION", "true"), true),
		FailureThreshold:     intValue("BACKEND_FAILURE_THRESHOLD", get("BACKEND_FAILURE_THRESHOLD", "5"), 5),
		SuspendAfter:         durationValue("BACKEND_SUSPEND_AFTER", get("BACKEND_SUSPEND_AFTER", "10s"), 10*time.Second),
		FailureCooldown:      durationValue("BACKEND_FAILURE_COOLDOWN", get("BACKEND_FAILURE_COOLDOWN", "5s"), 5*time.Second),
	}
	cfg.targetExplicit = strings.TrimSpace(os.Getenv("TARGET_ADDRESS")) != "" || strings.TrimSpace(fileVals["TARGET_ADDRESS"]) != ""
	for _, key := range sortedKeys(fileVals) {
		if !known[key] {
			// A misspelled security option would otherwise be silently off.
			log.Printf("config warning: unknown option %s is ignored", key)
		}
	}
	return cfg
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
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
		Name:     "default",
		Network:  c.TargetNetwork,
		Address:  c.TargetAddress,
		URI:      c.TargetURI,
		Implicit: strings.TrimSpace(c.BackendsConfig) != "" && !c.targetExplicit,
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
	for name, d := range map[string]time.Duration{
		"SCGI_READ_TIMEOUT": c.ReadTimeout, "SCGI_WRITE_TIMEOUT": c.WriteTimeout,
		"SCGI_CONNECT_TIMEOUT": c.DialTimeout,
	} {
		if d <= 0 {
			return fmt.Errorf("%s must be greater than 0", name)
		}
	}
	if c.ResponseTimeout < 0 || c.RequestTimeout < 0 || c.QueueTimeout < 0 || c.ShutdownTimeout < 0 || c.FailureThreshold < 0 || c.FailureCooldown < 0 || c.SuspendAfter < 0 {
		return errors.New("timeouts, BACKEND_FAILURE_* and BACKEND_SUSPEND_AFTER must not be negative")
	}
	if c.FailureThreshold > 0 && c.FailureCooldown == 0 {
		return errors.New("BACKEND_FAILURE_COOLDOWN must be greater than 0 when BACKEND_FAILURE_THRESHOLD is set")
	}
	if _, err := parseAllowRules(c.AllowNet); err != nil {
		return fmt.Errorf("ALLOW_NET error: %w", err)
	}
	if _, _, err := net.SplitHostPort(c.ListenAddr); c.ListenAddr != "" && err != nil {
		return fmt.Errorf("LISTEN_ADDR must be host:port: %w", err)
	}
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

func tokenAllowed(got, global, backendToken string) bool {
	if backendToken != "" && constantTimeEqual(got, backendToken) {
		return true
	}
	return global != "" && constantTimeEqual(got, global)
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

func writePair(b *bytes.Buffer, k, v string) {
	b.WriteString(k)
	b.WriteByte(0)
	b.WriteString(v)
	b.WriteByte(0)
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
	seen := map[string]bool{}
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		b, err := parseBackendSpec(item, fallback.URI)
		if err != nil {
			return nil, err
		}
		if seen[b.Name] {
			return nil, fmt.Errorf("duplicate backend: %s", b.Name)
		}
		seen[b.Name] = true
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

		// KEY=VALUE only when "=" comes first; a YAML value such as a base64 token may contain it too.
		if eq, colon := strings.Index(trimmed, "="), strings.Index(trimmed, ":"); indent == 0 && eq >= 0 && (colon < 0 || eq < colon) {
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
	sort.Strings(keys)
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
	sort.Strings(keys)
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
		logAccess(cfg, accessEntry{kind: "control", remote: r.RemoteAddr, method: r.Method, path: r.URL.RequestURI(), status: status, duration: time.Since(started), responseBytes: lrw.bytes})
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

func requireAPI(w http.ResponseWriter, r *http.Request, cfg Config) bool {
	if apiAllowed(r, cfg) {
		return true
	}
	http.Error(w, "forbidden", http.StatusForbidden)
	return false
}

func writeJSON(w http.ResponseWriter, v any) { writeJSONStatus(w, http.StatusOK, v) }

func writeJSONStatus(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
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
	for _, name := range sortedBackendNames(cfg.Backends) {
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
		"timeouts": map[string]string{"connect": cfg.DialTimeout.String(), "read": cfg.ReadTimeout.String(), "write": cfg.WriteTimeout.String(),
			"response": cfg.ResponseTimeout.String(), "request": cfg.RequestTimeout.String(), "queue": cfg.QueueTimeout.String(), "shutdown": cfg.ShutdownTimeout.String()},
		"failure_handling": map[string]any{"threshold": cfg.FailureThreshold, "suspend_after": cfg.SuspendAfter.String(), "cooldown": cfg.FailureCooldown.String(), "client_abort_detection": cfg.ClientAbortDetection},
		"limits":           map[string]int{"max_header_bytes": cfg.MaxHeaderBytes, "max_content_bytes": cfg.MaxContentBytes, "max_concurrent_requests": cfg.MaxConcurrentRequests, "max_concurrent_per_backend": cfg.MaxConcurrentPerBackend},
		"system_proxy":     map[string]any{"enabled": cfg.SystemProxyEnabled, "disk_paths": csvList(cfg.SystemProxyDiskPaths)},
		"health":           map[string]bool{"enabled": cfg.HealthcheckEnabled, "token_required": cfg.HealthcheckTokenRequired},
		"metrics":          map[string]bool{"enabled": cfg.MetricsEnabled, "token_required": cfg.MetricsTokenRequired},
		"debug_rpc":        map[string]any{"enabled": cfg.DebugRPCEnabled, "path": cfg.RPCLogPath != "", "include_params": cfg.RPCLogIncludeParams, "redact_methods": cfg.RPCLogRedactMethods},
		"access_log":       map[string]any{"enabled": cfg.AccessLogEnabled, "path": cfg.AccessLogPath != "", "include_health": cfg.AccessLogIncludeHealth, "include_metrics": cfg.AccessLogIncludeMetrics},
		"rpc_acl":          map[string]any{"allow_methods": cfg.RPCAllowMethods, "deny_methods": cfg.RPCDenyMethods},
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

var statfsSlots = make(chan struct{}, 4)

// statfs gives up after a while: on a dead network mount the system call never returns and
// would otherwise hold a request slot forever.
func statfs(path string) (syscall.Statfs_t, error) {
	select {
	case statfsSlots <- struct{}{}:
	default:
		return syscall.Statfs_t{}, errors.New("disk check is busy, a filesystem may be hung")
	}
	type result struct {
		st  syscall.Statfs_t
		err error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-statfsSlots }()
		var r result
		r.err = syscall.Statfs(path, &r.st)
		done <- r
	}()
	select {
	case r := <-done:
		return r.st, r.err
	case <-time.After(3 * time.Second):
		return syscall.Statfs_t{}, fmt.Errorf("disk check of %s timed out", path)
	}
}

func readDiskUsage(cfg Config, path string) (map[string]any, error) {
	clean, err := cleanAllowedDiskPath(cfg.SystemProxyDiskPaths, path)
	if err != nil {
		return nil, err
	}
	st, err := statfs(clean)
	if err != nil {
		return nil, err
	}
	total := st.Blocks * uint64(st.Bsize)
	free := st.Bavail * uint64(st.Bsize)
	// Like df: blocks reserved for root are neither used nor free.
	used := total - st.Bfree*uint64(st.Bsize)
	percent := 0.0
	if used+free > 0 {
		percent = float64(used) / float64(used+free) * 100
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

func xmlRPCValueString(v any) string {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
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
