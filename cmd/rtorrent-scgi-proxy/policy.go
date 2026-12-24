package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const invalidRPCMethod = "<invalid-xmlrpc>"

// maxXMLRPCDepth bounds nested arrays/structs so a crafted body cannot exhaust the stack.
const maxXMLRPCDepth = 32

func policyActive(cfg Config, b Backend) bool {
	return b.ReadOnly || len(cfg.RPCAllowMethods) > 0 || len(cfg.RPCDenyMethods) > 0
}

// checkRPCPolicy decides about a single command name.
func checkRPCPolicy(cfg Config, b Backend, method string) error {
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

// checkRPCBody applies the policy to everything the request would execute: the called
// method, calls packed in system.multicall, and commands passed as strings to
// d.multicall2, load.* and similar. A body that cannot be inspected is refused,
// because forwarding it would bypass the policy.
func checkRPCBody(cfg Config, b Backend, body []byte) error {
	if !policyActive(cfg, b) {
		return nil
	}
	method, params, err := parseXMLRPCCall(body)
	if err != nil {
		return fmt.Errorf("request cannot be checked against the RPC policy: %w", err)
	}
	calls, embedded, err := inspectCall(method, params)
	if err != nil {
		return fmt.Errorf("request cannot be checked against the RPC policy: %w", err)
	}
	for _, name := range calls {
		if err := checkRPCPolicy(cfg, b, name); err != nil {
			return err
		}
	}
	for _, name := range embedded {
		if matchesAny(name, cfg.RPCDenyMethods) {
			return fmt.Errorf("RPC method denied: %s", name)
		}
	}
	return nil
}

var methodNameRE = regexp.MustCompile(`^[A-Za-z0-9_.]+$`)

// embeddedCommandRE finds command names in rTorrent command strings: "name=args",
// "$name=args" and "(name,args)".
var embeddedCommandRE = regexp.MustCompile(`[$(]\s*([A-Za-z_][A-Za-z0-9_.]*)|([A-Za-z_][A-Za-z0-9_.]*)\s*=`)

// evaluatingMethods run their string arguments as commands and have no effect of their own.
var evaluatingMethods = map[string]bool{
	"cat": true, "if": true, "branch": true, "not": true, "and": true, "or": true,
	"equal": true, "greater": true, "less": true, "compare": true, "match": true,
	"value": true, "false": true, "true": true,
}

// inspectCall returns names that are certainly executed (calls) and names that only look
// like commands in other string arguments (embedded). The second group is matched against
// deny rules only, because ordinary data such as a URL query has the same shape.
func inspectCall(method string, params []any) (calls, embedded []string, err error) {
	if !methodNameRE.MatchString(method) {
		return nil, nil, errors.New("invalid method name")
	}
	calls = []string{method}
	if method == "system.multicall" {
		if len(params) != 1 {
			return nil, nil, errors.New("system.multicall expects one array")
		}
		items, ok := params[0].([]any)
		if !ok {
			return nil, nil, errors.New("system.multicall expects one array")
		}
		for _, item := range items {
			call, ok := item.(map[string]any)
			if !ok {
				return nil, nil, errors.New("system.multicall item is not a struct")
			}
			name, ok := call["methodName"].(string)
			if !ok {
				return nil, nil, errors.New("system.multicall item has no methodName")
			}
			args, ok := call["params"].([]any)
			if !ok && call["params"] != nil {
				return nil, nil, errors.New("system.multicall item has invalid params")
			}
			if name == "system.multicall" {
				return nil, nil, errors.New("nested system.multicall")
			}
			c, e, err := inspectCall(name, args)
			if err != nil {
				return nil, nil, err
			}
			calls = append(calls, c...)
			embedded = append(embedded, e...)
		}
		return calls, embedded, nil
	}

	multicall := strings.Contains(method, "multicall")
	load := strings.HasPrefix(method, "load")
	for i, param := range params {
		for _, s := range stringsIn(param) {
			names := commandNames(s)
			switch {
			case multicall && i >= 2, load && i >= 2:
				if len(names) == 0 && strings.TrimSpace(s) != "" {
					names = []string{strings.TrimSpace(s)}
				}
				calls = append(calls, names...)
			case multicall && i == 1, evaluatingMethods[method]:
				calls = append(calls, names...)
			default:
				embedded = append(embedded, names...)
			}
		}
	}
	return calls, embedded, nil
}

func stringsIn(v any) []string {
	switch x := v.(type) {
	case string:
		return []string{x}
	case []any:
		var out []string
		for _, item := range x {
			out = append(out, stringsIn(item)...)
		}
		return out
	case map[string]any:
		var out []string
		for _, item := range x {
			out = append(out, stringsIn(item)...)
		}
		return out
	}
	return nil
}

func commandNames(s string) []string {
	// Escapes are dropped first: rTorrent resolves them before it runs a nested command.
	s = strings.ReplaceAll(s, `\`, "")
	var out []string
	for _, m := range embeddedCommandRE.FindAllStringSubmatch(s, -1) {
		if m[1] != "" {
			out = append(out, m[1])
		} else {
			out = append(out, m[2])
		}
	}
	return out
}

var readOnlyExact = map[string]bool{
	"download_list": true, "print": true, "directory.default": true,
	"session.path": true, "session.name": true,
	"system.listMethods": true, "system.methodExist": true, "system.methodHelp": true,
	"system.methodSignature": true, "system.getCapabilities": true, "system.multicall": true,
	"system.client_version": true, "system.library_version": true, "system.api_version": true,
	"system.hostname": true, "system.pid": true, "system.cwd": true, "system.umask": true,
	"system.time": true, "system.time_seconds": true, "system.time_usec": true,
	"system.file.allocate": true, "system.file.max_size": true,
	"trackers.numwant": true, "trackers.use_udp": true,
	"view.list": true, "view.size": true, "view.size_not_visible": true,
}

var readOnlyPrefixes = []string{
	"d.", "t.", "f.", "p.", "throttle.", "network.", "pieces.", "protocol.", "dht.",
	"convert.", "string.", "math.", "elapsed.", "to_", "proxy.system.",
}

// These start like getters but change state.
var writeExact = map[string]bool{
	"throttle.up": true, "throttle.down": true, "throttle.ip": true,
	"d.tracker_announce": true, "d.check_hash": true, "d.create_link": true,
}

var writeSegments = map[string]bool{
	"set": true, "open": true, "close": true, "start": true, "stop": true, "pause": true,
	"resume": true, "erase": true, "delete": true, "remove": true, "insert": true,
	"enable": true, "disable": true, "save": true, "add": true, "force": true, "ban": true,
	"kick": true, "snub": true, "toggle": true, "clear": true, "reset": true, "unset": true,
	"disconnect": true, "update": true,
}

var writeSegmentPrefixes = []string{
	"set_", "unset_", "try_", "save_", "delete_", "erase_", "remove_", "push_", "add_",
	"update_", "send_", "initialize_", "disconnect_",
}

func isReadOnlyRPCMethod(method string) bool {
	if readOnlyExact[method] || evaluatingMethods[method] {
		return true
	}
	if writeExact[method] || strings.HasPrefix(method, "network.scgi.") {
		return false
	}
	allowed := false
	for _, p := range readOnlyPrefixes {
		if strings.HasPrefix(method, p) {
			allowed = true
			break
		}
	}
	if !allowed {
		return false
	}
	for _, segment := range strings.Split(method, ".")[1:] {
		if writeSegments[segment] {
			return false
		}
		for _, p := range writeSegmentPrefixes {
			if strings.HasPrefix(segment, p) {
				return false
			}
		}
	}
	return true
}

func newXMLDecoder(body []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(body))
	dec.CharsetReader = func(charset string, in io.Reader) (io.Reader, error) {
		switch strings.ToLower(charset) {
		case "us-ascii", "ascii":
			return in, nil
		case "iso-8859-1", "latin1":
			raw, err := io.ReadAll(in)
			if err != nil {
				return nil, err
			}
			runes := make([]rune, len(raw))
			for i, c := range raw {
				runes[i] = rune(c)
			}
			return strings.NewReader(string(runes)), nil
		}
		return nil, fmt.Errorf("unsupported charset %q", charset)
	}
	return dec
}

// scanMethodName reads only up to </methodName>, so a multi-megabyte load.raw upload is
// not decoded just to put its method name in a log.
func scanMethodName(body []byte) string {
	dec := newXMLDecoder(body)
	for {
		tok, err := dec.Token()
		if err != nil {
			return invalidRPCMethod
		}
		if el, ok := tok.(xml.StartElement); ok && el.Name.Local == "methodName" {
			var name string
			if err := dec.DecodeElement(&name, &el); err != nil {
				return invalidRPCMethod
			}
			if name = strings.TrimSpace(name); name == "" || len(name) > 256 {
				return invalidRPCMethod
			}
			return name
		}
	}
}

type callParser struct{ dec *xml.Decoder }

// parseXMLRPCCall is deliberately strict. It refuses input that rTorrent's own parser could
// read differently (comments, CDATA, prefixes, repeated elements), since such a
// difference is a way around the policy.
func parseXMLRPCCall(body []byte) (string, []any, error) {
	if bytes.Contains(body, []byte("<![CDATA[")) {
		return "", nil, errors.New("CDATA is not accepted")
	}
	p := callParser{dec: newXMLDecoder(body)}
	root, _, err := p.next()
	if err != nil {
		return "", nil, errors.New("body is not XML-RPC")
	}
	if root != "methodCall" {
		return "", nil, errors.New("methodCall expected")
	}
	method := ""
	params := []any{}
	seenParams := false
	for {
		name, _, err := p.next()
		if err != nil {
			return "", nil, err
		}
		switch {
		case name == "" && method == "":
			return "", nil, errors.New("missing methodName")
		case name == "":
			// Nothing but whitespace may follow the root element.
			if _, _, err := p.next(); !errors.Is(err, io.EOF) {
				return "", nil, errors.New("unexpected data after methodCall")
			}
			return method, params, nil
		case name == "methodName" && method == "":
			text, err := p.text()
			if err != nil {
				return "", nil, err
			}
			if method = strings.TrimSpace(text); method == "" {
				return "", nil, errors.New("missing methodName")
			}
		case name == "params" && method != "" && !seenParams:
			seenParams = true
			for {
				name, _, err := p.next()
				if err != nil {
					return "", nil, err
				}
				if name == "" {
					break
				}
				if name != "param" {
					return "", nil, fmt.Errorf("unexpected element %s", name)
				}
				v, err := p.wrappedValue()
				if err != nil {
					return "", nil, err
				}
				params = append(params, v)
			}
		default:
			return "", nil, fmt.Errorf("unexpected element %s", name)
		}
	}
}

// next returns the next child element name, or "" at the end of the current element,
// together with any text seen before it.
func (p callParser) next() (string, string, error) {
	var text strings.Builder
	for {
		tok, err := p.dec.Token()
		if err != nil {
			return "", "", err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Space != "" && t.Name.Local != "nil" {
				return "", "", errors.New("XML namespaces are not accepted")
			}
			return t.Name.Local, text.String(), nil
		case xml.EndElement:
			return "", text.String(), nil
		case xml.CharData:
			text.Write(t)
		case xml.ProcInst:
			if t.Target != "xml" {
				return "", "", errors.New("unexpected processing instruction")
			}
		default:
			return "", "", errors.New("comments and directives are not accepted")
		}
	}
}

func (p callParser) text() (string, error) {
	name, text, err := p.next()
	if err != nil {
		return "", err
	}
	if name != "" {
		return "", fmt.Errorf("unexpected element %s", name)
	}
	return text, nil
}

func (p callParser) end() error {
	text, err := p.text()
	if err == nil && strings.TrimSpace(text) != "" {
		err = errors.New("unexpected text")
	}
	return err
}

func (p callParser) wrappedValue() (any, error) {
	name, _, err := p.next()
	if err != nil {
		return nil, err
	}
	if name != "value" {
		return nil, errors.New("value expected")
	}
	v, err := p.value(0)
	if err != nil {
		return nil, err
	}
	return v, p.end()
}

func (p callParser) value(depth int) (any, error) {
	if depth > maxXMLRPCDepth {
		return nil, errors.New("value nested too deeply")
	}
	kind, text, err := p.next()
	if err != nil {
		return nil, err
	}
	if kind == "" {
		return text, nil // <value>text</value> is a string
	}
	if strings.TrimSpace(text) != "" {
		return nil, errors.New("unexpected text in value")
	}
	var out any
	switch kind {
	case "string":
		if out, err = p.text(); err != nil {
			return nil, err
		}
	case "int", "i4", "i8", "boolean", "double", "base64", "dateTime.iso8601", "nil":
		if _, err := p.text(); err != nil {
			return nil, err
		}
	case "array":
		if out, err = p.array(depth); err != nil {
			return nil, err
		}
	case "struct":
		if out, err = p.structure(depth); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown value type %s", kind)
	}
	return out, p.end()
}

func (p callParser) array(depth int) (any, error) {
	name, _, err := p.next()
	if err != nil {
		return nil, err
	}
	if name != "data" {
		return nil, errors.New("array data expected")
	}
	items := []any{}
	for {
		name, _, err := p.next()
		if err != nil {
			return nil, err
		}
		if name == "" {
			return items, p.end()
		}
		if name != "value" {
			return nil, errors.New("value expected")
		}
		v, err := p.value(depth + 1)
		if err != nil {
			return nil, err
		}
		items = append(items, v)
	}
}

func (p callParser) structure(depth int) (any, error) {
	out := map[string]any{}
	for {
		name, _, err := p.next()
		if err != nil {
			return nil, err
		}
		if name == "" {
			return out, nil
		}
		if name != "member" {
			return nil, errors.New("struct member expected")
		}
		if name, _, err = p.next(); err != nil || name != "name" {
			return nil, errors.New("struct member name expected")
		}
		key, err := p.text()
		if err != nil {
			return nil, err
		}
		if _, dup := out[key]; dup {
			return nil, errors.New("duplicate struct member")
		}
		if out[key], err = p.wrappedValue(); err != nil {
			return nil, err
		}
	}
}
