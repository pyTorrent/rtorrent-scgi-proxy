package main

import (
	"bufio"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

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
			handleConn(conn, cfg, rules)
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
