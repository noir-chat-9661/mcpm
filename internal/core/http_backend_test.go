package core

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestServerConfigValidateAndSpecHash(t *testing.T) {
	if err := (ServerConfig{}).Validate(); err == nil {
		t.Fatal("expected error for empty ServerConfig")
	}
	if err := (ServerConfig{Command: "echo", URL: "http://127.0.0.1:8080/mcp"}).Validate(); err == nil {
		t.Fatal("expected error when both command and url are set")
	}
	if err := (ServerConfig{URL: "ftp://127.0.0.1:8080/mcp"}).Validate(); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}

	c1 := ServerConfig{
		URL:     "http://127.0.0.1:8798/mcp",
		Headers: map[string]string{"Authorization": "Bearer token-1"},
	}
	if err := c1.Validate(); err != nil {
		t.Fatalf("unexpected validate error: %v", err)
	}
	c2 := ServerConfig{
		URL:     "http://127.0.0.1:8798/mcp",
		Headers: map[string]string{"Authorization": "Bearer token-2"},
	}
	if c1.SpecHash() == c2.SpecHash() {
		t.Fatal("expected SpecHash to differ when headers differ")
	}
}

func TestStreamableHTTPBackendJSONAndSSE(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var seenMethods []string
	var seenSessions []string
	var seenProtoVers []string
	var deleteCalled bool
	sseMode := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodDelete {
			mu.Lock()
			if r.Header.Get("Mcp-Session-Id") == "sess-123" && r.Header.Get("MCP-Protocol-Version") == "2025-06-18" {
				deleteCalled = true
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var msg RPCMessage
		if err := json.Unmarshal(body, &msg); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if msg.Method != "initialize" && r.Header.Get("MCP-Protocol-Version") != "2025-06-18" {
			http.Error(w, "missing MCP-Protocol-Version", http.StatusBadRequest)
			return
		}

		mu.Lock()
		seenMethods = append(seenMethods, msg.Method)
		seenSessions = append(seenSessions, r.Header.Get("Mcp-Session-Id"))
		seenProtoVers = append(seenProtoVers, r.Header.Get("MCP-Protocol-Version"))
		useSSE := sseMode
		mu.Unlock()

		if msg.IsNotification() {
			w.Header().Set("Mcp-Session-Id", "sess-123")
			w.WriteHeader(http.StatusAccepted)
			return
		}

		var resBytes []byte
		switch msg.Method {
		case "initialize":
			resBytes, _ = MakeRPCResult(msg.ID, map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "mock-http", "version": "1.0.0"},
			})
		case "tools/list":
			resBytes, _ = MakeRPCResult(msg.ID, map[string]any{
				"tools": []map[string]any{
					{
						"name":        "http_echo",
						"description": "Echo over Streamable HTTP",
						"inputSchema": map[string]any{"type": "object"},
					},
				},
			})
		case "tools/call":
			var p struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			resBytes, _ = MakeRPCResult(msg.ID, map[string]any{
				"content": []map[string]any{
					{"type": "text", "text": "ok:" + p.Name + ":" + strings.TrimSpace(string(msg.ID))},
				},
			})
		default:
			resBytes, _ = MakeRPCError(msg.ID, -32601, "method not found")
		}

		w.Header().Set("Mcp-Session-Id", "sess-123")
		if useSSE {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			notif, _ := json.Marshal(RPCMessage{
				JSONRPC: "2.0",
				Method:  "notifications/progress",
				Params:  json.RawMessage(`{"progress":1,"total":1}`),
			})
			_, _ = w.Write([]byte("event: message\ndata: " + string(notif) + "\n\n"))
			_, _ = w.Write([]byte("event: message\ndata: " + string(resBytes) + "\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(resBytes)
	}))
	defer srv.Close()

	unit := NewMCPUnit("vrcx-0", ServerConfig{
		URL: srv.URL,
		Headers: map[string]string{
			"Authorization": "Bearer secret-token",
		},
	}, "", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cache, err := unit.EnsureCache(ctx, false)
	if err != nil {
		t.Fatalf("EnsureCache failed: %v", err)
	}
	if len(cache.Tools) != 1 {
		t.Fatalf("expected 1 cached tool, got %d", len(cache.Tools))
	}

	snap := unit.Snapshot()
	if snap.Status != "idle" || !snap.Cached || snap.Pid != 0 || snap.Command != srv.URL {
		t.Fatalf("unexpected snapshot after EnsureCache: %+v", snap)
	}

	// Test SSE response on tools/call
	mu.Lock()
	sseMode = true
	mu.Unlock()

	callReq, _ := json.Marshal(RPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage("42"),
		Method:  "tools/call",
		Params:  json.RawMessage(`{"name":"http_echo","arguments":{}}`),
	})
	respRaw, err := unit.HandleMessage(ctx, callReq)
	if err != nil {
		t.Fatalf("HandleMessage(tools/call) failed: %v", err)
	}
	snapRunning := unit.Snapshot()
	if snapRunning.Status != "running" || snapRunning.Pid != 0 || snapRunning.Command != srv.URL {
		t.Fatalf("unexpected snapshot while running: %+v", snapRunning)
	}
	var respMsg RPCMessage
	if err := json.Unmarshal(respRaw, &respMsg); err != nil {
		t.Fatalf("unmarshal response failed: %v", err)
	}
	if respMsg.Error != nil {
		t.Fatalf("unexpected RPC error: %+v", respMsg.Error)
	}
	if !strings.Contains(string(respMsg.Result), "ok:http_echo") {
		t.Fatalf("unexpected tool result: %s", string(respMsg.Result))
	}

	// Stop should close session via DELETE and transition to idle without error
	if err := unit.Stop("test close", true); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if st := unit.Snapshot().Status; st != "idle" {
		t.Fatalf("expected idle after Stop, got %s", st)
	}

	mu.Lock()
	defer mu.Unlock()
	if !deleteCalled {
		t.Fatal("expected HTTP DELETE with Mcp-Session-Id to be called on Stop")
	}
	if len(seenSessions) < 3 || seenSessions[0] != "" || seenSessions[1] != "sess-123" {
		t.Fatalf("unexpected session progression: %v (methods=%v)", seenSessions, seenMethods)
	}
	if len(seenProtoVers) < 3 || seenProtoVers[0] != "" || seenProtoVers[1] != "2025-06-18" {
		t.Fatalf("unexpected protocol version progression: %v", seenProtoVers)
	}
	if _, err := os.Stat(ServerCachePath("vrcx-0")); err != nil {
		t.Fatalf("expected cache file to exist: %v", err)
	}
}

func TestStreamableHTTPSessionExpirationAndRefreshPreservesCache(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	sessionSeq := 0
	currentValidSession := ""
	failToolsList503 := false
	initCount := 0
	var initSessionHeaders []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var msg RPCMessage
		_ = json.Unmarshal(body, &msg)

		mu.Lock()
		defer mu.Unlock()

		if msg.Method == "initialize" {
			initCount++
			initSessionHeaders = append(initSessionHeaders, r.Header.Get("Mcp-Session-Id"))
			sessionSeq++
			currentValidSession = "sess-" + string(rune('0'+sessionSeq))
			w.Header().Set("Mcp-Session-Id", currentValidSession)
			w.Header().Set("Content-Type", "application/json")
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
			})
			_, _ = w.Write(res)
			return
		}

		if r.Header.Get("Mcp-Session-Id") != currentValidSession {
			http.Error(w, "session expired", http.StatusNotFound)
			return
		}

		if msg.IsNotification() {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		switch msg.Method {
		case "tools/list":
			if failToolsList503 {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"tools": []map[string]any{
					{"name": "stable_tool", "inputSchema": map[string]any{"type": "object"}},
				},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "tools/call":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"content": []map[string]any{{"type": "text", "text": "session=" + currentValidSession}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		}
	}))
	defer srv.Close()

	unit := NewMCPUnit("http-resilient", ServerConfig{URL: srv.URL}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Initial cache fetch succeeds
	c, err := unit.EnsureCache(ctx, false)
	if err != nil || len(c.Tools) != 1 {
		t.Fatalf("initial EnsureCache failed: err=%v, c=%+v", err, c)
	}

	// 2. Temporary 503 during refresh must return error AND preserve existing cache
	mu.Lock()
	failToolsList503 = true
	mu.Unlock()
	if _, err := unit.EnsureCache(ctx, true); err == nil {
		t.Fatal("expected EnsureCache refresh to fail on HTTP 503")
	}
	cAfter, err := unit.EnsureCache(ctx, false)
	if err != nil || len(cAfter.Tools) != 1 {
		t.Fatalf("expected existing cache to be preserved after failed refresh, err=%v, c=%+v", err, cAfter)
	}

	// 3. Start session, then expire it on server (404) -> unit must re-initialize without old Mcp-Session-Id
	mu.Lock()
	failToolsList503 = false
	mu.Unlock()
	callReq, _ := json.Marshal(RPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage("1"),
		Method:  "tools/call",
		Params:  json.RawMessage(`{"name":"stable_tool","arguments":{}}`),
	})
	if _, err := unit.HandleMessage(ctx, callReq); err != nil {
		t.Fatalf("first call failed: %v", err)
	}

	// Invalidate upstream session
	mu.Lock()
	currentValidSession = "expired-on-server"
	mu.Unlock()

	respRaw, err := unit.HandleMessage(ctx, callReq)
	if err != nil {
		t.Fatalf("call after session expiration failed: %v", err)
	}
	var resp RPCMessage
	if err := json.Unmarshal(respRaw, &resp); err != nil || resp.Error != nil {
		t.Fatalf("expected re-initialized call to succeed, got err=%v, resp=%s", err, string(respRaw))
	}
	if !strings.Contains(string(resp.Result), "session=sess-") {
		t.Fatalf("unexpected result after re-init: %s", string(resp.Result))
	}

	mu.Lock()
	defer mu.Unlock()
	if initCount < 3 {
		t.Fatalf("expected re-initialize to run, initCount=%d", initCount)
	}
	for i, sid := range initSessionHeaders {
		if sid != "" {
			t.Fatalf("initialize[%d] unexpectedly sent Mcp-Session-Id=%q", i, sid)
		}
	}
}

func TestStreamableHTTPCrossOriginRedirectRejected(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	leakedHeader := false
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "" {
			leakedHeader = true
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()

	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL, http.StatusTemporaryRedirect)
	}))
	defer originSrv.Close()

	unit := NewMCPUnit("redirect-test", ServerConfig{
		URL:     originSrv.URL,
		Headers: map[string]string{"X-API-Key": "super-secret"},
	}, "", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := unit.EnsureRunning(ctx, "test redirect", true); err == nil {
		t.Fatal("expected cross-origin redirect to be rejected")
	}
	if leakedHeader {
		t.Fatal("custom header leaked to cross-origin redirect target")
	}
}

func TestStreamableHTTPEnsureRunningFailsWhenInitToolsList404(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var msg RPCMessage
		_ = json.Unmarshal(body, &msg)

		switch msg.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-expired-immediately")
			w.Header().Set("Content-Type", "application/json")
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
			})
			_, _ = w.Write(res)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			http.Error(w, "session expired", http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	unit := NewMCPUnit("init-404", ServerConfig{URL: srv.URL}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := unit.EnsureRunning(ctx, "test up", true); err == nil {
		t.Fatal("expected EnsureRunning to fail when initial tools/list returns 404")
	}
	if st := unit.Snapshot().Status; st == "running" {
		t.Fatalf("unit must not be running after 404 in spawnAndInit, got %s", st)
	}
}

func TestStreamableHTTPRefreshPreservesResourcesAndPromptsOn503(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	failResources := false
	failPrompts := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var msg RPCMessage
		_ = json.Unmarshal(body, &msg)

		mu.Lock()
		fRes := failResources
		fPrm := failPrompts
		mu.Unlock()

		if msg.IsNotification() {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		w.Header().Set("Mcp-Session-Id", "sess-res")
		switch msg.Method {
		case "initialize":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities": map[string]any{
					"tools":     map[string]any{},
					"resources": map[string]any{},
					"prompts":   map[string]any{},
				},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "tools/list":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"tools": []map[string]any{{"name": "t1", "inputSchema": map[string]any{"type": "object"}}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "resources/list":
			if fRes {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"resources": []map[string]any{{"uri": "file:///a", "name": "a"}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "resources/templates/list":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"resourceTemplates": []map[string]any{{"uriTemplate": "file:///{name}", "name": "tmpl"}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "prompts/list":
			if fPrm {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"prompts": []map[string]any{{"name": "p1"}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		}
	}))
	defer srv.Close()

	unit := NewMCPUnit("res-prompts", ServerConfig{URL: srv.URL}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := unit.EnsureCache(ctx, false)
	if err != nil || len(c.Resources) != 1 || len(c.ResourceTemplates) != 1 || len(c.Prompts) != 1 {
		t.Fatalf("initial EnsureCache failed: err=%v, c=%+v", err, c)
	}

	mu.Lock()
	failResources = true
	mu.Unlock()
	if _, err := unit.EnsureCache(ctx, true); err == nil {
		t.Fatal("expected EnsureCache refresh to fail when resources/list returns 503")
	}

	mu.Lock()
	failResources = false
	failPrompts = true
	mu.Unlock()
	if _, err := unit.EnsureCache(ctx, true); err == nil {
		t.Fatal("expected EnsureCache refresh to fail when prompts/list returns 503")
	}

	cAfter, err := unit.EnsureCache(ctx, false)
	if err != nil || len(cAfter.Resources) != 1 || len(cAfter.ResourceTemplates) != 1 || len(cAfter.Prompts) != 1 {
		t.Fatalf("expected resources and prompts cache to be preserved, err=%v, c=%+v", err, cAfter)
	}
}

func TestStreamableHTTPStopCancelsInFlightSSEWithoutSessionID(t *testing.T) {
	t.Setenv("MCPM_HOME", t.TempDir())
	if err := EnsureHomeDir(); err != nil {
		t.Fatal(err)
	}

	sseStarted := make(chan struct{})
	sseCanceled := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var msg RPCMessage
		_ = json.Unmarshal(body, &msg)

		if msg.IsNotification() {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		// Intentionally do NOT set Mcp-Session-Id
		switch msg.Method {
		case "initialize":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "tools/list":
			res, _ := MakeRPCResult(msg.ID, map[string]any{
				"tools": []map[string]any{{"name": "slow_sse", "inputSchema": map[string]any{"type": "object"}}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(res)
		case "tools/call":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			close(sseStarted)
			<-r.Context().Done()
			close(sseCanceled)
		}
	}))
	defer srv.Close()

	unit := NewMCPUnit("sse-cancel", ServerConfig{URL: srv.URL}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	callReq, _ := json.Marshal(RPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage("99"),
		Method:  "tools/call",
		Params:  json.RawMessage(`{"name":"slow_sse","arguments":{}}`),
	})

	callDone := make(chan []byte, 1)
	go func() {
		raw, _ := unit.HandleMessage(ctx, callReq)
		callDone <- raw
	}()

	select {
	case <-sseStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SSE request to start")
	}

	if err := unit.Stop("mcpm close", true); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if st := unit.Snapshot().Status; st != "idle" {
		t.Fatalf("expected idle after Stop, got %s", st)
	}

	select {
	case <-sseCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight SSE connection was not canceled on Stop")
	}

	select {
	case raw := <-callDone:
		var msg RPCMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			t.Fatalf("unmarshal canceled response: %v", err)
		}
		if msg.Error == nil {
			t.Fatalf("expected RPC error after Stop, got result: %s", string(raw))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("HandleMessage did not return after Stop")
	}
}
