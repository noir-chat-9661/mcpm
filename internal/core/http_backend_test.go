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
	var deleteCalled bool
	sseMode := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodDelete {
			mu.Lock()
			if r.Header.Get("Mcp-Session-Id") == "sess-123" {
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

		mu.Lock()
		seenMethods = append(seenMethods, msg.Method)
		seenSessions = append(seenSessions, r.Header.Get("Mcp-Session-Id"))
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
				"protocolVersion": DefaultProtocolVer,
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
	if _, err := os.Stat(ServerCachePath("vrcx-0")); err != nil {
		t.Fatalf("expected cache file to exist: %v", err)
	}
}
