package core

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var errHTTPSessionExpired = errors.New("MCP HTTP セッションが失効しました")

func effectiveHost(u *url.URL) string {
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}
	if port == "" {
		return host
	}
	return net.JoinHostPort(host, port)
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && effectiveHost(a) == effectiveHost(b)
}

func newHTTPClient() *http.Client {
	return &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 && !sameOrigin(via[0].URL, req.URL) {
				return fmt.Errorf("クロスオリジンへのリダイレクトは許可されていません: %s -> %s", via[0].URL.Host, req.URL.Host)
			}
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			return nil
		},
	}
}

func (bp *backendProc) getSessionID() string {
	bp.sessionMu.Lock()
	defer bp.sessionMu.Unlock()
	return bp.sessionID
}

func (bp *backendProc) setSessionID(id string) {
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	bp.sessionMu.Lock()
	bp.sessionID = id
	bp.sessionMu.Unlock()
}

func (bp *backendProc) getProtocolVer() string {
	bp.sessionMu.Lock()
	defer bp.sessionMu.Unlock()
	return bp.protocolVer
}

func (bp *backendProc) setProtocolVer(ver string) {
	ver = strings.TrimSpace(ver)
	if ver == "" {
		return
	}
	bp.sessionMu.Lock()
	bp.protocolVer = ver
	bp.sessionMu.Unlock()
}

func (bp *backendProc) invalidateHTTPSession(err error) {
	bp.sessionMu.Lock()
	bp.sessionID = ""
	bp.protocolVer = ""
	bp.sessionMu.Unlock()
	bp.markExited(err)
	if bp.unit != nil {
		bp.unit.onHTTPSessionExpired(bp)
	}
}

func (bp *backendProc) logHTTPf(format string, args ...any) {
	bp.procMu.Lock()
	lf := bp.logFile
	bp.procMu.Unlock()
	if lf != nil {
		_, _ = fmt.Fprintf(lf, format+"\n", args...)
	}
}

func (bp *backendProc) cancelHTTPRequests() {
	bp.procMu.Lock()
	cancel := bp.httpCancel
	bp.procMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (bp *backendProc) withHTTPContext(ctx context.Context) (context.Context, context.CancelFunc) {
	bp.procMu.Lock()
	hctx := bp.httpCtx
	bp.procMu.Unlock()
	if hctx == nil {
		return ctx, func() {}
	}
	reqCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(hctx, cancel)
	return reqCtx, func() {
		stop()
		cancel()
	}
}

func (bp *backendProc) newHTTPRequest(ctx context.Context, method string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, bp.httpURL, body)
	if err != nil {
		return nil, err
	}
	for k, v := range bp.httpHeaders {
		req.Header.Set(k, v)
	}
	if sid := bp.getSessionID(); sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}
	if pv := bp.getProtocolVer(); pv != "" {
		req.Header.Set("MCP-Protocol-Version", pv)
	}
	return req, nil
}

func (bp *backendProc) sendHTTPRaw(line []byte) error {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	baseCtx, cancelTimeout := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelTimeout()
	ctx, cancel := bp.withHTTPContext(baseCtx)
	defer cancel()

	req, err := bp.newHTTPRequest(ctx, http.MethodPost, bytes.NewReader(trimmed))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	sentSID := bp.getSessionID()
	resp, err := bp.httpClient.Do(req)
	if err != nil {
		bp.logHTTPf("[HTTP POST error] %v", err)
		return err
	}
	defer resp.Body.Close()

	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		bp.setSessionID(sid)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		errMsg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		bp.logHTTPf("[HTTP POST failed] %s", errMsg)
		if resp.StatusCode == http.StatusNotFound && sentSID != "" {
			expErr := fmt.Errorf("%w: %s", errHTTPSessionExpired, errMsg)
			bp.invalidateHTTPSession(expErr)
			return expErr
		}
		return errors.New(errMsg)
	}

	_, _, err = bp.consumeHTTPResponse(resp, 0, false)
	return err
}

func (bp *backendProc) callHTTP(ctx context.Context, method string, params json.RawMessage) (RPCMessage, error) {
	select {
	case <-bp.exited:
		return RPCMessage{}, errors.New("MCP セッションは既に終了しています")
	default:
	}

	reqCtx, cancelReq := bp.withHTTPContext(ctx)
	defer cancelReq()

	seqID := bp.seq.Add(1)
	idBytes, _ := json.Marshal(seqID)
	reqMsg := RPCMessage{
		JSONRPC: "2.0",
		ID:      idBytes,
		Method:  method,
		Params:  params,
	}
	raw, err := json.Marshal(reqMsg)
	if err != nil {
		return RPCMessage{}, err
	}

	req, err := bp.newHTTPRequest(reqCtx, http.MethodPost, bytes.NewReader(raw))
	if err != nil {
		return RPCMessage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	sentSID := bp.getSessionID()
	resp, err := bp.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil && !bp.isStopping() {
			cancelParams, _ := json.Marshal(map[string]any{"requestId": seqID})
			cancelNotif, _ := json.Marshal(RPCMessage{
				JSONRPC: "2.0",
				Method:  "notifications/cancelled",
				Params:  cancelParams,
			})
			go func() {
				_ = bp.sendHTTPRaw(cancelNotif)
			}()
		}
		bp.logHTTPf("[HTTP %s error] %v", method, err)
		return RPCMessage{}, err
	}
	defer resp.Body.Close()

	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		bp.setSessionID(sid)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		errMsg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		bp.logHTTPf("[HTTP %s failed] %s", method, errMsg)
		if resp.StatusCode == http.StatusNotFound && sentSID != "" {
			expErr := fmt.Errorf("%w: %s", errHTTPSessionExpired, errMsg)
			bp.invalidateHTTPSession(expErr)
			return RPCMessage{}, expErr
		}
		return RPCMessage{}, errors.New(errMsg)
	}

	rpcResp, found, err := bp.consumeHTTPResponse(resp, seqID, true)
	if err != nil {
		return RPCMessage{}, err
	}
	if !found {
		return RPCMessage{}, fmt.Errorf("HTTP 応答に ID=%d の JSON-RPC レスポンスが含まれていません", seqID)
	}
	return rpcResp, nil
}

func (bp *backendProc) consumeHTTPResponse(resp *http.Response, targetID uint64, expectResp bool) (RPCMessage, bool, error) {
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "text/event-stream") {
		return bp.consumeSSEResponse(resp.Body, targetID, expectResp)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return RPCMessage{}, false, err
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return RPCMessage{}, false, nil
	}

	if trimmed[0] == '[' {
		var msgs []json.RawMessage
		if err := json.Unmarshal(trimmed, &msgs); err != nil {
			return RPCMessage{}, false, err
		}
		var matched RPCMessage
		found := false
		for _, raw := range msgs {
			msg, ok := bp.processInboundHTTPPayload(raw, targetID, expectResp)
			if ok && !found {
				matched = msg
				found = true
			}
		}
		return matched, found, nil
	}

	msg, ok := bp.processInboundHTTPPayload(trimmed, targetID, expectResp)
	return msg, ok, nil
}

func (bp *backendProc) consumeSSEResponse(r io.Reader, targetID uint64, expectResp bool) (RPCMessage, bool, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	var dataLines []string
	var matched RPCMessage
	found := false

	flushEvent := func() bool {
		if len(dataLines) == 0 {
			return false
		}
		payload := strings.TrimSpace(strings.Join(dataLines, "\n"))
		dataLines = dataLines[:0]
		if payload == "" {
			return false
		}
		msg, ok := bp.processInboundHTTPPayload([]byte(payload), targetID, expectResp)
		if ok && !found {
			matched = msg
			found = true
			return true
		}
		return false
	}

	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if flushEvent() && expectResp {
					return matched, true, nil
				}
			} else if strings.HasPrefix(line, ":") {
				// SSE comment
			} else if val, ok := strings.CutPrefix(line, "data:"); ok {
				val = strings.TrimPrefix(val, " ")
				dataLines = append(dataLines, val)
			}
		}
		if err != nil {
			if flushEvent() && expectResp {
				return matched, true, nil
			}
			if errors.Is(err, io.EOF) {
				return matched, found, nil
			}
			return matched, found, err
		}
	}
}

func (bp *backendProc) processInboundHTTPPayload(raw []byte, targetID uint64, expectResp bool) (RPCMessage, bool) {
	var msg RPCMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		bp.logHTTPf("[HTTP invalid JSON] %s", string(raw))
		return RPCMessage{}, false
	}
	if expectResp && msg.IsResponse() {
		var seqID uint64
		if err := json.Unmarshal(msg.ID, &seqID); err == nil && seqID == targetID {
			return msg, true
		}
	}
	if bp.unit != nil {
		bp.unit.handleBackendLine(bp, raw)
	}
	return RPCMessage{}, false
}

func (bp *backendProc) closeHTTPSession() {
	sid := bp.getSessionID()
	if sid == "" || bp.httpClient == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := bp.newHTTPRequest(ctx, http.MethodDelete, nil)
	if err != nil {
		return
	}
	resp, err := bp.httpClient.Do(req)
	if err != nil {
		bp.logHTTPf("[HTTP DELETE session] %v", err)
		return
	}
	_ = resp.Body.Close()
}
