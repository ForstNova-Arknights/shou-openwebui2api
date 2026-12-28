package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

type mockUpstream struct {
	mu          sync.Mutex
	logins      int
	lastUser    string
	lastPass    string
	modelsCalls int
	chatCalls   int
	newChats    int
	force401    int

	// webSessions tracks tokens that completed the Socket.IO "user-join"
	// handshake; the real upstream rejects chat requests without one.
	webSessions map[string]bool
}

func newMockUpstream() *mockUpstream {
	return &mockUpstream{webSessions: map[string]bool{}}
}

// mockWebHeadersOK mirrors the upstream gateway rule: regular users must send
// the token cookie plus a same-origin marker on every API request.
func mockWebHeadersOK(r *http.Request, tok string) bool {
	if tok == "" || r.Header.Get("Cookie") != "token="+tok {
		return false
	}
	return r.Header.Get("Origin") != "" || r.Header.Get("Referer") != "" || r.Header.Get("Sec-Fetch-Site") == "same-origin"
}

func (m *mockUpstream) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ws/socket.io/" && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			m.serveWS(w, r)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/auths/ldap" && r.Method == http.MethodPost:
			var body struct {
				User     string `json:"user"`
				Password string `json:"password"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			m.logins++
			m.lastUser, m.lastPass = body.User, body.Password
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"token":"valid-token"}`)
		case r.URL.Path == "/api/models":
			m.modelsCalls++
			tok := bearerToken(r.Header.Get("Authorization"))
			if (m.force401 > 0 && m.modelsCalls == m.force401) || tok != "valid-token" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"detail":"unauthorized"}`)
				return
			}
			if !mockWebHeadersOK(r, tok) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"detail":"普通用户仅限通过平台网页使用，请刷新页面或重新登录。"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `[{"id":"DeepSeek-V3.1","name":"DeepSeek-V3.1"}]`)
		case r.URL.Path == "/api/v1/chats/new":
			m.newChats++
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"chat-123"}`)
		case r.URL.Path == "/api/chat/completions":
			m.chatCalls++
			body, _ := io.ReadAll(r.Body)
			tok := bearerToken(r.Header.Get("Authorization"))
			if !mockWebHeadersOK(r, tok) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"detail":"普通用户仅限通过平台网页使用，请刷新页面或重新登录。"}`)
				return
			}
			if !m.webSessions[tok] {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"detail":"网页会话已断开，请刷新页面后重试。"}`)
				return
			}
			if strings.Contains(string(body), `"chat_id"`) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"detail":"chat_id must not be sent"}`)
				return
			}
			var req struct {
				Stream *bool `json:"stream"`
			}
			_ = json.Unmarshal(body, &req)
			if req.Stream != nil && !*req.Stream {
				// The real upstream answers stream:false with plain JSON using
				// `message.reasoning`; the proxy must not depend on that shape.
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"chatcmpl-up","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"Hello world","reasoning":"thinking "},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning\":\"thinking \"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":2,\"total_tokens\":4}}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

// serveWS is a tiny Engine.IO/Socket.IO-over-WebSocket server used by the mock
// upstream: it answers the Engine.IO handshake, accepts the namespace connect
// with the token and marks the token as having an active web session once the
// client emits "user-join".
func (m *mockUpstream) serveWS(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Origin") == "" || r.Header.Get("Sec-WebSocket-Key") == "" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	_, _ = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", wsAccept(r.Header.Get("Sec-WebSocket-Key")))
	if err := rw.Flush(); err != nil {
		return
	}
	if err := wsServerWrite(conn, `0{"sid":"mock","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`); err != nil {
		return
	}
	token := ""
	joined := false
	defer func() {
		if joined {
			m.mu.Lock()
			delete(m.webSessions, token)
			m.mu.Unlock()
		}
	}()
	for {
		op, payload, err := wsServerRead(rw.Reader)
		if err != nil || op == 0x8 {
			return
		}
		if op != 0x1 {
			continue
		}
		msg := string(payload)
		switch {
		case strings.HasPrefix(msg, "40"):
			var auth struct {
				Token string `json:"token"`
			}
			_ = json.Unmarshal([]byte(msg[2:]), &auth)
			token = auth.Token
			if err := wsServerWrite(conn, `40{"sid":"mock-socket"}`); err != nil {
				return
			}
		case strings.HasPrefix(msg, "42") && strings.Contains(msg, `"user-join"`):
			m.mu.Lock()
			m.webSessions[token] = true
			m.mu.Unlock()
			joined = true
		}
	}
}

func wsServerWrite(conn net.Conn, text string) error {
	payload := []byte(text)
	var header []byte
	switch {
	case len(payload) < 126:
		header = []byte{0x81, byte(len(payload))}
	case len(payload) < 65536:
		header = []byte{0x81, 126, byte(len(payload) >> 8), byte(len(payload))}
	default:
		header = make([]byte, 10)
		header[0], header[1] = 0x81, 127
		binary.BigEndian.PutUint64(header[2:], uint64(len(payload)))
	}
	if _, err := conn.Write(header); err != nil {
		return err
	}
	_, err := conn.Write(payload)
	return err
}

func wsServerRead(r *bufio.Reader) (byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	op := h[0] & 0x0f
	masked := h[1]&0x80 != 0
	n := int(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		n = int(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		n = int(binary.BigEndian.Uint64(b[:]))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, nil
}

func stopAppSessions(a *app) {
	for _, acc := range a.accounts {
		acc.stopWebSession()
	}
}

func testConfig(t *testing.T, env map[string]string) config {
	t.Helper()
	for k, v := range env {
		t.Setenv(k, v)
	}
	for _, k := range []string{"UPSTREAM_BASE_URL", "LISTEN_ADDR", "ACCESS_TOKEN", "API_TOKEN", "TOKEN", "PROXY_URL", "UPSTREAM_PROXY", "HTTPS_PROXY", "HTTP_PROXY", "LDAP_USER", "USER", "LDAP_ID", "LDAP_PASSWORD", "PASSWORD", "LOGIN_TTL", "UPSTREAM_TIMEOUT", "AUTO_CREATE_CHAT"} {
		if _, ok := env[k]; !ok {
			t.Setenv(k, "")
		}
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestLoginModelsAndStream(t *testing.T) {
	mock := newMockUpstream()
	up := httptest.NewServer(mock.handler())
	defer up.Close()

	cfg := testConfig(t, map[string]string{
		"UPSTREAM_BASE_URL": up.URL,
		"LDAP_USER":         "20230001",
		"LDAP_PASSWORD":     "secret",
		"ACCESS_TOKEN":      "sk-local",
		"LOGIN_TTL":         "30m",
	})
	a, err := newApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stopAppSessions(a)
	srv := httptest.NewServer(a.routes())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-local")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var models struct {
		Object string           `json:"object"`
		Data   []map[string]any `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&models)
	resp.Body.Close()
	if models.Object != "list" || len(models.Data) != 1 || models.Data[0]["id"] != "DeepSeek-V3.1" {
		t.Fatalf("bad models: %+v", models)
	}
	if mock.logins != 1 || mock.lastUser != "20230001" || mock.lastPass != "secret" {
		t.Fatalf("unexpected login state: %+v", mock)
	}

	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"DeepSeek-V3.1","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`))
	req.Header.Set("Authorization", "Bearer sk-local")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	text := string(raw)
	for _, want := range []string{`"object":"chat.completion.chunk"`, `"content":"Hello"`, `"content":" world"`, `"finish_reason":"stop"`, `"usage":`, "data: [DONE]"} {
		if !strings.Contains(text, want) {
			t.Fatalf("stream missing %q:\n%s", want, text)
		}
	}
	if !strings.Contains(text, `"reasoning_content":"thinking "`) || strings.Contains(text, `"content":"thinking`) {
		t.Fatalf("reasoning leaked into content or missing:\n%s", text)
	}
	if mock.logins != 1 {
		t.Fatalf("expected cached token reuse, logins=%d", mock.logins)
	}
}

func TestNonStreamAnd401Relogin(t *testing.T) {
	mock := newMockUpstream()
	up := httptest.NewServer(mock.handler())
	defer up.Close()
	cfg := testConfig(t, map[string]string{
		"UPSTREAM_BASE_URL": up.URL,
		"LDAP_USER":         "u1,u2",
		"LDAP_PASSWORD":     "p1,p2",
		"LOGIN_TTL":         "30m",
	})
	a, err := newApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stopAppSessions(a)
	srv := httptest.NewServer(a.routes())
	defer srv.Close()

	body := `{"model":"DeepSeek-V3.1","messages":[{"role":"user","content":"hi"}],"stream":false}`
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Object  string `json:"object"`
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if out.Object != "chat.completion" || len(out.Choices) != 1 || out.Choices[0].Message.Content != "Hello world" {
		t.Fatalf("bad non-stream response: %+v", out)
	}
	if out.Choices[0].Message.ReasoningContent != "thinking " {
		t.Fatalf("bad reasoning_content: %+v", out.Choices[0].Message)
	}

	mock.mu.Lock()
	mock.modelsCalls = 0
	mock.force401 = 1
	mock.mu.Unlock()
	resp, err = http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected relogin success, got %d", resp.StatusCode)
	}
}

func TestProxyURLApplied(t *testing.T) {
	var seen bool
	var mu sync.Mutex
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = true
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"token":"valid-token"}`)
	}))
	defer proxy.Close()
	pu, _ := url.Parse(proxy.URL)
	cfg := testConfig(t, map[string]string{
		"UPSTREAM_BASE_URL": "http://upstream.invalid",
		"LDAP_USER":         "u",
		"LDAP_PASSWORD":     "p",
		"PROXY_URL":         pu.String(),
	})
	a, err := newApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.doLogin(context.Background(), a.accounts[0])
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := seen
	mu.Unlock()
	if !got {
		t.Fatal("proxy was not used")
	}
}
