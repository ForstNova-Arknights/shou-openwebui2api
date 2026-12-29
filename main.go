package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type account struct {
	User     string
	Password string
	token    string
	expire   time.Time
	mu       sync.Mutex
	inflight *singleflight

	// webMu guards the background Socket.IO "web session" that the upstream
	// requires before it accepts chat requests from a regular user account.
	webMu     sync.Mutex
	webCancel context.CancelFunc
	webToken  string
	webReady  chan struct{}
}

type singleflight struct {
	done chan struct{}
	err  error
}

func (a *account) validToken() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.token != "" && time.Now().Before(a.expire) {
		return a.token
	}
	return ""
}

func (a *account) setToken(tok string, ttl time.Duration) {
	a.mu.Lock()
	a.token = tok
	a.expire = time.Now().Add(ttl)
	a.mu.Unlock()
}

func (a *account) clearToken() {
	a.mu.Lock()
	a.token = ""
	a.expire = time.Time{}
	a.mu.Unlock()
	a.stopWebSession()
}

type app struct {
	cfg      config
	client   *http.Client
	accounts []*account
	rr       atomic.Uint64
	logger   *slog.Logger
}

type config struct {
	BaseURL     string
	ListenAddr  string
	AccessToken string
	ProxyURL    string
	LoginTTL    time.Duration
	Timeout     time.Duration
	Users       []string
	Passwords   []string
}

func loadConfig() (config, error) {
	cfg := config{
		BaseURL:     envFirst("UPSTREAM_BASE_URL", "https://chat.shou.edu.cn"),
		ListenAddr:  envFirst("LISTEN_ADDR", ":8080"),
		AccessToken: envFirst("ACCESS_TOKEN", "API_TOKEN", "TOKEN"),
		ProxyURL:    envFirst("PROXY_URL", "UPSTREAM_PROXY", "HTTPS_PROXY", "HTTP_PROXY"),
		LoginTTL:    30 * time.Minute,
	}

	users := splitCSV(envFirst("LDAP_USER", "USER", "LDAP_ID"))
	passwords := splitCSV(envFirst("LDAP_PASSWORD", "PASSWORD"))
	if len(users) == 0 || len(passwords) == 0 {
		return cfg, errors.New("LDAP_USER and LDAP_PASSWORD must be set")
	}
	if len(users) != len(passwords) {
		return cfg, fmt.Errorf("LDAP_USER has %d entries but LDAP_PASSWORD has %d entries", len(users), len(passwords))
	}
	cfg.Users = users
	cfg.Passwords = passwords

	if ttl := os.Getenv("LOGIN_TTL"); ttl != "" {
		d, err := time.ParseDuration(ttl)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid LOGIN_TTL %q", ttl)
		}
		cfg.LoginTTL = d
	}
	if s := os.Getenv("UPSTREAM_TIMEOUT"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			return cfg, fmt.Errorf("invalid UPSTREAM_TIMEOUT %q", s)
		}
		cfg.Timeout = d
	}
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return cfg, fmt.Errorf("invalid UPSTREAM_BASE_URL %q", cfg.BaseURL)
	}
	cfg.BaseURL = strings.TrimRight(base.String(), "/")
	if cfg.ProxyURL != "" {
		if _, err := url.Parse(cfg.ProxyURL); err != nil {
			return cfg, fmt.Errorf("invalid PROXY_URL %q: %w", cfg.ProxyURL, err)
		}
	}
	return cfg, nil
}

func envFirst(names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(os.Getenv(n)); v != "" {
			return v
		}
	}
	return ""
}

func envBool(name string, def bool) bool {
	s := strings.TrimSpace(os.Getenv(name))
	if s == "" {
		return def
	}
	switch strings.ToLower(s) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return def
	}
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func newApp(cfg config) (*app, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   50,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 2 * time.Second,
	}
	if cfg.ProxyURL != "" {
		pu, err := url.Parse(cfg.ProxyURL)
		if err != nil {
			return nil, err
		}
		transport.Proxy = http.ProxyURL(pu)
	}
	a := &app{
		cfg:    cfg,
		client: &http.Client{Transport: transport, Timeout: cfg.Timeout},
		logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()})),
	}
	for i := range cfg.Users {
		a.accounts = append(a.accounts, &account{User: cfg.Users[i], Password: cfg.Passwords[i]})
	}
	return a, nil
}

func logLevel() slog.Level {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL"))) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func (a *app) nextAccount() *account {
	n := len(a.accounts)
	start := int(a.rr.Add(1)-1) % n
	for i := 0; i < n; i++ {
		acc := a.accounts[(start+i)%n]
		if acc.validToken() != "" {
			return acc
		}
	}
	return a.accounts[start]
}

func (a *account) lockedValidToken() string {
	if a.token != "" && time.Now().Before(a.expire) {
		return a.token
	}
	return ""
}

func (a *account) lockedSetToken(tok string, ttl time.Duration) {
	a.token = tok
	a.expire = time.Now().Add(ttl)
}

func (a *app) login(ctx context.Context, acc *account, force bool) (string, error) {
	if !force {
		if tok := acc.validToken(); tok != "" {
			return tok, nil
		}
	}
	acc.mu.Lock()
	if acc.inflight != nil {
		sf := acc.inflight
		acc.mu.Unlock()
		select {
		case <-sf.done:
			if sf.err != nil {
				return "", sf.err
			}
			return acc.validToken(), nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if !force {
		if tok := acc.lockedValidToken(); tok != "" {
			acc.mu.Unlock()
			return tok, nil
		}
	}
	sf := &singleflight{done: make(chan struct{})}
	acc.inflight = sf
	acc.mu.Unlock()

	tok, err := a.doLogin(ctx, acc)
	acc.mu.Lock()
	acc.inflight = nil
	if err == nil {
		acc.lockedSetToken(tok, a.cfg.LoginTTL)
	}
	sf.err = err
	close(sf.done)
	acc.mu.Unlock()
	if err != nil {
		return "", err
	}
	return tok, nil
}

func (a *app) doLogin(ctx context.Context, acc *account) (string, error) {
	body, _ := json.Marshal(map[string]string{"user": acc.User, "password": acc.Password})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.BaseURL+"/api/v1/auths/ldap", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("ldap login request: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("ldap login HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var result struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("ldap login decode: %w", err)
	}
	if strings.TrimSpace(result.Token) == "" {
		return "", fmt.Errorf("ldap login returned empty token: %s", strings.TrimSpace(string(raw)))
	}
	a.logger.Info("ldap login succeeded", "user", acc.User)
	return strings.TrimSpace(result.Token), nil
}

// ensureToken returns a valid upstream JWT, trying all accounts on login failure.
func (a *app) ensureToken(ctx context.Context, preferred *account, force bool, failed *account) (*account, string, error) {
	order := make([]*account, 0, len(a.accounts))
	if preferred != nil && preferred != failed {
		order = append(order, preferred)
	}
	for _, acc := range a.accounts {
		if acc != preferred && acc != failed {
			order = append(order, acc)
		}
	}
	if failed != nil {
		order = append(order, failed)
	}
	var lastErr error
	for _, acc := range order {
		tok, err := a.login(ctx, acc, force)
		if err == nil {
			a.startWebSession(acc, tok)
			return acc, tok, nil
		}
		acc.clearToken()
		lastErr = fmt.Errorf("account %s: %w", acc.User, err)
		a.logger.Warn("ldap login failed", "user", acc.User, "error", err)
	}
	return nil, "", lastErr
}

func (a *app) upstream(ctx context.Context, method, path string, body []byte, acc *account, token string) (*http.Response, *account, error) {
	for attempt := 0; attempt < 2*len(a.accounts)+1; attempt++ {
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, a.cfg.BaseURL+path, bodyReader)
		if err != nil {
			return nil, acc, err
		}
		a.setWebHeaders(req, token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("Accept", "application/json, text/event-stream")
		resp, err := a.client.Do(req)
		if err != nil {
			return nil, acc, err
		}
		if resp.StatusCode == http.StatusUnauthorized {
			resp.Body.Close()
			nextAcc, nextTok, err := a.ensureToken(ctx, acc, true, acc)
			if err != nil {
				return nil, acc, fmt.Errorf("upstream 401 and re-login failed: %w", err)
			}
			acc, token = nextAcc, nextTok
			a.waitWebReady(ctx, acc, token)
			continue
		}
		return resp, acc, nil
	}
	return nil, acc, errors.New("upstream kept returning 401 after re-login")
}

func (a *app) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.cfg.AccessToken != "" {
			got := bearerToken(r.Header.Get("Authorization"))
			if subtle.ConstantTimeCompare([]byte(got), []byte(a.cfg.AccessToken)) != 1 {
				writeError(w, http.StatusUnauthorized, "invalid access token")
				return
			}
		}
		next(w, r)
	}
}

func bearerToken(h string) string {
	if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "invalid_request_error",
			"code":    status,
		},
	})
}

func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *app) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	ctx := r.Context()
	acc := a.nextAccount()
	acc, tok, err := a.ensureToken(ctx, acc, false, nil)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	// The upstream rejects chat requests until the web session (Socket.IO
	// "user-join") for this token is online.
	a.waitWebReady(ctx, acc, tok)
	resp, _, err := a.upstream(ctx, http.MethodGet, "/api/models", nil, acc, tok)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		writeUpstreamError(w, resp.StatusCode, raw)
		return
	}
	ids := extractModelIDs(raw)
	created := time.Now().Unix()
	data := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		data = append(data, map[string]any{
			"id":       id,
			"object":   "model",
			"created":  created,
			"owned_by": "open-webui",
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

func extractModelIDs(raw []byte) []string {
	var list []any
	if err := json.Unmarshal(raw, &list); err == nil {
		var ids []string
		for _, item := range list {
			if m, ok := item.(map[string]any); ok {
				if id := modelID(m); id != "" {
					ids = append(ids, id)
				}
			} else if s, ok := item.(string); ok && s != "" {
				ids = append(ids, s)
			}
		}
		return ids
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err == nil {
		var ids []string
		for _, key := range []string{"data", "models", "items"} {
			if arr, ok := obj[key].([]any); ok {
				for _, item := range arr {
					if m, ok := item.(map[string]any); ok {
						if id := modelID(m); id != "" {
							ids = append(ids, id)
						}
					}
				}
				return ids
			}
		}
	}
	return nil
}

func modelID(m map[string]any) string {
	for _, k := range []string{"id", "name", "model", "model_id"} {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func writeUpstreamError(w http.ResponseWriter, status int, raw []byte) {
	var parsed map[string]any
	if json.Unmarshal(raw, &parsed) == nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_, _ = w.Write(raw)
		return
	}
	writeError(w, status, strings.TrimSpace(string(raw)))
}

type chatRequest struct {
	Model            string          `json:"model"`
	Messages         json.RawMessage `json:"messages"`
	Stream           *bool           `json:"stream"`
	StreamOptions    json.RawMessage `json:"stream_options"`
	ChatID           string          `json:"chat_id"`
	Temperature      *float64        `json:"temperature"`
	TopP             *float64        `json:"top_p"`
	MaxTokens        *int            `json:"max_tokens"`
	MaxCompletion    *int            `json:"max_completion_tokens"`
	Stop             json.RawMessage `json:"stop"`
	PresencePenalty  *float64        `json:"presence_penalty"`
	FrequencyPenalty *float64        `json:"frequency_penalty"`
	Seed             *int            `json:"seed"`
	Params           json.RawMessage `json:"params"`

	// Native function calling (OpenAI tools format) is passed through to the
	// upstream as-is; the upstream returns OpenAI-shaped tool_calls deltas.
	Tools             json.RawMessage `json:"tools"`
	ToolChoice        json.RawMessage `json:"tool_choice"`
	ParallelToolCalls *bool           `json:"parallel_tool_calls"`
	ResponseFormat    json.RawMessage `json:"response_format"`
}

func (a *app) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req chatRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if strings.TrimSpace(req.Model) == "" {
		writeError(w, http.StatusBadRequest, "model is required")
		return
	}
	if len(req.Messages) == 0 || string(req.Messages) == "null" {
		writeError(w, http.StatusBadRequest, "messages is required")
		return
	}
	stream := req.Stream == nil || *req.Stream
	includeUsage := stream && wantsUsage(req.StreamOptions)

	ctx := r.Context()
	acc := a.nextAccount()
	_, tok, err := a.ensureToken(ctx, acc, false, nil)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	// Upstream saved-chat mode streams its answer over Socket.IO and returns
	// only `null` in the HTTP response. Always use the stateless mode (no
	// chat_id); OpenAI clients send the full conversation with every request.
	// Upstream non-stream responses also use a different JSON shape
	// (`message.reasoning` instead of `reasoning_content`), so always ask
	// upstream for SSE and aggregate it ourselves when the client wants JSON.
	payload, err := buildUpstreamPayload(req, true, "")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var resp *http.Response
	for attempt := 0; attempt < 2; attempt++ {
		resp, acc, err = a.upstream(ctx, http.MethodPost, "/api/chat/completions", payload, acc, tok)
		if err != nil {
			writeError(w, http.StatusBadGateway, err.Error())
			return
		}
		if t := acc.validToken(); t != "" {
			tok = t
		}
		if resp.StatusCode != http.StatusForbidden {
			break
		}
		rawErr, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if attempt == 0 && strings.Contains(string(rawErr), "网页会话") {
			// The upstream dropped our web session; reconnect and retry once.
			a.restartWebSession(acc, tok)
			a.waitWebReady(ctx, acc, tok)
			continue
		}
		writeUpstreamError(w, http.StatusForbidden, rawErr)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		writeUpstreamError(w, resp.StatusCode, raw)
		return
	}
	if !stream {
		a.serveNonStream(w, resp.Body, req.Model)
		return
	}
	a.serveStream(w, r, resp, acc, tok, req.Model, "", includeUsage)
}

func wantsUsage(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var o struct {
		IncludeUsage bool `json:"include_usage"`
	}
	return json.Unmarshal(raw, &o) == nil && o.IncludeUsage
}

func buildUpstreamPayload(req chatRequest, stream bool, chatID string) ([]byte, error) {
	out := map[string]any{
		"model":    req.Model,
		"messages": json.RawMessage(req.Messages),
		"stream":   stream,
	}
	if chatID != "" {
		out["chat_id"] = chatID
	}
	params := map[string]any{}
	if len(req.Params) > 0 && string(req.Params) != "null" {
		var p map[string]any
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
		for k, v := range p {
			params[k] = v
		}
	}
	setF := func(k string, v *float64) {
		if v != nil {
			params[k] = *v
		}
	}
	setI := func(k string, v *int) {
		if v != nil {
			params[k] = *v
		}
	}
	setF("temperature", req.Temperature)
	setF("top_p", req.TopP)
	if req.MaxTokens != nil {
		params["max_tokens"] = *req.MaxTokens
	} else if req.MaxCompletion != nil {
		params["max_tokens"] = *req.MaxCompletion
	}
	if len(req.Stop) > 0 && string(req.Stop) != "null" {
		params["stop"] = json.RawMessage(req.Stop)
	}
	setF("presence_penalty", req.PresencePenalty)
	setF("frequency_penalty", req.FrequencyPenalty)
	setI("seed", req.Seed)
	if len(params) > 0 {
		out["params"] = params
	}
	if len(req.Tools) > 0 && string(req.Tools) != "null" {
		out["tools"] = json.RawMessage(req.Tools)
	}
	if len(req.ToolChoice) > 0 && string(req.ToolChoice) != "null" {
		out["tool_choice"] = json.RawMessage(req.ToolChoice)
	}
	if req.ParallelToolCalls != nil {
		out["parallel_tool_calls"] = *req.ParallelToolCalls
	}
	if len(req.ResponseFormat) > 0 && string(req.ResponseFormat) != "null" {
		out["response_format"] = json.RawMessage(req.ResponseFormat)
	}
	return json.Marshal(out)
}

type upstreamChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Content          string          `json:"content"`
			Reasoning        string          `json:"reasoning"`
			ReasoningContent string          `json:"reasoning_content"`
			Role             string          `json:"role"`
			ToolCalls        json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		FinishReason *string `json:"finish_reason"`
		Text         string  `json:"text"`
	} `json:"choices"`
	Usage map[string]any `json:"usage"`
	Error map[string]any `json:"error"`
}

func (c *upstreamChunk) deltaText() string {
	if len(c.Choices) == 0 {
		return ""
	}
	ch := c.Choices[0]
	if ch.Delta.Content != "" {
		return ch.Delta.Content
	}
	if ch.Delta.Reasoning != "" {
		return ch.Delta.Reasoning
	}
	if ch.Delta.ReasoningContent != "" {
		return ch.Delta.ReasoningContent
	}
	if ch.Text != "" {
		return ch.Text
	}
	return ""
}

// deltaContent returns only the visible answer text of a delta. Reasoning
// tokens are exposed separately as `reasoning_content` (DeepSeek style).
func (c *upstreamChunk) deltaContent() string {
	if len(c.Choices) == 0 {
		return ""
	}
	ch := c.Choices[0]
	if ch.Delta.Content != "" {
		return ch.Delta.Content
	}
	if ch.Text != "" {
		return ch.Text
	}
	return ""
}

func (c *upstreamChunk) deltaReasoning() string {
	if len(c.Choices) == 0 {
		return ""
	}
	ch := c.Choices[0]
	if ch.Delta.Reasoning != "" {
		return ch.Delta.Reasoning
	}
	return ch.Delta.ReasoningContent
}

// deltaToolCalls returns the raw tool_calls delta, which the upstream already
// emits in OpenAI format (index / id / type / function{name,arguments}).
func (c *upstreamChunk) deltaToolCalls() json.RawMessage {
	if len(c.Choices) == 0 {
		return nil
	}
	raw := bytes.TrimSpace(c.Choices[0].Delta.ToolCalls)
	if len(raw) == 0 || string(raw) == "null" || string(raw) == "[]" {
		return nil
	}
	return raw
}

type toolCallDelta struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func (c *upstreamChunk) toolCallDeltas() []toolCallDelta {
	raw := c.deltaToolCalls()
	if raw == nil {
		return nil
	}
	var out []toolCallDelta
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}

type toolCallAcc struct {
	id   string
	typ  string
	name strings.Builder
	args strings.Builder
}

func (c *upstreamChunk) finishReason() string {
	if len(c.Choices) == 0 {
		return ""
	}
	if c.Choices[0].FinishReason != nil {
		return *c.Choices[0].FinishReason
	}
	return ""
}

func (c *upstreamChunk) fullContent() string {
	if len(c.Choices) == 0 {
		return ""
	}
	if c.Choices[0].Message.Content != "" {
		return c.Choices[0].Message.Content
	}
	return c.deltaContent()
}

func (a *app) serveNonStream(w http.ResponseWriter, body io.Reader, model string) {
	var content strings.Builder
	var reasoning strings.Builder
	var toolCalls []*toolCallAcc
	var usage map[string]any
	finish := "stop"
	respID := "chatcmpl-" + randomHex()
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			break
		}
		var chunk upstreamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if chunk.Error != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": chunk.Error})
			return
		}
		if chunk.ID != "" {
			respID = chunk.ID
		}
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
		for _, td := range chunk.toolCallDeltas() {
			idx := td.Index
			if idx < 0 {
				idx = 0
			}
			for len(toolCalls) <= idx {
				toolCalls = append(toolCalls, &toolCallAcc{})
			}
			acc := toolCalls[idx]
			if td.ID != "" {
				acc.id = td.ID
			}
			if td.Type != "" {
				acc.typ = td.Type
			}
			acc.name.WriteString(td.Function.Name)
			acc.args.WriteString(td.Function.Arguments)
		}
		if t := chunk.deltaReasoning(); t != "" {
			reasoning.WriteString(t)
		}
		if t := chunk.fullContent(); t != "" {
			content.WriteString(t)
		}
		if fr := chunk.finishReason(); fr != "" {
			finish = fr
		}
	}
	if usage == nil {
		usage = map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
	}
	message := map[string]any{"role": "assistant", "content": content.String()}
	if reasoning.Len() > 0 {
		message["reasoning_content"] = reasoning.String()
	}
	if len(toolCalls) > 0 {
		out := make([]map[string]any, 0, len(toolCalls))
		for _, tc := range toolCalls {
			typ := tc.typ
			if typ == "" {
				typ = "function"
			}
			out = append(out, map[string]any{
				"id":   tc.id,
				"type": typ,
				"function": map[string]any{
					"name":      tc.name.String(),
					"arguments": tc.args.String(),
				},
			})
		}
		message["tool_calls"] = out
		if content.Len() == 0 {
			message["content"] = nil
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":      respID,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       message,
			"finish_reason": finish,
		}},
		"usage": usage,
	})
}

func (a *app) serveStream(w http.ResponseWriter, r *http.Request, resp *http.Response, acc *account, tok, model, chatID string, includeUsage bool) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	respID := "chatcmpl-" + randomHex()
	created := time.Now().Unix()
	finish := "stop"
	var usage map[string]any

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		<-ctx.Done()
		if r.Context().Err() != nil {
			a.cancelRun(context.Background(), acc, tok, chatID)
		}
	}()

	writeChunk := func(choice map[string]any, u map[string]any) bool {
		chunk := map[string]any{
			"id":      respID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   model,
			"choices": []map[string]any{choice},
		}
		if u != nil {
			chunk["usage"] = u
		}
		b, err := json.Marshal(chunk)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	// The role chunk is deferred until the first upstream chunk arrives so that
	// every chunk (including the role chunk) shares the upstream response id.
	roleSent := false
	sendRole := func() bool {
		if roleSent {
			return true
		}
		roleSent = true
		return writeChunk(map[string]any{
			"index":         0,
			"delta":         map[string]any{"role": "assistant", "content": ""},
			"finish_reason": nil,
		}, nil)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			break
		}
		var chunk upstreamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if chunk.Error != nil {
			b, _ := json.Marshal(map[string]any{"error": chunk.Error})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		if chunk.ID != "" {
			respID = chunk.ID
		}
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
		if !sendRole() {
			return
		}
		if think := chunk.deltaReasoning(); think != "" {
			if !writeChunk(map[string]any{
				"index":         0,
				"delta":         map[string]any{"reasoning_content": think},
				"finish_reason": nil,
			}, nil) {
				return
			}
		}
		if text := chunk.deltaContent(); text != "" {
			if !writeChunk(map[string]any{
				"index":         0,
				"delta":         map[string]any{"content": text},
				"finish_reason": nil,
			}, nil) {
				return
			}
		}
		if tc := chunk.deltaToolCalls(); tc != nil {
			if !writeChunk(map[string]any{
				"index":         0,
				"delta":         map[string]any{"tool_calls": tc},
				"finish_reason": nil,
			}, nil) {
				return
			}
		}
		if fr := chunk.finishReason(); fr != "" {
			finish = fr
		}
	}
	if !sendRole() {
		return
	}
	writeChunk(map[string]any{
		"index":         0,
		"delta":         map[string]any{},
		"finish_reason": finish,
	}, nil)
	if includeUsage {
		if usage == nil {
			usage = map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
		}
		writeUsageChunk(w, flusher, respID, created, model, usage)
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func writeUsageChunk(w http.ResponseWriter, flusher http.Flusher, id string, created int64, model string, usage map[string]any) {
	chunk := map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
		"choices": []any{},
		"usage":   usage,
	}
	b, _ := json.Marshal(chunk)
	_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
	if flusher != nil {
		flusher.Flush()
	}
}

func (a *app) cancelRun(ctx context.Context, acc *account, tok, chatID string) {
	if acc == nil || tok == "" || chatID == "" {
		return
	}
	body, _ := json.Marshal(map[string]string{"chat_id": chatID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.BaseURL+"/api/v1/chats/"+url.PathEscape(chatID)+"/runs/cancel", bytes.NewReader(body))
	if err != nil {
		return
	}
	a.setWebHeaders(req, tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err == nil {
		resp.Body.Close()
	}
}

func randomHex() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%x", b)
}

func (a *app) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", a.handleHealth)
	mux.HandleFunc("/v1/models", a.authMiddleware(a.handleModels))
	mux.HandleFunc("/models", a.authMiddleware(a.handleModels))
	mux.HandleFunc("/v1/chat/completions", a.authMiddleware(a.handleChatCompletions))
	mux.HandleFunc("/api/chat/completions", a.authMiddleware(a.handleChatCompletions))
	mux.HandleFunc("/v1/chats/", a.authMiddleware(a.handleCancelRun))
	mux.HandleFunc("/api/v1/chats/", a.authMiddleware(a.handleCancelRun))
	return mux
}

func (a *app) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	ctx := r.Context()
	acc := a.nextAccount()
	_, tok, err := a.ensureToken(ctx, acc, false, nil)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/v1")
	resp, _, err := a.upstream(ctx, r.Method, path, nil, acc, tok)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(raw)
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, "config error:", err)
		os.Exit(1)
	}
	app, err := newApp(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "init error:", err)
		os.Exit(1)
	}
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           app.routes(),
		ReadHeaderTimeout: 30 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	app.logger.Info("shou-openwebui2api listening", "addr", cfg.ListenAddr, "upstream", cfg.BaseURL, "accounts", len(cfg.Users), "proxy", cfg.ProxyURL != "", "auth", cfg.AccessToken != "")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		app.logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
