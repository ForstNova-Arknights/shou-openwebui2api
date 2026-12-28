package main

// The upstream only accepts regular (non-admin) users on requests that look
// like they come from the official web UI: the JWT must be sent both as a
// bearer token and as the `token` cookie, the request must carry a same-origin
// marker (Origin / Referer / Sec-Fetch-Site), and a live Socket.IO "user-join"
// session must exist for that token. This file implements the minimal
// Engine.IO/Socket.IO-over-WebSocket client (RFC 6455) needed to keep such a
// session alive, using only the standard library.

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	browserUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	webReadyTimeout  = 10 * time.Second
	webJoinGrace     = 300 * time.Millisecond
	wsWriteTimeout   = 15 * time.Second
	wsReadTimeout    = 75 * time.Second
)

// setWebHeaders makes an upstream request look like it came from the official
// web client.
func (a *app) setWebHeaders(req *http.Request, token string) {
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Cookie", "token="+token)
	req.Header.Set("Origin", a.cfg.BaseURL)
	req.Header.Set("Referer", a.cfg.BaseURL+"/")
	req.Header.Set("User-Agent", browserUserAgent)
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Dest", "empty")
}

// stopWebSession cancels the background web session of an account.
func (a *account) stopWebSession() {
	a.webMu.Lock()
	cancel := a.webCancel
	a.webCancel = nil
	a.webToken = ""
	a.webReady = nil
	a.webMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// startWebSession makes sure a Socket.IO web session is running for token.
func (a *app) startWebSession(acc *account, token string) {
	acc.webMu.Lock()
	defer acc.webMu.Unlock()
	if acc.webToken == token && acc.webCancel != nil {
		return
	}
	if acc.webCancel != nil {
		acc.webCancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	acc.webToken = token
	acc.webCancel = cancel
	acc.webReady = ready
	go a.webSessionLoop(ctx, acc, token, ready)
}

// restartWebSession drops the current web session and joins again, used when
// the upstream reports that the web session is gone.
func (a *app) restartWebSession(acc *account, token string) {
	acc.webMu.Lock()
	cancel := acc.webCancel
	acc.webCancel = nil
	acc.webToken = ""
	acc.webReady = nil
	acc.webMu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.startWebSession(acc, token)
}

// waitWebReady blocks until the account's web session has joined, so chat
// requests are not rejected by the upstream with "网页会话已断开".
func (a *app) waitWebReady(ctx context.Context, acc *account, token string) {
	if acc == nil {
		return
	}
	acc.webMu.Lock()
	ch := acc.webReady
	same := acc.webToken == token
	acc.webMu.Unlock()
	if !same || ch == nil {
		return
	}
	timer := time.NewTimer(webReadyTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-ctx.Done():
	case <-timer.C:
		a.logger.Warn("web session not ready in time", "user", acc.User)
	}
}

func (a *app) socketURL() string {
	base := a.cfg.BaseURL
	switch {
	case strings.HasPrefix(base, "https://"):
		base = "wss://" + strings.TrimPrefix(base, "https://")
	case strings.HasPrefix(base, "http://"):
		base = "ws://" + strings.TrimPrefix(base, "http://")
	}
	return base + "/ws/socket.io/?EIO=4&transport=websocket"
}

// webSessionLoop keeps one Socket.IO session connected for token, reconnecting
// with exponential backoff until the context is cancelled or the token is no
// longer the account's current token.
func (a *app) webSessionLoop(ctx context.Context, acc *account, token string, ready chan struct{}) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		if acc.validToken() != token {
			return
		}
		joined, err := a.runWebSession(ctx, acc, token, ready)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			a.logger.Warn("web session disconnected", "user", acc.User, "error", err)
		}
		if joined {
			backoff = time.Second
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// runWebSession connects the WebSocket, performs the Engine.IO handshake,
// joins the default Socket.IO namespace and emits "user-join".
func (a *app) runWebSession(ctx context.Context, acc *account, token string, ready chan struct{}) (bool, error) {
	ws, err := dialWebSocket(ctx, a.cfg.ProxyURL, a.socketURL(), a.cfg.BaseURL)
	if err != nil {
		return false, err
	}
	defer ws.Close()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = ws.Close()
		case <-done:
		}
	}()

	joined := false
	for {
		msg, err := ws.ReadText()
		if err != nil {
			return joined, err
		}
		for _, pkt := range strings.Split(msg, "\x1e") {
			if pkt == "" {
				continue
			}
			switch pkt[0] {
			case '0':
				// Engine.IO OPEN: connect to the default Socket.IO namespace
				// with the JWT, exactly like the web UI does.
				tb, _ := json.Marshal(token)
				if err := ws.WriteText(`40{"token":` + string(tb) + `}`); err != nil {
					return joined, err
				}
			case '2':
				// Engine.IO PING → PONG.
				if err := ws.WriteText("3"); err != nil {
					return joined, err
				}
			case '1':
				return joined, errors.New("engine.io closed the session")
			case '4':
				if len(pkt) < 2 {
					continue
				}
				switch pkt[1] {
				case '0':
					if !joined {
						evt, _ := json.Marshal([]any{"user-join", map[string]any{"auth": map[string]string{"token": token}}})
						if err := ws.WriteText("42" + string(evt)); err != nil {
							return joined, err
						}
						// Give the upstream a moment to register the web session
						// before an HTTP request starts relying on it.
						timer := time.NewTimer(webJoinGrace)
						select {
						case <-ctx.Done():
							timer.Stop()
							return joined, ctx.Err()
						case <-timer.C:
						}
						joined = true
						a.logger.Info("web session joined", "user", acc.User)
						select {
						case <-ready:
						default:
							close(ready)
						}
					}
				case '4':
					return joined, fmt.Errorf("socket.io connect error: %s", pkt)
				}
			}
		}
	}
}

// bufferedConn lets the TLS client read bytes that were already buffered while
// reading the proxy CONNECT response.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// dialWebSocket opens a WebSocket connection to rawURL, optionally through an
// HTTP proxy (CONNECT tunnel for wss://, absolute-form request for ws://).
func dialWebSocket(ctx context.Context, proxyURL, rawURL, origin string) (*wsConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "wss" {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr := net.JoinHostPort(u.Hostname(), port)
	dialer := &net.Dialer{Timeout: 15 * time.Second}

	var conn net.Conn
	viaProxy := false
	if proxyURL != "" {
		pu, err := url.Parse(proxyURL)
		if err != nil {
			return nil, err
		}
		paddr := pu.Host
		if pu.Port() == "" {
			if pu.Scheme == "https" {
				paddr = net.JoinHostPort(pu.Hostname(), "443")
			} else {
				paddr = net.JoinHostPort(pu.Hostname(), "80")
			}
		}
		conn, err = dialer.DialContext(ctx, "tcp", paddr)
		if err != nil {
			return nil, fmt.Errorf("dial proxy: %w", err)
		}
		if u.Scheme == "wss" {
			// HTTP CONNECT tunnel, then TLS end-to-end to the upstream.
			req := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: addr}, Host: addr, Header: http.Header{}}
			if pu.User != nil {
				pw, _ := pu.User.Password()
				cred := base64.StdEncoding.EncodeToString([]byte(pu.User.Username() + ":" + pw))
				req.Header.Set("Proxy-Authorization", "Basic "+cred)
			}
			if err := req.Write(conn); err != nil {
				conn.Close()
				return nil, err
			}
			pbr := bufio.NewReader(conn)
			resp, err := http.ReadResponse(pbr, req)
			if err != nil {
				conn.Close()
				return nil, fmt.Errorf("proxy CONNECT: %w", err)
			}
			if resp.StatusCode != http.StatusOK {
				conn.Close()
				return nil, fmt.Errorf("proxy CONNECT HTTP %d", resp.StatusCode)
			}
			if pbr.Buffered() > 0 {
				conn = &bufferedConn{Conn: conn, r: pbr}
			}
		} else {
			viaProxy = true
		}
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
	}

	if u.Scheme == "wss" {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: u.Hostname(), MinVersion: tls.VersionTLS12})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, fmt.Errorf("websocket tls handshake: %w", err)
		}
		conn = tlsConn
	}
	br := bufio.NewReader(conn)

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes[:])
	req := &http.Request{
		Method: http.MethodGet,
		URL:    u,
		Host:   u.Host,
		Header: http.Header{
			"Upgrade":               {"websocket"},
			"Connection":            {"Upgrade"},
			"Sec-WebSocket-Key":     {key},
			"Sec-WebSocket-Version": {"13"},
			"Origin":                {origin},
			"User-Agent":            {browserUserAgent},
			"Accept-Language":       {"zh-CN,zh;q=0.9"},
		},
	}
	if viaProxy {
		err = req.WriteProxy(conn)
	} else {
		err = req.Write(conn)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("websocket handshake: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		conn.Close()
		return nil, fmt.Errorf("websocket handshake HTTP %d", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		conn.Close()
		return nil, errors.New("websocket handshake: missing Upgrade header")
	}
	if resp.Header.Get("Sec-WebSocket-Accept") != wsAccept(key) {
		conn.Close()
		return nil, errors.New("websocket handshake: bad Sec-WebSocket-Accept")
	}
	return &wsConn{conn: conn, br: br}, nil
}

func wsAccept(key string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// wsConn is a minimal client-side WebSocket connection: it can send masked
// text frames and read (possibly fragmented) text messages while answering
// control frames.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
}

func (c *wsConn) Close() error { return c.conn.Close() }

// WriteText sends a masked text frame. Clients must mask every frame.
func (c *wsConn) WriteText(s string) error { return c.writeFrame(0x1, []byte(s)) }

func (c *wsConn) writeFrame(opcode byte, payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	var header [14]byte
	n := 2
	header[0] = 0x80 | opcode
	switch {
	case len(payload) < 126:
		header[1] = 0x80 | byte(len(payload))
	case len(payload) < 65536:
		header[1] = 0x80 | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(len(payload)))
		n = 4
	default:
		header[1] = 0x80 | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(len(payload)))
		n = 10
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	copy(header[n:n+4], mask[:])
	n += 4
	frame := make([]byte, n+len(payload))
	copy(frame, header[:n])
	for i, b := range payload {
		frame[n+i] = b ^ mask[i%4]
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	_, err := c.conn.Write(frame)
	_ = c.conn.SetWriteDeadline(time.Time{})
	return err
}

// ReadText reads the next complete text message.
func (c *wsConn) ReadText() (string, error) {
	var buf []byte
	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		fin, op, payload, err := c.readFrame()
		if err != nil {
			return "", err
		}
		switch op {
		case 0x8:
			return "", errors.New("websocket closed by peer")
		case 0x9:
			if err := c.writeFrame(0xA, payload); err != nil {
				return "", err
			}
		case 0xA:
			// PONG, ignore.
		case 0x1, 0x2, 0x0:
			buf = append(buf, payload...)
			if fin {
				return string(buf), nil
			}
		}
	}
}

func (c *wsConn) readFrame() (bool, byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(c.br, h[:]); err != nil {
		return false, 0, nil, err
	}
	fin := h[0]&0x80 != 0
	op := h[0] & 0x0f
	masked := h[1]&0x80 != 0
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	if n > 16<<20 {
		return false, 0, nil, fmt.Errorf("websocket frame too large: %d", n)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload := make([]byte, int(n))
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}
