package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

type rawFrame struct {
	raw     []byte
	body    []byte
	headers []string
	mode    frameMode
}

type frameMode int

const (
	frameModeContentLength frameMode = iota
	frameModeJSONLine
)

type frameReadError struct {
	stage         string
	headers       []string
	contentLength int
	bodyRead      int
	err           error
}

func (e *frameReadError) Error() string {
	return fmt.Sprintf(
		"frame read failed at %s: headers=%q content_length=%d body_read=%d err=%v",
		e.stage,
		e.headers,
		e.contentLength,
		e.bodyRead,
		e.err,
	)
}

func (e *frameReadError) Unwrap() error {
	return e.err
}

type framedMessage struct {
	frame rawFrame
	msg   rpcMessage
}

type client struct {
	conn net.Conn
	mu   sync.Mutex
}

type Broker struct {
	socketPath string
	cmdParts   []string

	mu       sync.Mutex
	listener net.Listener

	upstreamCmd    *exec.Cmd
	upstreamStdin  io.WriteCloser
	upstreamStdout io.ReadCloser
	upstreamWrite  sync.Mutex
	upstreamStart  sync.Mutex

	clients       map[*client]struct{}
	primaryClient *client

	// Requests initiated by local clients and waiting for an upstream response.
	pending map[string]*client
	// Requests initiated by upstream and waiting for a client response.
	serverPending map[string]*client

	initInFlight             bool
	initDone                 chan struct{}
	initRequestID            string
	initResponseTemplateRaw  []byte
	initResponseTemplateMode frameMode
	initializedUpstream      bool

	shuttingDown bool
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newBroker() *Broker {
	socketPath := envOr("XCODE_MCP_SOCKET", "/tmp/xcode-mcp.sock")
	cmdStr := envOr("XCODE_MCPBRIDGE_CMD", "xcrun mcpbridge")
	return &Broker{
		socketPath:    socketPath,
		cmdParts:      strings.Fields(cmdStr),
		clients:       make(map[*client]struct{}),
		pending:       make(map[string]*client),
		serverPending: make(map[string]*client),
	}
}

func (b *Broker) logf(format string, args ...any) {
	log.Printf("[xcode-mcp-broker] "+format, args...)
}

func (b *Broker) logFrameHeaders(source string, frame *rawFrame) {
	b.logf("%s frame mode=%s headers=%q", source, frame.mode, frame.headers)
}

func (m frameMode) String() string {
	switch m {
	case frameModeJSONLine:
		return "json-line"
	default:
		return "content-length"
	}
}

func readFrame(r *bufio.Reader) (*rawFrame, error) {
	firstLine, err := r.ReadString('\n')
	if err != nil {
		return nil, &frameReadError{
			stage:         "headers",
			contentLength: -1,
			err:           err,
		}
	}

	trimmedFirst := strings.TrimRight(firstLine, "\r\n")
	if trimmedFirst != "" && (strings.HasPrefix(trimmedFirst, "{") || strings.HasPrefix(trimmedFirst, "[")) {
		body := []byte(trimmedFirst)
		raw := []byte(firstLine)
		return &rawFrame{
			raw:  raw,
			body: body,
			mode: frameModeJSONLine,
		}, nil
	}

	contentLength := -1
	var headers []string
	var rawHeader strings.Builder
	line := firstLine

	for {
		rawHeader.WriteString(line)

		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			break
		}
		headers = append(headers, trimmed)

		parts := strings.SplitN(trimmed, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("malformed header: %q", trimmed)
		}

		if strings.EqualFold(strings.TrimSpace(parts[0]), "Content-Length") {
			n, err := strconv.Atoi(strings.TrimSpace(parts[1]))
			if err != nil {
				return nil, fmt.Errorf("invalid Content-Length %q: %w", strings.TrimSpace(parts[1]), err)
			}
			contentLength = n
		}

		line, err = r.ReadString('\n')
		if err != nil {
			return nil, &frameReadError{
				stage:         "headers",
				headers:       append([]string(nil), headers...),
				contentLength: contentLength,
				err:           err,
			}
		}
	}

	if contentLength < 0 {
		return nil, fmt.Errorf("missing Content-Length")
	}

	body := make([]byte, contentLength)
	n, err := io.ReadFull(r, body)
	if err != nil {
		return nil, &frameReadError{
			stage:         "body",
			headers:       append([]string(nil), headers...),
			contentLength: contentLength,
			bodyRead:      n,
			err:           err,
		}
	}

	raw := make([]byte, 0, rawHeader.Len()+len(body))
	raw = append(raw, rawHeader.String()...)
	raw = append(raw, body...)

	bodyCopy := make([]byte, len(body))
	copy(bodyCopy, body)

	return &rawFrame{
		raw:     raw,
		body:    bodyCopy,
		headers: headers,
		mode:    frameModeContentLength,
	}, nil
}

func writeFrame(w io.Writer, body []byte) error {
	if _, err := fmt.Fprintf(w, "Content-Length: %d\r\n\r\n", len(body)); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

func writeRawFrame(w io.Writer, raw []byte) error {
	_, err := w.Write(raw)
	return err
}

func encodeFrame(body []byte, mode frameMode) []byte {
	switch mode {
	case frameModeJSONLine:
		raw := make([]byte, 0, len(body)+1)
		raw = append(raw, body...)
		raw = append(raw, '\n')
		return raw
	default:
		return []byte(fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(body), body))
	}
}

func cloneRaw(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	dup := make([]byte, len(raw))
	copy(dup, raw)
	return dup
}

func cloneMessage(msg *rpcMessage) *rpcMessage {
	if msg == nil {
		return nil
	}
	return &rpcMessage{
		JSONRPC: msg.JSONRPC,
		ID:      cloneRaw(msg.ID),
		Method:  msg.Method,
		Params:  cloneRaw(msg.Params),
		Result:  cloneRaw(msg.Result),
		Error:   cloneRaw(msg.Error),
	}
}

func parseFramedMessage(frame *rawFrame) (*framedMessage, error) {
	var msg rpcMessage
	if err := json.Unmarshal(frame.body, &msg); err != nil {
		return nil, err
	}

	rawCopy := make([]byte, len(frame.raw))
	copy(rawCopy, frame.raw)
	bodyCopy := make([]byte, len(frame.body))
	copy(bodyCopy, frame.body)
	headersCopy := append([]string(nil), frame.headers...)
	return &framedMessage{
		frame: rawFrame{
			raw:     rawCopy,
			body:    bodyCopy,
			headers: headersCopy,
			mode:    frame.mode,
		},
		msg: msg,
	}, nil
}

func replaceMessageID(body []byte, id json.RawMessage) ([]byte, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	if id == nil {
		delete(payload, "id")
	} else {
		payload["id"] = cloneRaw(id)
	}

	return json.Marshal(payload)
}

func marshalMessage(msg *rpcMessage) ([]byte, error) {
	return json.Marshal(msg)
}

func (c *client) writeBody(body []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return writeFrame(c.conn, body)
}

func (c *client) writeRaw(raw []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return writeRawFrame(c.conn, raw)
}

func (c *client) writeMessage(msg *rpcMessage) error {
	body, err := marshalMessage(msg)
	if err != nil {
		return err
	}
	return c.writeBody(body)
}

func (b *Broker) writeUpstreamBody(body []byte) error {
	b.upstreamWrite.Lock()
	defer b.upstreamWrite.Unlock()
	return writeFrame(b.upstreamStdin, body)
}

func (b *Broker) writeUpstreamRaw(raw []byte) error {
	b.upstreamWrite.Lock()
	defer b.upstreamWrite.Unlock()
	return writeRawFrame(b.upstreamStdin, raw)
}

func (b *Broker) writeUpstreamMessage(msg *rpcMessage) error {
	body, err := marshalMessage(msg)
	if err != nil {
		return err
	}
	return b.writeUpstreamBody(body)
}

func (b *Broker) startUpstream() error {
	if len(b.cmdParts) == 0 {
		return fmt.Errorf("empty XCODE_MCPBRIDGE_CMD")
	}

	cmd := exec.Command(b.cmdParts[0], b.cmdParts[1:]...)
	cmd.Stderr = os.Stderr

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return fmt.Errorf("stdout pipe: %w", err)
	}

	b.logf("starting upstream: %s", strings.Join(b.cmdParts, " "))
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return fmt.Errorf("start upstream: %w", err)
	}

	b.upstreamCmd = cmd
	b.upstreamStdin = stdin
	b.upstreamStdout = stdout

	go b.readUpstream()
	return nil
}

func (b *Broker) ensureUpstream() error {
	b.upstreamStart.Lock()
	defer b.upstreamStart.Unlock()

	b.mu.Lock()
	ready := b.upstreamStdin != nil && b.upstreamStdout != nil
	shuttingDown := b.shuttingDown
	b.mu.Unlock()

	if shuttingDown {
		return fmt.Errorf("broker shutting down")
	}
	if ready {
		return nil
	}

	return b.startUpstream()
}

func (b *Broker) stopUpstream() {
	if b.upstreamStdin != nil {
		_ = b.upstreamStdin.Close()
		b.upstreamStdin = nil
	}
	if b.upstreamStdout != nil {
		_ = b.upstreamStdout.Close()
		b.upstreamStdout = nil
	}
	if b.upstreamCmd != nil && b.upstreamCmd.Process != nil {
		_ = b.upstreamCmd.Process.Signal(syscall.SIGTERM)
		_, _ = b.upstreamCmd.Process.Wait()
		b.upstreamCmd = nil
	}
}

func (b *Broker) cleanupSocket() {
	_ = os.Remove(b.socketPath)
}

func (b *Broker) currentPrimaryLocked() *client {
	if b.primaryClient != nil {
		if _, ok := b.clients[b.primaryClient]; ok {
			return b.primaryClient
		}
		b.primaryClient = nil
	}

	for c := range b.clients {
		b.primaryClient = c
		return c
	}

	return nil
}

func (b *Broker) markClientActiveLocked(c *client) {
	if c == nil {
		return
	}
	if _, ok := b.clients[c]; ok {
		b.primaryClient = c
	}
}

func (b *Broker) removeClient(c *client) {
	b.mu.Lock()
	delete(b.clients, c)
	if b.primaryClient == c {
		b.primaryClient = nil
	}
	for id, owner := range b.pending {
		if owner == c {
			delete(b.pending, id)
		}
	}
	for id, owner := range b.serverPending {
		if owner == c {
			delete(b.serverPending, id)
		}
	}
	b.mu.Unlock()

	b.logf("client disconnected")
	_ = c.conn.Close()
}

func (b *Broker) failInitialize() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.initInFlight {
		close(b.initDone)
	}
	b.initInFlight = false
	b.initRequestID = ""
}

func (b *Broker) shutdown() {
	b.mu.Lock()
	if b.shuttingDown {
		b.mu.Unlock()
		return
	}
	b.shuttingDown = true

	l := b.listener
	clients := make([]*client, 0, len(b.clients))
	for c := range b.clients {
		clients = append(clients, c)
	}
	b.mu.Unlock()

	if l != nil {
		_ = l.Close()
	}
	for _, c := range clients {
		_ = c.conn.Close()
	}

	b.stopUpstream()
	b.cleanupSocket()
}

func (b *Broker) handleUpstreamResponse(frame *framedMessage) bool {
	key := string(frame.msg.ID)

	b.mu.Lock()
	if b.initInFlight && key == b.initRequestID {
		templateBody, err := replaceMessageID(frame.frame.body, nil)
		if err != nil {
			b.mu.Unlock()
			b.logf("failed to cache initialize response: %v", err)
			b.failInitialize()
			return true
		}
		b.initResponseTemplateRaw = templateBody
		b.initResponseTemplateMode = frame.frame.mode
		close(b.initDone)
		b.initInFlight = false
		b.initRequestID = ""
		b.mu.Unlock()
		return true
	}

	owner, ok := b.pending[key]
	if ok {
		delete(b.pending, key)
	}
	b.mu.Unlock()

	if !ok {
		b.logf("dropping upstream response with unknown id %s", key)
		return true
	}

	if err := owner.writeRaw(frame.frame.raw); err != nil {
		b.logf("failed to write upstream response to client: %v", err)
		b.removeClient(owner)
	}
	return true
}

func (b *Broker) handleUpstreamRequest(frame *framedMessage) {
	b.mu.Lock()
	target := b.currentPrimaryLocked()
	if target != nil {
		b.serverPending[string(frame.msg.ID)] = target
	}
	b.mu.Unlock()

	if target == nil {
		b.logf("dropping upstream request %s: no connected client", frame.msg.Method)
		return
	}

	if err := target.writeRaw(frame.frame.raw); err != nil {
		b.logf("failed to write upstream request to client: %v", err)
		b.removeClient(target)
	}
}

func (b *Broker) broadcast(raw []byte) {
	b.mu.Lock()
	clients := make([]*client, 0, len(b.clients))
	for c := range b.clients {
		clients = append(clients, c)
	}
	b.mu.Unlock()

	for _, c := range clients {
		if err := c.writeRaw(raw); err != nil {
			b.logf("failed to broadcast upstream message: %v", err)
			b.removeClient(c)
		}
	}
}

func (b *Broker) readUpstream() {
	reader := bufio.NewReader(b.upstreamStdout)

	for {
		frame, err := readFrame(reader)
		if err != nil {
			b.mu.Lock()
			shuttingDown := b.shuttingDown
			b.mu.Unlock()
			if !shuttingDown {
				b.logf("upstream read failed: %v", err)
				b.failInitialize()
				b.shutdown()
			}
			return
		}
		b.logFrameHeaders("upstream", frame)

		msg, err := parseFramedMessage(frame)
		if err != nil {
			b.logf("dropping malformed upstream message: %v", err)
			continue
		}

		switch {
		case msg.msg.Method == "" && msg.msg.ID != nil:
			if b.handleUpstreamResponse(msg) {
				continue
			}
		case msg.msg.Method != "" && msg.msg.ID != nil:
			b.handleUpstreamRequest(msg)
		default:
			b.broadcast(msg.frame.raw)
		}
	}
}

func (b *Broker) handleInitialize(c *client, frame *framedMessage) error {
	for {
		b.mu.Lock()
		if b.initResponseTemplateRaw != nil {
			templateBody := cloneRaw(b.initResponseTemplateRaw)
			b.markClientActiveLocked(c)
			b.mu.Unlock()

			respBody, err := replaceMessageID(templateBody, frame.msg.ID)
			if err != nil {
				return err
			}
			return c.writeRaw(encodeFrame(respBody, frame.frame.mode))
		}

		if b.initInFlight {
			wait := b.initDone
			b.mu.Unlock()
			<-wait
			continue
		}
		b.mu.Unlock()

		if err := b.ensureUpstream(); err != nil {
			return err
		}

		b.mu.Lock()
		if b.initResponseTemplateRaw != nil {
			templateBody := cloneRaw(b.initResponseTemplateRaw)
			b.markClientActiveLocked(c)
			b.mu.Unlock()

			respBody, err := replaceMessageID(templateBody, frame.msg.ID)
			if err != nil {
				return err
			}
			return c.writeRaw(encodeFrame(respBody, frame.frame.mode))
		}

		if b.initInFlight {
			wait := b.initDone
			b.mu.Unlock()
			<-wait
			continue
		}

		b.initInFlight = true
		b.initDone = make(chan struct{})
		b.initRequestID = string(frame.msg.ID)
		b.markClientActiveLocked(c)
		wait := b.initDone
		b.mu.Unlock()

		b.logf("forwarding initialize for shared session")
		if err := b.writeUpstreamRaw(frame.frame.raw); err != nil {
			b.failInitialize()
			return err
		}

		<-wait
	}
}

func (b *Broker) forwardRequest(c *client, frame *framedMessage) error {
	if err := b.ensureUpstream(); err != nil {
		return err
	}

	key := string(frame.msg.ID)

	b.mu.Lock()
	if _, exists := b.pending[key]; exists || (b.initInFlight && key == b.initRequestID) {
		b.mu.Unlock()
		body, err := marshalMessage(&rpcMessage{
			JSONRPC: frame.msg.JSONRPC,
			ID:      cloneRaw(frame.msg.ID),
			Error:   json.RawMessage(`{"code":-32001,"message":"request id already pending in shared session"}`),
		})
		if err != nil {
			return err
		}
		return c.writeRaw(encodeFrame(body, frame.frame.mode))
	}
	b.pending[key] = c
	b.markClientActiveLocked(c)
	b.mu.Unlock()

	if err := b.writeUpstreamRaw(frame.frame.raw); err != nil {
		b.mu.Lock()
		delete(b.pending, key)
		b.mu.Unlock()
		return err
	}

	return nil
}

func (b *Broker) forwardClientResponse(c *client, frame *framedMessage) error {
	if err := b.ensureUpstream(); err != nil {
		return err
	}

	key := string(frame.msg.ID)

	b.mu.Lock()
	owner, ok := b.serverPending[key]
	if ok {
		delete(b.serverPending, key)
	}
	b.mu.Unlock()

	if !ok {
		b.logf("dropping unexpected client response id %s", key)
		return nil
	}
	if owner != c {
		b.logf("dropping client response id %s from non-owner", key)
		return nil
	}

	return b.writeUpstreamRaw(frame.frame.raw)
}

func (b *Broker) forwardNotification(c *client, frame *framedMessage) error {
	b.mu.Lock()
	b.markClientActiveLocked(c)
	switch frame.msg.Method {
	case "notifications/initialized":
		if b.initializedUpstream {
			b.mu.Unlock()
			return nil
		}
		b.initializedUpstream = true
	}
	b.mu.Unlock()

	if err := b.ensureUpstream(); err != nil {
		return err
	}
	return b.writeUpstreamRaw(frame.frame.raw)
}

func (b *Broker) serveClient(c *client) {
	defer b.removeClient(c)

	reader := bufio.NewReader(c.conn)
	for {
		frame, err := readFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) || isPartialFrameError(err) {
				b.logf("client read failed: %v", err)
			}
			return
		}
		b.logFrameHeaders("client", frame)

		msg, err := parseFramedMessage(frame)
		if err != nil {
			b.logf("dropping malformed client message: %v", err)
			return
		}

		switch {
		case msg.msg.Method == "initialize" && msg.msg.ID != nil:
			if err := b.handleInitialize(c, msg); err != nil {
				b.logf("initialize failed: %v", err)
				return
			}
		case msg.msg.Method == "" && msg.msg.ID != nil:
			if err := b.forwardClientResponse(c, msg); err != nil {
				b.logf("forward client response failed: %v", err)
				return
			}
		case msg.msg.Method != "" && msg.msg.ID == nil:
			if err := b.forwardNotification(c, msg); err != nil {
				b.logf("forward notification failed: %v", err)
				return
			}
		case msg.msg.Method != "" && msg.msg.ID != nil:
			if err := b.forwardRequest(c, msg); err != nil {
				b.logf("forward request failed: %v", err)
				return
			}
		default:
			b.logf("dropping unexpected client message")
		}
	}
}

func isPartialFrameError(err error) bool {
	var frameErr *frameReadError
	if !errors.As(err, &frameErr) {
		return false
	}
	return len(frameErr.headers) > 0 || frameErr.bodyRead > 0 || frameErr.contentLength >= 0
}

func (b *Broker) run() error {
	if err := os.MkdirAll(filepath.Dir(b.socketPath), 0o755); err != nil {
		return fmt.Errorf("mkdir socket dir: %w", err)
	}

	b.cleanupSocket()

	if err := b.startUpstream(); err != nil {
		return err
	}

	l, err := net.Listen("unix", b.socketPath)
	if err != nil {
		b.stopUpstream()
		return fmt.Errorf("listen unix socket: %w", err)
	}
	b.listener = l

	if err := os.Chmod(b.socketPath, 0o600); err != nil {
		_ = l.Close()
		b.stopUpstream()
		b.cleanupSocket()
		return fmt.Errorf("chmod socket: %w", err)
	}

	b.logf("listening on %s", b.socketPath)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		b.logf("received signal %s", sig)
		b.shutdown()
	}()

	for {
		conn, err := l.Accept()
		if err != nil {
			b.mu.Lock()
			shuttingDown := b.shuttingDown
			b.mu.Unlock()
			if shuttingDown {
				return nil
			}
			return fmt.Errorf("accept: %w", err)
		}

		c := &client{conn: conn}

		b.mu.Lock()
		if b.shuttingDown {
			b.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		b.clients[c] = struct{}{}
		clientCount := len(b.clients)
		b.mu.Unlock()

		b.logf("client connected (%d active)", clientCount)
		go b.serveClient(c)
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	b := newBroker()
	if err := b.run(); err != nil {
		log.Fatalf("[xcode-mcp-broker] fatal: %v", err)
	}
}
