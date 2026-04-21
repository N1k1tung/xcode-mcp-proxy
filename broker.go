package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

type Broker struct {
	socketPath string
	cmdParts   []string

	mu       sync.Mutex
	listener net.Listener

	leasedConn net.Conn

	upstreamCmd    *exec.Cmd
	upstreamStdin  io.WriteCloser
	upstreamStdout io.ReadCloser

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
		socketPath: socketPath,
		cmdParts:   strings.Fields(cmdStr),
	}
}

func (b *Broker) logf(format string, args ...any) {
	log.Printf("[xcode-mcp-broker] "+format, args...)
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
	return nil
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

func (b *Broker) restartUpstream() error {
	b.stopUpstream()
	return b.startUpstream()
}

func (b *Broker) releaseLeaseAndReset() {
	b.mu.Lock()
	conn := b.leasedConn
	b.leasedConn = nil
	b.mu.Unlock()

	if conn != nil {
		b.logf("releasing client lease")
		_ = conn.Close()
	}

	b.logf("resetting upstream for next client")
	if err := b.restartUpstream(); err != nil && !b.shuttingDown {
		b.logf("failed to restart upstream: %v", err)
	}
}

func (b *Broker) serveClient(conn net.Conn) {
	b.logf("client lease granted")

	// Mark lease.
	b.mu.Lock()
	if b.leasedConn != nil || b.shuttingDown {
		b.mu.Unlock()
		_, _ = conn.Write([]byte("xcode-mcp-broker busy\n"))
		_ = conn.Close()
		return
	}
	b.leasedConn = conn
	upstreamStdout := b.upstreamStdout
	upstreamStdin := b.upstreamStdin
	b.mu.Unlock()

	if upstreamStdout == nil || upstreamStdin == nil {
		_, _ = conn.Write([]byte("xcode-mcp-broker upstream unavailable\n"))
		_ = conn.Close()
		b.mu.Lock()
		if b.leasedConn == conn {
			b.leasedConn = nil
		}
		b.mu.Unlock()
		return
	}

	done := make(chan struct{}, 2)

	// client -> upstream
	go func() {
		_, _ = io.Copy(upstreamStdin, conn)
		done <- struct{}{}
	}()

	// upstream -> client
	go func() {
		_, _ = io.Copy(conn, upstreamStdout)
		done <- struct{}{}
	}()

	<-done
	b.releaseLeaseAndReset()
}

func (b *Broker) cleanupSocket() {
	_ = os.Remove(b.socketPath)
}

func (b *Broker) shutdown() {
	b.mu.Lock()
	if b.shuttingDown {
		b.mu.Unlock()
		return
	}
	b.shuttingDown = true
	l := b.listener
	conn := b.leasedConn
	b.leasedConn = nil
	b.mu.Unlock()

	if l != nil {
		_ = l.Close()
	}
	if conn != nil {
		_ = conn.Close()
	}

	b.stopUpstream()
	b.cleanupSocket()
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

		b.mu.Lock()
		busy := b.leasedConn != nil || b.shuttingDown
		b.mu.Unlock()

		if busy {
			b.logf("rejecting connection: upstream leased")
			_, _ = conn.Write([]byte("xcode-mcp-broker busy\n"))
			_ = conn.Close()
			continue
		}

		go b.serveClient(conn)
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	b := newBroker()
	if err := b.run(); err != nil {
		log.Fatalf("[xcode-mcp-broker] fatal: %v", err)
	}
}