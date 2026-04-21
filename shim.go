package main

import (
	"io"
	"log"
	"net"
	"os"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	log.SetFlags(0)

	socketPath := envOr("XCODE_MCP_SOCKET", "/tmp/xcode-mcp.sock")

	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		log.Fatalf("[xcode-mcp-stdio-shim] connect %s: %v", socketPath, err)
	}
	defer conn.Close()

	done := make(chan struct{}, 2)

	// stdin -> socket
	go func() {
		_, _ = io.Copy(conn, os.Stdin)
		if uc, ok := conn.(*net.UnixConn); ok {
			_ = uc.CloseWrite()
		}
		done <- struct{}{}
	}()

	// socket -> stdout
	go func() {
		_, _ = io.Copy(os.Stdout, conn)
		done <- struct{}{}
	}()

	<-done
}