#!/bin/zsh

# Build the broker binaries and install a LaunchAgent for auto-start on login.
set -euo pipefail

launch_agent_path="$HOME/Library/LaunchAgents/com.local.xcode-mcp-broker.plist"
broker_path="$(pwd)/xcode-mcp-broker"

go build -o xcode-mcp-broker broker.go
go build -o xcode-mcp-shim shim.go

sed "s|/path/to/xcode-mcp-broker|$broker_path|" broker.plist > "$launch_agent_path"

launchctl unload "$launch_agent_path" 2>/dev/null || true
launchctl load "$launch_agent_path"
launchctl start com.local.xcode-mcp-broker
