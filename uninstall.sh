#!/bin/zsh

# Unload and remove the installed LaunchAgent.
set -euo pipefail

launch_agent_path="$HOME/Library/LaunchAgents/com.local.xcode-mcp-broker.plist"

launchctl unload "$launch_agent_path" 2>/dev/null || true
rm -f "$launch_agent_path"
