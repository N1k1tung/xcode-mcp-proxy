# xcode_mcp

This repo contains a simple proxy for the Xcode MCP to avoid the permission spam for every agent window/cli you launch. small helper scripts to build and install the local `xcode-mcp-broker` as a macOS LaunchAgent so it starts automatically when you log in.

## Prerequisites

The broker and shim are written in [Go](https://go.dev/dl/).

## Files

- `setup.sh` builds the broker binaries, replaces `/path/to/xcode-mcp-broker` in `broker.plist` with the current repo path, installs the plist into `~/Library/LaunchAgents`, then loads and starts the agent.
- `uninstall.sh` unloads the LaunchAgent and removes the installed plist from `~/Library/LaunchAgents`.
- `broker.plist` is the LaunchAgent template used by `setup.sh`.
- `broker.go` is holding single mcpbridge instance and sending the packets from multiple clients through it
- `shim.go` is a shim stdio interface for connecting with broker via unix socket - used instead of direct `xcrun mcpbridge`

## Usage

Make the scripts executable:

```sh
chmod +x setup.sh uninstall.sh
```

Install and start the broker on login:

```sh
./setup.sh
```

Instead of `xcrun mcpbridge` point configure your mcp to use `/path/to/xcode-mcp-shim` executable

## Notes

- You need to run `./setup.sh` from this repo directory so the plist is populated with the correct absolute path to `xcode-mcp-broker`.
- The broker logs are written to `/tmp/xcode-mcp-broker.stdout.log` and `/tmp/xcode-mcp-broker.stderr.log`. You can track them easily like so: `tail -f /tmp/xcode-mcp-broker.stderr.log`
- You can uninstall the LaunchAgent by running `./uninstall.sh`