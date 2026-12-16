# Bandwidth Sentinel

Monitors remote streaming bandwidth in Silo, caps stream bitrates by device type when thresholds are reached, and stops heavy remote streams above an emergency limit.

## Features
- **Per-device bitrate caps:** Caps mobile, tablet, or other remote streams (web browsers and TV/streaming boxes) once total remote Mbps crosses configured thresholds.
- **Emergency Brake:** Stops the largest eligible remote stream on a 60-second cadence when total remote Mbps exceeds the emergency threshold, with a configurable viewer notice.
- **Exemptions & protection:** Always excludes local streams and protects server owners, admins, and an optional VIP group.
- **Scheduled task & logging:** Runs on a 60-second scheduled task interval with per-tick summary logs and optional deduplicated Discord webhook alerts.

## Installation
1. Download the release `.zip` archive from the [Releases](https://github.com/BinsonBuzz/Bandwidth-Sentinel/releases) page.
2. In Silo, open **Admin > Plugins** and upload the `.zip` archive.

## Setup
1. Create an unscoped Admin API key in Silo and paste it under **Get Started > Silo API Key**, then save your settings.
2. Optionally set a **VIP Group ID** (and **Discord Webhook URL** if desired).
3. Configure any device Mbps thresholds / max bitrates and **Emergency Brake** threshold / **Stream Termination Notice**, save, and enable **Bandwidth Management** under **Scheduled Tasks**.

## Building from Source
This plugin compiles against the Silo Plugin SDK (`github.com/Silo-Server/silo-plugin-sdk`) mounted at `/sdk` (Go 1.26+):

    docker run --rm \
      -v "$PWD":/src \
      -v /path/to/silo-plugin-sdk:/sdk:ro \
      -w /src \
      -e CGO_ENABLED=0 \
      -e GOOS=linux \
      -e GOARCH=amd64 \
      golang:1.26-alpine \
      go build -trimpath -ldflags="-s -w" -o dist/plugin ./cmd/silo-bandwidth-sentinel

Package `dist/plugin` and `cmd/silo-bandwidth-sentinel/manifest.json` into a `.zip` archive after updating the `checksum` field in `manifest.json` to match `sha256sum dist/plugin`.
