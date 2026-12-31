<a id="readme-top"></a>

<div align="center">

# bambu-mqtt-proxy

**One MQTT endpoint, camera wall, and MCP server for every Bambu Lab printer on your LAN.**

A small, stateless Go proxy that holds one always-on upstream connection per printer so any number of apps share it without hitting printer connection limits.

[![CI](https://github.com/bradsjm/bambu-mqtt-proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/bradsjm/bambu-mqtt-proxy/actions/workflows/ci.yml)
[![Docker](https://github.com/bradsjm/bambu-mqtt-proxy/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/bradsjm/bambu-mqtt-proxy/actions/workflows/docker-publish.yml)
![Platforms](https://img.shields.io/badge/platform-linux%20amd64%20%7C%20arm64-0d9488)
[![License: MIT](https://img.shields.io/badge/license-MIT-0d9488)](LICENSE)

[Features](#features) &nbsp;•&nbsp;
[How It Works](#how-it-works) &nbsp;•&nbsp;
[Quick Start](#quick-start) &nbsp;•&nbsp;
[Configuration](#configuration) &nbsp;•&nbsp;
[HTTP Endpoints](#http-endpoints) &nbsp;•&nbsp;
[MCP](#mcp-endpoint) &nbsp;•&nbsp;
[Optional Modules](#optional-modules) &nbsp;•&nbsp;
[Security](#security-notes)

</div>

<br>

![Camera wall dashboard showing multiple Bambu Lab printers with live video, temperatures, power draw, loaded filaments, and controls](docs/camwall.png)

## Features

- 🔌 **Drop-in MQTT proxy:** Apps connect to port 8883 with `bblp`, access code, and self-signed TLS; payloads forward byte-for-byte (compatible with 2025+ signed-firmware printers).
- 🔗 **No more connection limits:** Bambu printers allow only a few MQTT slots (~4 on P1/X1, 1 on A1); any number of clients share one always-on link per printer, routed by serial number.
- 📺 **Live camera wall and raw passthrough:** Multi-printer dashboard (P1/A1 native JPEG, X1/P2S/H2-series via bundled FFmpeg) plus a printer-compatible raw camera passthrough on port 6000.
- 🤖 **Built-in MCP endpoint:** `/mcp` exposes printer state, camera snapshots, activity watching, and allow-listed controls (pause, resume, emergency stop, light, speed) to AI agents.
- 🔍 **Optional build-plate and first-layer checks:** Checks fresh snapshots at print startup and after layer 1 using Cloudflare Workers AI or a custom HTTPS endpoint (fail-open, best effort).
- 🧠 **Optional Gadget AI failure detection:** Streams active-print snapshots to OctoEverywhere Gadget and pauses likely failures automatically when an API key is configured.
- 🔔 **Optional Pushover alerts and over-temperature stop:** Sends print notifications with snapshots to Pushover and can emergency-stop all printers, cut Panda Power, and alert on over-temperature limits.
- 📦 **Stateless and multi-arch:** No database or required volumes; ships `linux/amd64` and `linux/arm64` containers with `/livez`, `/readyz`, and `/status` probes.

## How It Works

Every app you point at a printer (Bambu Studio, Home Assistant, xtouch, OctoPrint plugins) normally consumes one of the printer's limited MQTT slots. `bambu-mqtt-proxy` poses as the printer: it holds **one** always-on upstream connection per printer from boot, subscribes once to `device/{serial}/report`, and requests one full state with `pushall`.

Reports fan out to every subscribed client and feed a merged per-printer state that powers the camera wall, `/mcp`, and optional modules. Outages reconnect and resubscribe automatically; late-joining clients send their own `pushall` when they need full state (P1 printers otherwise send deltas only).

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#e6f7f2', 'primaryBorderColor': '#0d9488', 'primaryTextColor': '#0f172a', 'lineColor': '#0d9488', 'edgeLabelBackground': '#e6f7f2', 'clusterBkg': '#f8fafc', 'clusterBorder': '#94a3b8'}}}%%
flowchart LR
    subgraph Clients["Downstream Clients (10+ TLS connections)"]
        C1["Bambu Studio"]
        C2["Home Assistant"]
        C3["xtouch / Plugins"]
        C4["Browser / AI Agents"]
    end

    subgraph Proxy["bambu-mqtt-proxy"]
        MQTT["MQTT Broker :8883<br/>Serial → Upstream Table"]
        CAM["Raw Camera :6000<br/>Access Code → Printer"]
        HTTP["HTTP :8080<br/>/camwall · /config · /mcp · Modules"]
    end

    subgraph Printers["Bambu Lab Fleet (1 conn each)"]
        P1["P1S :8883 / :6000"]
        P2["X1C :8883 / :322"]
    end

    C1 & C2 & C3 --> MQTT
    C3 -.-> CAM
    C4 --> HTTP
    MQTT -->|1 conn| P1 & P2
    CAM -.-> P1
    HTTP -.-> MQTT
```

## Quick Start

**Prerequisites:**

1. Enable **LAN Mode** on each printer (`Settings → Network → LAN Mode`). Current firmware also requires **Developer Mode** for control commands such as pause.
2. Note each printer's IP address and access code.

### 1. Start the Proxy

> [!TIP]
> No config file is needed to start. Run the container below, open `http://<host>:8080/config`, add your printers, and click **Save and apply**. Saving creates `/config/bambu-mqtt-proxy.yaml` and restarts the proxy with the new settings.

```sh
docker run -d --name bambu-mqtt-proxy \
  -p 8883:8883 -p 6000:6000 -p 8080:8080 \
  -v bambu-mqtt-proxy:/config \
  ghcr.io/bradsjm/bambu-mqtt-proxy:latest
```

Prefer a bind mount? Use `-v $(pwd)/config:/config`. Add `:ro` to lock the configuration (saving then fails and leaves the running settings unchanged). Mount the config **directory**, not a single file: saving replaces the file atomically, and a single-file bind mount cannot be replaced.

<details>
<summary><b>Alternative install methods</b> (YAML file, Docker Compose, build from source)</summary>

#### Docker with a Configuration File

Copy [`config.example.yaml`](config.example.yaml) to `./config/bambu-mqtt-proxy.yaml`, fill in your printers, and mount the directory:

```sh
mkdir -p config
cp config.example.yaml config/bambu-mqtt-proxy.yaml   # then fill in your printers
docker run -d --name bambu-mqtt-proxy \
  -p 8883:8883 -p 6000:6000 -p 8080:8080 \
  -v ./config:/config \
  ghcr.io/bradsjm/bambu-mqtt-proxy:latest
```

One printer entry looks like this:

```yaml
printers:
  - serial: "01P00A123456789"
    name: "Garage P1S" # optional friendly label for the camera wall; never used for routing
    address: "192.168.1.42:8883"
    tls: true
    insecure_skip_verify: true
    username: "bblp"
    password: "12345678"
```

MQTT always routes by serial, or by the optional `alias` when one is set (see [Configuration](#configuration)); `name` only decorates the camera wall.

#### Docker Compose

```sh
cp compose.example.yaml compose.yaml   # then fill in your printers
docker compose up -d
```

#### Build From Source

```sh
scripts/setup-toolchain.sh               # installs the Go version pinned by go.mod
go build -o bambu-mqtt-proxy ./cmd/bambu-mqtt-proxy
./bambu-mqtt-proxy -config bambu-mqtt-proxy.yaml
```

</details>

### 2. Point Your Apps at the Proxy

| Your App | Connect To | Username | Password |
|---|---|---|---|
| MQTT clients (Bambu Studio, Home Assistant, xtouch, OctoPrint plugins) | `<proxy-host>:8883` | `bblp` | Any configured printer's access code |
| Camera apps speaking the printer camera protocol | `<proxy-host>:6000` | `bblp` | The target printer's access code |

MQTT traffic carries the serial (or the printer's alias, when set) in its topics, so one endpoint serves every configured printer. Camera connections carry no serial: the access code selects the printer, so give each printer a unique access code (the proxy does not reject duplicates, and MQTT routing is unaffected).

## Configuration

The YAML file is the source of truth. Only two environment variables override it:

| Environment Variable | Default | Meaning |
|---|---|---|
| `BMBPX_LOG_LEVEL` | *(unset)* | Non-empty value overrides `log.level`. `info` logs client and upstream state, subscriptions, and retries; `debug` adds per-packet request routing, raw printer reports, every activity entry, and each plate-check, first-layer, AI detection, and job-preview (3MF) decision with scores, timings, and outcome. |
| `BMBPX_HTTP_PORT` | *(unset)* | Value from `0` to `65535` overrides `http.port` (shared health, camera, and MCP port); `0` means unset (`8080`). |

| Method | Best For |
|---|---|
| [`/config`](#configuration-page) web page | Adding or editing printers, aliases, Pushover, safety, and plate-check settings in a browser |
| YAML file | Full control over listeners, TLS, and optional features; see [`config.example.yaml`](config.example.yaml) |

**Per-printer `alias`:** An optional replacement serial seen only by downstream MQTT clients, so you can swap hardware without reconfiguring downstream apps. Generate an alias in advance (the `/config` page includes a **Generate** button using the model's prefix) or set `serial` to the new printer and `alias` to the old serial after a swap. Aliases allow uppercase letters and digits only and must be unique across all configured serials and aliases. Only the serial is replaced: the new printer's access code still applies, and some report payloads still carry the real serial because payloads are forwarded unchanged. Camera endpoints, `/status`, `/activity`, and MCP keep using the real serial.

<details>
<summary><b>Example YAML configuration</b></summary>

```yaml
listen:
  - port: 8883
    tls: true
    cert_file: ./certs/proxy.crt   # generated on first start if missing
    key_file: ./certs/proxy.key
auth:
  mode: printer                    # require bblp + a configured access code
printers:
  - serial: "01P00A123456789"
    address: "192.168.1.42:8883"
    tls: true
    insecure_skip_verify: true
    username: "bblp"
    password: "12345678"
  - serial: "01S00C351100139"
    name: "Garage P1S"             # optional friendly label for the camera wall; never used for routing
    model: "P1S"                   # optional; camera support is auto-detected from the serial prefix
    address: "192.168.1.42:8883"
    tls: true
    insecure_skip_verify: true
    username: "bblp"
    password: "87654321"
http:
  port: 8080                       # 0 means unset: the proxy uses 8080 and logs a warning
camera:
  enabled: true                    # false removes camera routes, the camera wall, and raw camera port 6000
mcp:
  enabled: true                    # default; set false to remove /mcp
notifications:
  enabled: false                   # optional Pushover print alerts
  provider: pushover
  pushover:
    app_token: ""                  # from pushover.net
    user_key: ""
safety:
  enabled: false                   # optional over-temperature stop; also a switch on /config
log:
  level: info
```

</details>

### Configuration Page

Open `http://<host>:8080/config` to edit the YAML file at `-config` (default `bambu-mqtt-proxy.yaml`):

- **Save and restart:** Saving validates settings, writes the file atomically (creating its directory if missing), and restarts the proxy process. MQTT clients reconnect automatically while the page waits. If saved settings fail to start (for example, a port already in use), only health and `/config` serve with the error shown. Saving rewrites the file, so YAML comments are not preserved.
- **Write-only secrets:** Access codes, Pushover tokens, and API keys are never displayed or returned by `GET /config/api`. A blank field keeps the stored value; changing a printer's address requires entering its access code again.
- **Aliases and overrides:** Offers a **Generate** button for model-prefixed aliases and marks `http.port` / `log.level` when overridden by `BMBPX_HTTP_PORT` or `BMBPX_LOG_LEVEL`.
- **Live tests and switches:** Includes **Send test notification** (without saving), **Test plate check** (dry run across online cameras), and the **Safety** over-temperature switch.

## HTTP Endpoints

To try the pilot, open `/wall-next` with cameras enabled. **Commands affect real printers.** Use **Wall settings** to set panel size, live streams, and snapshot interval. Use `/wall-next?kiosk=1` to hide the toolbar. Return to `/camwall` at any time. The pilot stores its own display preferences in the browser.

To try the controls without sending commands, use the [offline simulator](docs/wall-architecture.md#phase-3-prove-the-frontend-without-a-printer).

Health, camera, and MCP endpoints share one always-on HTTP listener (port `8080` by default). When `camera.enabled: false`, only health, `/config`, activity, and MCP (unless disabled) are served.

| Endpoint | Purpose |
|---|---|
| `/` | Redirects to `/config` in setup mode or when cameras are off, otherwise to `/camwall` |
| `/livez`, `/readyz` | `200 ok` once serving (printer state deliberately excluded so clients stay connected while printers recover) |
| `/status` | JSON `{"status":"ok","upstreams":{"<serial>":true\|false}}` plus `detection` and `platecheck` sections when active |
| `/camwall` | Multi-printer camera wall dashboard |
| `/wall-next` | Pilot wall with live printer controls; select a camera to open Focus |
| `/camera/status` | Per-printer display state (no credentials), polled every second; includes 20 newest activity entries and `activity_total` |
| `/camera/{serial}/snapshot` | Single JPEG frame (P1/A1 native; X1/P2S/H2-series converted server-side with FFmpeg) |
| `/camera/{serial}/stream` | Live multipart MJPEG stream (same model support as snapshot) |
| `/camera/{serial}/preview` | Archived plate render of the running print, fetched once per job over FTPS |
| `/activity`, `/activity/{serial}` | Up to 50 recent in-memory per-printer events (cleared on restart); problem entries carry a Bambu reference `url` |
| `/control/{serial}` | Printer control: `POST {"action":"light\|pause\|resume\|speed\|stop"}` |
| `POST /platecheck/snapshots` | Plate-check startup dry run used by `/config`: checks one fresh snapshot per online camera in parallel and streams NDJSON (`start`, `result`, `done`); sends no printer command |
| `/config`, `/config/api` | Browser configuration page and JSON API (`GET` omits secrets; `PUT` saves and restarts) |
| `/mcp` | Model Context Protocol endpoint (disable with `mcp.enabled: false`) |
| `/favicon.ico`, `/apple-touch-icon.png` | Browser-tab, bookmark, and home-screen icons |

### Camera Wall

Open `http://<host>:8080/camwall` for a responsive grid of live camera tiles, print progress, temperatures, loaded filaments, job end status, and official Bambu problem messages.

- **Fleet chips and focus:** Top-bar chips count and filter printers by state, including **needs attention** (failed prints, serious alerts, plate-check warnings, and AI warnings/pause attempts). Click any camera to focus full-width; drag the grip (or use arrow keys when focused) to reorder.
- **Stream budget:** Focused cameras and active prints hold live MJPEG streams (up to 4 visible, connected printers by default on HTTP/1; 1–16 configurable on HTTP/2 or HTTP/3). Idle visible tiles refresh snapshots; background tabs and disconnected printers hold no camera connection.
- **URL parameters:** `?kiosk=1` hides the top bar and requests a Screen Wake Lock (HTTPS or `localhost` only); `?maxLive=` and `?interval=` override stored browser settings. All layout and display settings stay in browser local storage.

<details>
<summary><b>Camera wall controls, details drawer, HMS catalog, and liveness</b></summary>

- **Controls (`POST /control/{serial}`):** Each tile provides labelled controls for pause/resume, chamber light, speed profile, and emergency stop. Request body:

  ```json
  {"action": "light|pause|resume|speed|stop", "on": true, "profile": "silent|standard|sport|ludicrous"}
  ```

  `on` is required for `light`; `profile` is required for `speed`. Responses: `200` `{"serial":"...","action":"...","sent":true}`; `400` invalid body, unknown action, missing `on`, or bad profile; `404` unknown printer; `502` command could not be sent; `503` printer disconnected. Errors return `{"error":"..."}`. There is no authentication and the API does not ask for confirmation (`stop` sends immediately; the wall UI asks once). Buttons show progress until the printer reports the effect, alerting if it takes longer than 15 seconds.
- **Tiles and ended prints:** Each tile shows color-coded state, progress, remaining time, temperatures, module readings, and loaded filament. Ended prints show whether they finished, failed, or were cancelled and when (prints ended before proxy startup show the latest possible time, or `Ended` if the printer no longer reports a result). Build-plate check, over-temperature stop, and AI alerts join the printer problem banner.
- **Details drawer:** Opens sliced job facts, the AMS drawing, print checks, printer facts, constituent error descriptions with individual Bambu reference links, and the recent activity log (up to 50 in-memory entries per printer with `Look up` links).
- **Settings dialog:** Sets live-stream cap (1–4, or 1–16 on HTTP/2 or HTTP/3), snapshot interval (2–60 s), tile size, open-all-details toggle, and keep-screen-awake.
- **State and liveness:** Polls `/camera/status` every second while visible. Liveness follows upstream MQTT connection state (`freshness.fresh`), so a connected printer stays live through report gaps (`freshness.last_report_age_seconds` is diagnostic only).
- **HMS catalog:** Downloads official English per-model messages from `e.bambulab.com` using the printer's real serial prefix (not its alias) and optionally caches them in an `hms/` directory beside the YAML file. Download failures keep cached messages (or retry after 1 minute); cache write failures keep messages in memory so no writable volume is required. Screen and health codes with the same module prefix share a problem banner as a presentation heuristic.
- **Privacy:** Camera and wall endpoints are unauthenticated by design; state endpoints never include credentials.

</details>

<details>
<summary><b>Supported camera models, RTSPS/FFmpeg, and raw passthrough (port 6000)</b></summary>

Camera capture is automatic from the serial prefix (an explicit `model` field overrides inference; unknown serials return `404` and unsupported models return `422` without opening a socket):

| Model | Serial Prefix | Web Transport |
|---|---|---|
| P1P | `01P` | Native chamber JPEG protocol |
| P1S | `01S` | Native chamber JPEG protocol |
| A1 MINI | `030` | Native chamber JPEG protocol |
| A1 | `039` | Native chamber JPEG protocol |
| X1 | `00W` | RTSPS, converted server-side with FFmpeg |
| X1C | `00M` | RTSPS, converted server-side with FFmpeg |
| X1E | `03W` | RTSPS, converted server-side with FFmpeg |
| P2S | `22E` | RTSPS, converted server-side with FFmpeg |
| H2S | `093` | RTSPS, converted server-side with FFmpeg |
| H2D | `094` | RTSPS, converted server-side with FFmpeg |

- **RTSPS models:** Pulls `rtsps://<printer>:322/streaming/live/1` with `bblp` and access code, converting to JPEG frames at a fixed low rate. H2-series firmware may require **Settings → LAN Mode Liveview** enabled. Docker images bundle FFmpeg; native installs need `ffmpeg` on `PATH` (without it, RTSPS tiles show `"camera unavailable: FFmpeg is not installed"`, one startup warning logs, and P1/A1 cameras keep working).
- **Chamber temperature:** Displayed only for models with a physical chamber sensor (X1/X2/P2/H2 classes); P1 and A1 omit it even if reports include `chamber_temper`.
- **Raw camera passthrough (port 6000):** TLS listener speaking the printer's native 80-byte `bblp` + access-code protocol and forwarding JPEG frames unchanged. Serves P1/A1 chamber-protocol models only (not X1/P2S/H2-series). Starts with the camera feature; port or certificate errors fail startup. The access code routes connections to the matching printer (see [Point Your Apps at the Proxy](#2-point-your-apps-at-the-proxy)).

</details>

## MCP Endpoint

Enabled by default at `/mcp` (disable with `mcp.enabled: false`). Implements MCP protocol `2026-07-28` over Streamable HTTP with tools only (no resources, subscriptions, revisions, or cursors). Control tools go through the same allow-listed command service as the camera wall and never expose printer credentials.

| Category | Tools |
|---|---|
| **Core read-only** | `list_printers`, `get_printer_state`, `get_camera_snapshot`, `watch_printer` (long-polls activity log using `after_id`) |
| **Core control** | `pause_print`, `resume_print`, `stop_print` (immediate emergency stop, no confirmation), `set_chamber_light`, `set_speed_profile` |
| **Module tools** *(when enabled)* | `set_ai_monitoring` (Gadget AI detection, requires cameras), `get_job_preview` (archived plate preview) |

`get_printer_state` and `watch_printer` include `state.modules.<name>` for every running module: for example `state.modules.jobpreview` (archived job preview), `state.modules.pandabreath` (`link`, fresh `chamber_c`, `trend`, and signed `rate_c_per_min`), and `state.modules.pandapwr` (`link` and fresh `power_w` in watts; Panda Power has no MCP tool).

## Optional Modules

Every capability below is off until configured in YAML or on `/config`.

| Module | What It Does | Requires | External Uploads |
|---|---|---|---|
| **Build-Plate Check** | Checks the plate at print startup (`stop` if occupied) and after layer 1 (`pause` on defects) | Camera + Cloudflare Workers AI or custom HTTPS endpoint | Startup and layer-1 JPEGs |
| **Gadget AI Detection** | Monitors active prints on P1/A1 cameras and pauses likely failures | Camera + OctoEverywhere Gadget API key | Active-print JPEGs |
| **Pushover Notifications** | Sends print completions, failures, problem alerts, and snapshots to Pushover | Pushover app token and user key | Event metadata + snapshots |
| **Over-Temperature Safety Stop** | Stops all printers, switches Panda Power off, and sends a Pushover emergency alert at thermal limits | Pushover credentials (even if notifications are off) | Emergency alert text |

<details>
<summary><b>Build-plate check and first-layer check (details, thresholds, and Cloudflare allowance)</b></summary>

Configure in the `platecheck` section or on `/config`. Set `provider` (`cloudflare`, default, or `custom`). Cloudflare needs `account_id` (32 hex chars), `api_key`, and `model` (`clef` or `clef-flash`). Custom needs `endpoint` (full HTTPS URL accepting the same request/response format), `api_key`, and any `model`. Set `stop_confidence` (0.50–0.99 in 0.01 steps, default `0.50`) and `min_clarity` (0.50–0.99 in 0.01 steps, default `0.70`). The nested `first_layer` section runs whenever `platecheck` is on (`first_layer.enabled: false` disables it alone; `first_layer.pause_confidence` defaults to `0.70`, range 0.50–0.99). Without an explicit `enabled`, the check runs when the provider target and key are set. Keys are write-only on `/config` and are never sent to a different account or endpoint.

#### Startup Check (Two Passes)

For each new print job, Pass 1 runs at `PREPARE` (or `RUNNING` layer 0), when the bed may still be lowered. Pass 2 (`Plate check after homing`) runs at `RUNNING` layer 0 after the printer reports stage (`stg_cur`) 13 or 14 during the job (bed leveling stage 1 is not a trigger because leveling is optional). Each pass waits for a fresh camera frame, may turn the chamber light on, uploads that JPEG, and decides:

| Outcome | Condition | Result |
|---|---|---|
| **Stop** | image clarity ≥ `min_clarity` **and** `occupied` > `stop_confidence` | Sends one `stop` and logs it (a stop sent during `PREPARE` repeats once at `RUNNING`). |
| **Image unclear** | image clarity < `min_clarity` (blocked view, dark chamber, bad angle) | Occupied score ignored; print continues and result is recorded. |
| **Clear** | image clarity ≥ `min_clarity` **and** `occupied` ≤ `stop_confidence` | Print continues. |

Raise `stop_confidence` to avoid false stops; lower it to catch more objects. Lower `min_clarity` when images score low but occupied scores are accurate; raise it to avoid acting on poor images. The startup check never pauses or resumes prints, and every error, timeout, or missing camera fails open. A print already underway at proxy startup is never stopped (`Proxy started after this print began`). Skip and failure entries use plain-English reasons (for example, `Plate check skipped, printer offline, no stop sent, continuing print`). Each new job clears the previous job's findings.

#### First-Layer Check

Uses the same provider, credential, and model. When the layer count rises from ≤ 1 to ≥ 2 while running, the proxy uploads two fresh original JPEGs taken at least 2 seconds apart in one request and evaluates five questions:

| Question | Effect |
|---|---|
| Are visible printed areas in focus and lit well enough (clarity ≥ `min_clarity`)? | Below threshold, no pause or pass is possible; visible findings can still warn. Partial toolhead occlusion alone does not lower clarity. |
| Is the filament tangled? | Pause-capable. |
| Is a part visibly detached? | Pause-capable. |
| Is there a nozzle blob at millimeter scale? | Pause-capable. |
| Is the layer incomplete or material missing? | Warning only. |

With sufficient clarity, any pause-capable score strictly above `pause_confidence` sends one `pause` (no second pause, never resumes). Otherwise, any defect score above `0.5` warns, and no such defect passes. Below `min_clarity`, scores above `0.5` can warn but never pause, and no defect score above `0.5` is recorded as inconclusive. Scores cover visible areas only. After a low-clarity result at layer 2, the proxy runs one retry on the first running layer-2 report at least 15 seconds later (cancelled by pause, finish, or layer 3; replaces the first result only if it completes). Errors, timeouts, and missing cameras fail open. Each job runs at most one first-layer check plus that retry.

#### Debug Frame Saving

With `log.level: debug`, both checks save captured JPEGs to `$TMPDIR/bambu-mqtt-proxy/platecheck/` (`/tmp/...` in Docker) and log `image_files` paths (carrying serial, capture time, `startup`/`homing`/`layer1`, image number, clarity percent or `none`, and frame sequence). Files are not auto-deleted; inspect with `docker cp` or a mounted volume and remove when done.

#### Cloudflare Free Allowance

Cloudflare Workers AI grants 10,000 free neurons per day (reset 00:00 UTC, roughly $0.11/day at list price). With both phases on, one print uploads three frames in two requests (one startup image and one two-image first-layer request, which uses more input tokens than a single-image request):

| Model | Free Input Tokens / Day | Single-Image Requests / Day (~500 tokens each) |
|---|---|---|
| `clef` | ~458,000 | ~900 |
| `clef-flash` | ~1.22 million | ~2,400 |

See [Workers AI pricing](https://developers.cloudflare.com/workers-ai/platform/pricing/) for current rates. Dry runs via **Test plate check** on `/config` count against the same allowance.

#### Caveats and Testing

This is a best-effort advisory check, not a collision interlock: slicers talk to the printer directly, so motion may already be underway when `stop` arrives, and corner chamber cameras can miss defects occluded by the toolhead or part. Thresholds are unverified model calibration. Stop requests, first-layer warnings, and first-layer pause attempts (including failed or unconfirmed ones) go to the activity log and Pushover (when enabled); passes, confirmed pauses, and skips stay in the activity log. The camera wall's **Print checks** panel displays both **Before printing** and **After layer 1**. Use **Test plate check** on `/config` to test the key and inspect scores for all online cameras without saving or sending commands.

</details>

<details>
<summary><b>Gadget AI print-failure detection (consent, eligibility, allowance, and limits)</b></summary>

Configure in the `detection` section or on `/config` with `enabled` and `api_key` from [OctoEverywhere Gadget API](https://octoeverywhere.com/gadgetapi) ([API docs](https://docs.octoeverywhere.com/ai-failure-detection-apis/overview/)). Keys never leave the server (config file is written with owner-only permissions; blank value keeps the stored key). Without an explicit `enabled`, detection follows key presence; `enabled: false` turns it off even with a key, and `enabled: true` without a key fails validation.

While a print runs on a supported printer, the proxy uploads snapshots at the service-directed pace and receives a quality score (1–10) plus warning/pause recommendations:

- **Status:** Per-printer `detection` object on `/camera/status` and `/status` with `state` (`starting`, `idle`, `monitoring`, `attention`, `paused`, `degraded`, `unsupported`, `blocked`, or `disabled`). Wall text `awaiting printer reports` (`awaiting_reports`) means waiting for printer data, not a timer.
- **Pausing:** A pause recommendation sends one LAN `pause` command (at most once per recommendation; never retries or resumes).
- **Per-printer toggle:** Each camera wall tile includes an AI control to toggle detection for that printer.
- **Consent and privacy:** Enabling detection opts in to uploading camera snapshots to OctoEverywhere and automatic pausing. Leave the key unset to keep all images local.
- **Eligibility:** Covers P1/A1 chamber-protocol models (`P1P`, `P1S`, `A1`, `A1MINI`) while actively printing and connected. Requires `camera.enabled: true` (if cameras are off with a key set, every printer reports `blocked`).
- **Allowance:** Enforced by OctoEverywhere. Each account includes 90,000 free calls per monthly billing period (~500 print hours at 20 s cadence; ~125 hours at 5 s), shared across all instances using that key. Accounts default to **Free Usage Only**.
- **Failures and limits:** Transient network/server/rate-limit errors degrade detection and retry at the service-directed pace without affecting printing or cameras (logged as `AI inspection interrupted, <reason>` and `AI inspection recovered`). Invalid/disabled keys, billing failures, IP restrictions, or exhausted allowances suspend detection until restart (account errors suspend all printers). Monitoring is advisory; pausing requires LAN control support (Developer Mode on 2025+ firmware). State is in-memory and clears on restart.

</details>

<details>
<summary><b>Pushover notifications (triggers, grouping, and privacy)</b></summary>

Enable in the `notifications` YAML block or on `/config` to alert one [Pushover](https://pushover.net/) account:

- **What notifies:** Print finish, failure, cancellation, or early stop; error/warning printer problems; AI detection warnings and pause attempts (including failed/unconfirmed); build-plate startup stops; first-layer warnings, pause attempts (including failed/unconfirmed), and first-layer completion; and pauses with an active error/warning problem. Starts, resumes, reconnects, resolved/info problems, and routine plate-check entries (passes, confirmed pauses, skips) do not notify.
- **What arrives:** Events within 2 seconds batch into one message per printer (titled with printer name or serial) containing event summaries, running file name, active error/warning codes with official catalog messages, and a camera snapshot when available.
- **Setup:** Create a Pushover application for `app_token`, enter `app_token` and `user_key` on `/config`, save, and click **Send test notification**.
- **Delivery and privacy:** Best-effort single attempt with no retry queue or persistence (a restart may repeat one active problem). Enabling notifications sends print metadata and camera frames to Pushover's servers; leave disabled to stay local.

</details>

<details>
<summary><b>Over-temperature safety stop (thermal limits, actions, and re-arming)</b></summary>

Turn on **Safety** on `/config` (or set `safety.enabled: true`) as a best-effort backup to the printer's own thermal protection. Requires Pushover `app_token` and `user_key` in `notifications`, even when ordinary notifications are off.

- **What trips:** Checks every connected printer once per second. Any nozzle, bed, or chamber reading at or above the model's limit trips (chamber uses the printer's sensor, or the latest Panda Breath reading on models without one):

  | Model | Nozzle | Bed | Chamber |
  |---|---|---|---|
  | A1 mini | 320 °C | 95 °C | 80 °C |
  | A1, P1P, P1S | 320 °C | 115 °C | 80 °C |
  | X1, X1C, P2S | 320 °C | 125 °C | 80 °C |
  | X1E | 340 °C | 135 °C | 80 °C |
  | H2D, H2D Pro, H2S, H2C, X2D, and unknown models | 370 °C | 135 °C | 80 °C |

- **What happens:** Sends one `stop` command to **every** printer, one Panda Power switch-off (`POST /set power=0`) to the tripping printer if `panda_pwr` is configured, and one Pushover emergency alert repeating every 30 seconds for up to an hour until acknowledged (listing any stop or power-off that failed). Each action is a single attempt with no retry or confirmation.
- **Re-arming and limits:** Responds once per episode and re-arms once all readings drop below limits. Cannot act if a printer stops reporting, and a fire that does not raise these temperatures goes unseen. Keep a smoke detector.

</details>

## Breaking Changes

> [!WARNING]
> Review these changes before upgrading an existing deployment or MCP client.

- **MCP:** The `bambu://printers/{serial}/state` resource, subscriptions, `watch_printer` modes (`attention`, `progress`), revisions, and cursors are removed. The endpoint serves tools only; `watch_printer` takes `after_id`.
- **Config:** The `behavior` section is removed (old keys load and are ignored). `http.port: 0` no longer disables HTTP; it means unset (`8080`, with a warning).
- **HTTP:** `/camera/events` is removed. Poll `/camera/status` instead.

## Security Notes

> [!IMPORTANT]
> Intended for trusted home LANs. Camera endpoints, `/mcp`, `/config`, and `/control/{serial}` are unauthenticated by design, and `stop` / `stop_print` send an immediate emergency stop without login. Heater and temperature commands are never exposed, and cross-site browser requests are rejected.

- **Container and config file:** Runs as a non-root user. `bambu-mqtt-proxy.yaml` contains printer access codes and any configured Pushover, plate-check, or OctoEverywhere keys (written with owner-only permissions). Protect the file and never commit it.
- **TLS:** Certificates are unverified on both hops, matching Bambu's LAN protocol.
- **Narrowing the surface:** Set `mcp.enabled: false` to disable `/mcp`, or mount the config directory read-only (`:ro`) to block `/config` writes. `/config/api` never returns access codes or API keys, and never sends a stored secret to a different host or endpoint.
- **Raw camera (port 6000):** Authenticates with `bblp` plus a configured printer access code, which also selects the printer.
- **External API keys:** Share OctoEverywhere Gadget keys with caution, as they authorize external snapshot uploads and automatic pauses against a shared account quota.

## Development

```sh
go test -race -p 1 ./...      # unit + fake-printer integration suite
go build ./cmd/bambu-mqtt-proxy
docker buildx build --platform linux/amd64,linux/arm64 -t bambu-mqtt-proxy .
```

**Releases:** Release Please automates releases from commit subjects on `main`, including squash-merged pull request titles. Use `fix:` for patch releases (Renovate uses `fix(deps):`), `feat:` for minor releases, and `feat!:` or a `BREAKING CHANGE:` footer for major releases. Use `docs:` or `chore:` when a change should not trigger a release. After the required `test` and `docker` checks pass, the release pull request auto-merges, updates `CHANGELOG.md`, and creates GitHub release `vX.Y.Z`. The Docker workflow publishes tag `X.Y.Z` for each release and `latest` from `main`.

<details>
<summary><b>Capturing printer-report replay fixtures (<code>tools/capturereports</code>)</b></summary>

Extract replay fixtures from proxy container logs:

```sh
docker logs bambu-mqtt-proxy 2>&1 | go run ./tools/capturereports -serial <serial> -out internal/printer/testdata/live_<serial>_<yyyymmdd>
```

Keeps `printer report received` lines for that serial, starts a new segment at each `mochi mqtt server started` line, and writes one `<prefix>_<n>.jsonl` file per non-empty segment (`t_ms`, connection `gen`, `payload` per line), which `go test -race -run Replay ./internal/printer/` replays.

</details>

## License

[MIT](LICENSE)

<div align="center">

<a href="#readme-top">↑ Back to top</a>

</div>
