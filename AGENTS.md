# Repository Guidelines

## Project Overview

`bambu-mqtt-proxy` is a stateless Go proxy for Bambu Lab printers. Many MQTT clients connect to one downstream endpoint, and the proxy routes each printer's traffic by serial number while keeping one always-on upstream MQTT link per configured printer from boot. A shared HTTP service provides health, the camera wall, the `/config` page, and the MCP endpoint.

## Architecture & Data Flow

`cmd/bambu-mqtt-proxy/main.go` loads the YAML configuration, applies the `BMBPX_HTTP_PORT` and `BMBPX_LOG_LEVEL` overrides and defaults, validates configuration, wires services, and handles shutdown signals. `internal/printer` owns the always-on links and the merged per-printer report documents. MQTT reports flow from the per-printer links through the broker injector to downstream subscribers, and through the store to the wall, control, MCP, and modules. Client requests flow through broker ACL and routing hooks to the matching printer; payloads pass through unchanged.

- `internal/config` owns config parsing, defaults, environment overrides, and validation.
- `internal/broker` adapts the mochi MQTT server, its bridge hook, and the downstream injector. `internal/routing` resolves topic filters against configured serials and optional downstream aliases.
- `internal/printer` owns the always-on links, the merged report documents, and the print-event derivation.
- `internal/camera` owns camera capture, the wall, and endpoints. `internal/activity` owns the per-printer event log. `internal/control` is the allow-listed command path. `internal/health` and `internal/httpsrv` provide the shared HTTP service.
- `internal/module` defines the module contract. Every optional capability is a module; follow the Module Pattern section below.

Keep dependencies explicit at constructors and preserve package ownership. `run` re-executes the binary after the `/config` page saves; a startup failure serves only health and `/config` with the error.

## Module Pattern

The core is the MQTT proxy path (config, broker, routing, printer), cameras, the activity log, and the control service. The core also includes the shared HTTP listener, health, and the MCP endpoint with its core tools. The camera wall and `/config` page shells are core too. Every other capability is a module. The current modules are `notification`, `jobpreview`, `pandabreath`, `pandapwr`, `detection`, `platecheck`, and `safety`.

### Add a capability

1. Create one package `internal/<name>`. Use `<name>` as the module `Name`.
2. Give its constructor only the narrow core services that it needs:
   - the printer store (documents, `View`, `Subscribe`), the activity log, and camera frames
   - `control.Service` for user commands
   - `printer.Links` for autonomous commands through a narrow `Pause`/`Stop`/`Light`-style interface
3. Construct it in `serve` only when the capability is enabled.
4. Return its hooks from a `Module() module.Module` method. Set only the hooks that it uses.
5. Append it to the module list in `serve`. The core runs modules with cancellable contexts in list order and cancels them in reverse order.

| Hook | Use it for |
| --- | --- |
| `Name` | Stable key used by the wall, status, and MCP. |
| `Run` | Background work until cancellation. |
| `State` | Per-printer state. The core serves it as the wall tile member `<name>` and as MCP `state.modules.<name>`. |
| `Display` | Camera wall content: `Readings` in the tile's reading row, `Alerts` that need the user, or a titled `Panel` in the details. |
| `StatusValue` | The `/status` member `<name>`. |
| `Routes` | HTTP handlers. `module.Mount` protects the write routes. |
| `MCP` | MCP tools, registered with `mcp.AddTool`. |

Subscribe to `printer.Store` for report events. Keep the callback synchronous and non-blocking: queue work to `Run`, and never send printer commands from the callback. Use `Event.NewJob` to detect the start of a new print; do not derive your own rule from `gcode_state` or event kinds.

### Configuration

- Put a per-printer option in a `config.PrinterSetting` in the module package.
- Put a top-level config section in a `config.Section` in the module package.
- Register both in `cmd/bambu-mqtt-proxy/settings.go`. Core config and the `/config` page then handle them generically.

### MCP

- Put per-printer data in `State`. Do not add module fields to `internal/mcpserver` types.
- Register tools in the `MCP` hook. Use the helpers in `internal/module/mcp.go`: `ReadOnly`, `Command`, `SerialInput`, and `ToolError` with `CodeUnknownSerial` and `CodeCommandFailed`.
- Register a tool only when the module can serve it. For example, blocked detection registers no `set_ai_monitoring`.
- Check the serial first. Return `unknown_serial` for a printer that is not configured.
- Return an expected failure as typed output with `error` set and `IsError: true`. Return a nil Go error.
- Give every tool a unique name. The SDK silently replaces a tool that has the same name.

### Rules

- Modules MUST NOT publish raw MQTT or change forwarded payloads. Send user commands through `control.Service`. Send autonomous commands through the narrow printer-link interfaces.
- Keep `State`, `Display`, and tool handlers safe for concurrent use, non-blocking, and free of network work. The wall polls `/camera/status` every second, so values may change on every poll.
- Start every route pattern with an HTTP method.
- Do not add capability-specific fields, imports, or branches to core packages. If the contract cannot express a need, extend the contract generically for all modules.
- Add module markup to `web/wall/src` or `config.html` only when `Display` or `config.PrinterSetting` cannot express it. The detection AI controls and the config section forms are such cases.

### Accepted cross-module knowledge

The `notification` module maps activity kinds that other modules record (`ai_*`, `platecheck_*`, `first_layer_complete`). The `safety` module calls `notification.SendEmergency` and `pandapwr.PowerOff`. This module-to-module knowledge is accepted. Core packages hold no capability code. Keep it that way.


### Module tests

- Test module MCP tools through a real `mcp.Server` with in-memory transports. The SDK validates success outputs, not error outputs. Use `mcptest.CheckError` to validate error outputs against the tool's advertised output schema and check the JSON text fallback. See `internal/detection/mcp_test.go`.
- When a module adds or removes a tool, update `TestModuleMCPWiring` in `cmd/bambu-mqtt-proxy/preview_wiring_test.go`.

## Printer MQTT Contract

The upstream device is a printer with a bare-bones ESP32 MQTT broker, not a general-purpose messaging service.

- Use QoS 0 for every subscription and publish on both proxy hops, including the connect `pushall` and controls.
- Do not propose or add QoS 1/2 support, QoS negotiation, upgrade tracking, configurable QoS, or message replay queues.
- Each printer has one serial number and one fixed upstream subscription: `device/{serial}/report`.
- Each printer keeps one always-on link from boot. On every connect, subscribe once to the report topic, then send one `pushall`. A refused report subscription keeps the printer offline and retries the SUBSCRIBE every 10 s on the same connection.
- The proxy sends no `pushall` per downstream subscriber. Late-joining clients send their own `pushall` when they need full state.
- `Send` returns `ErrOffline` when the printer is not connected and subscribed. Commands are `Pause`, `Resume`, `Stop`, `Light`, and `Speed`.
- Preserve byte-exact payload forwarding, one upstream socket per printer, bounded reconnects, and correct shutdown. QoS 0 does not remove MQTT subscription acknowledgements or proxy-side concurrency requirements.
- Configure fake printer brokers for QoS 0 only. Verify that startup stays connected and reports reach downstream clients.
- A printer's optional `alias` replaces its serial on the downstream side only; `internal/routing` maps it, and upstream topics and payloads never change.

## Key Directories

| Path | Purpose |
| --- | --- |
| `cmd/bambu-mqtt-proxy/` | Application entry point and service wiring |
| `internal/` | Core packages (config, broker, routing, printer, camera, activity, control, HTTP, health, MCP, TLS) and one package per module (`detection`, `jobpreview`, `notification`, `pandabreath`, `pandapwr`, `platecheck`, `safety`) |
| `web/wall/` | Camera wall source, simulator, and browser tests |
| `internal/integration/` | End-to-end tests with fake printers and MQTT clients |
| `tools/capturereports` | Report replay fixture extractor (`internal/printer/testdata`) |
| `.github/workflows/` | CI checks and multi-architecture image publishing |

## Development Commands

```sh
go build -o bambu-mqtt-proxy ./cmd/bambu-mqtt-proxy
./bambu-mqtt-proxy -config bambu-mqtt-proxy.yaml
go test -race -p 1 ./...
go vet ./...
test -z "$(gofmt -l .)" || (gofmt -l . && exit 1)
docker buildx build --platform linux/amd64,linux/arm64 -t bambu-mqtt-proxy .
(cd web/wall && bun install --frozen-lockfile && bun run typecheck && bun test src && bun run build && bun run playwright install && bun run test:browser)
```

CI runs the formatting check, `go vet ./...`, `go test -race -p 1 ./...`, and the camera wall checks on pushes to `main` and pull requests.

## Code Conventions & Common Patterns

- Use standard Go formatting and package-local, descriptive names. Document exported declarations with Go doc comments.
- Pass dependencies to constructors. Use narrow interfaces at package boundaries where components need only a small contract.
- Guard shared mutable state with mutexes. Use explicit goroutines and channels for asynchronous work, and provide context or stop-channel shutdown paths.
- Wrap startup errors with operation context using `%w`. Log errors on asynchronous paths that cannot return them to the caller.
- Keep MQTT payloads byte-for-byte unchanged. Apply routing and access rules in broker hooks, not in payload transformations.
- Treat printer serials and configured topic filters as routing keys. `internal/routing/topic.go` defines the accepted topic grammar.
- Do not edit `internal/camera/camwall.html`. `bun run build` in `web/wall` generates it from `web/wall/src` as one self-contained file. Commit it with its sources. Follow `DESIGN.md` for the design and `docs/wall-architecture.md` for the code.

**Browser Support:** The camera wall targets current evergreen browsers (latest Chrome, Edge, Firefox, and Safari, including iOS Safari). Use current web platform features natively without polyfills or legacy fallbacks. APIs a browser gates on context, such as Screen Wake Lock (secure origins only) or Fullscreen (unavailable on iPhone), must be feature-detected and degrade by hiding or disabling the control.

**Commits and Releases:** Use Conventional Commits for commits on `main` and for pull request titles that squash-merge to `main`. Release Please reads commit subjects on `main` to automate releases. Use `fix:` for patch releases (Renovate uses `fix(deps):`), `feat:` for minor releases, and `feat!:` or a `BREAKING CHANGE:` footer for major releases. Use `docs:` or `chore:` when a change must not trigger a release.

## User Information and Diagnostic Logging

These rules apply to all code. Fix code that breaks them when you change it.

- In user-facing text, state what happened, the specific cause, and what happens next. Use plain words and the real values. Do not use a generic word such as "failed" or "inconclusive" without the cause.
- Do not report a recovery while the same failure keeps repeating.
- In WARN and ERROR logs, include the operation, the target, the underlying error (`"error", err`), and the next action. Do not replace an error with a generic category.
- Never log or show an API key, a password, or a printer access code. Do not remove or rewrite any other content.

## Important Files

- `README.md` — quick start, configuration summary, endpoints, and developer commands.
- `config.example.yaml` and `compose.example.yaml` — annotated application and container configuration examples.
- `go.mod` and `go.sum` — Go version and dependency versions.
- `.github/workflows/ci.yml` — required formatting, vet, and race-test checks.

## Runtime/Tooling Preferences

Use Go `1.26.5` and Go modules, as declared in `go.mod`. The camera wall in `web/wall` uses Bun `1.4.2`. No other package manager or lint tool is configured. The container build uses `CGO_ENABLED=0` and supports `linux/amd64` and `linux/arm64`.

The YAML file is the configuration; only `BMBPX_HTTP_PORT` and `BMBPX_LOG_LEVEL` override `http.port` and `log.level`. Use `config.example.yaml` for supported settings. Do not commit `bambu-mqtt-proxy.yaml` or printer credentials.

## Testing & QA

Tests use Go's standard `testing` package. Unit tests live beside packages; `internal/integration/` runs the proxy against fake TLS MQTT printers. Prefer focused package tests during iteration, then run `go test -race -p 1 ./...` and `go vet ./...` before completion. There is no stated numeric coverage threshold.

Use the existing integration cases for MQTT routing, authentication, and outage behavior. Camera tests use fake camera servers; keep network waits bounded in tests.
