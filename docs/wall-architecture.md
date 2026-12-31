# Printer wall pilot architecture

This contract describes the implementation of the [printer wall and Focus design](../DESIGN.md). The pilot route is `/wall-next`. Keep `/camwall`, the home redirect and the `/config` page operational throughout the pilot.

Baseline: `b20ce15`. The current wall is self-contained HTML. There is no frontend package or build step. `internal/camera/camwall.go:189–256` already supplies the main read model and protected commands. Preserve the shared listener, module ownership, stateless proxy and existing MQTT, MCP and camera contracts.

## Phase 3: prove the frontend without a printer

Phase 3 includes an offline simulator. From `web/wall`, run `bun install --frozen-lockfile` and `bun run build`. Open `dist/simulator.html` in a browser. Select **Play demo** to follow Atlas, or select a **Sample stage** and **Sample condition**. All actions affect sample data only. To verify the simulator, run `bun run typecheck`, `bun test src`, `bun run playwright install`, `bun run build`, and `bun run test:browser`. Camera fixtures use an edited crop of `docs/camwall.png`.

Use a separate `web/wall/` package. Local tooling: Bun 1.4.2 and Node 22.24.0. The candidate versions below are [npm registry](https://registry.npmjs.org/preact/latest) stable release observations, not installed or browser-certified dependencies. Recheck stable versions before adoption. Pin the tested versions and commit `bun.lock`.

| Candidate and observed version | Decision and test |
|---|---|
| Bun 1.5.0, TypeScript 7.1.2, Preact 11.3.0 | [Bun.build](https://bun.sh/docs/bundler), browser target, automatic JSX with `jsxImportSource: preact`. Require strict `tsc --noEmit` separately. |
| Tailwind CSS and `@tailwindcss/cli` 4.3.5, `@phosphor-icons/core` 2.1.1, `@fontsource-variable/mona-sans` 6.0.2 | [Compile utilities](https://tailwindcss.com/docs/installation/tailwind-cli) from source only. Inline selected SVGs and Latin variable WOFF2. Preserve licenses. |
| Motion 15.1.0, `@dnd-kit/dom` 0.5.4 | Use [motion/mini](https://motion.dev/docs/animate) on DOM nodes. Use [DOM sortable](https://dndkit.com/) for grip drag and keyboard reorder. Avoid React wrappers. |
| `number-flow` 0.6.2, `torph` 0.2.0 | Test framework-independent exports for changing numbers and labels. Require stable widths and a single accessible value. Otherwise use static text. |
| `@base-ui/react` 1.10.0 | Requires React and React DOM peers. Test menus, dialogs, switches, sliders and tooltips before adoption. |
| Tabler Core 1.8.8 | Inline the local CSS between the Tailwind reset and utilities. Use native controls without Tabler JavaScript. |
| Microcharts 0.20.0 | Use the Sparkline component with Preact aliases. Preserve gaps in the series. |
| Sonner 2.0.8, cmdk 1.1.1, next-themes 0.4.6 | React peers. Exclude from the pilot. Use inline feedback, direct actions and system theme. Never rely on transient alerts. |
| Zustand 5.1.1, class-variance-authority 0.7.1, clsx 2.1.1 | Vanilla store and class utilities are possible without React. Start with a Preact reducer and CSS data attributes. No second store. Do not install the unrelated `cva` package. |
| `@playwright/test` 1.66.1 | Development only. Test geometry, focus, camera connections and network isolation. |

**Compatibility gate:** use a disposable test entry and [Preact aliases](https://preactjs.com/guide/v11/getting-started/#aliasing-react-to-preact). Map exact React and React DOM imports to `preact/compat`, client to `preact/compat/client`, test utilities to `preact/test-utils` and both JSX runtimes to Preact equivalents. Apply identical resolution to TypeScript and Bun. Reject a second renderer, missing exports, suppressed type errors or broken focus. Check portals, Escape, touch, cleanup, 60 status updates and reduced motion in Chromium, Firefox and WebKit. If Base UI fails, use native dialog, select, checkbox, range and visible labels. Remove unused aliases and failed experiments. Retain Preact.

**One application:** `web/wall/src/main.tsx` owns the live fleet snapshot. `web/wall/src/App.tsx` uses the same serial-keyed data for both views and owns navigation and display preferences. Share `PrinterPanel`, `Camera`, `ContextBand`, `Readings` and `Actions` between Wall and Focus. Expand the same keyed panel in place. Do not mount a second image or fetch another fleet. Use `Inspector` for tab content. Persist only order, filters, auto-arrange and display preferences under `wall-next.v1`. Ignore corrupt storage and leave `camwall.v2` untouched.

Use `simulator.tsx` as a development entry with status-shaped fixtures and local actions. Use `main.tsx` for live operation. No simulation switch or fixtures in the live bundle. Replay the eleven design rows with Atlas P1S, a 200-layer Ribbed vase and a change at 60%. Use teal filament (mint accent) in slot 1 and gold in slot 2. Include runout, reload while paused, resumption and completion. Add a mixed fleet. The simulator cannot send commands to printers.

## Derive both views from the same evidence

Use pure `derivePanel(tile, observations, now)` in `web/wall/src/panel.ts`. Return phase, issues, context, readings, accent, progress and available actions. Keep connectivity, camera, safety, inspection and command state independent. A warning never implies a pause.

| Priority | Rule |
|---|---|
| 1 | Mark previous values stale after poll loss. Disconnected means offline. Missing state means waiting. Show unknown state without a readiness claim. Report age is diagnostic only. |
| 2 | For `FINISH` or `FAILED`, use `outcome` or unknown end. Prefer `ended_at`. Label `ended_before` as an upper bound. Show cooling only with falling readings. `IDLE` clears current-job context. |
| 3 | `PAUSE` or `PAUSED`: retain progress and suppress finish time. Never use `printing` to infer movement. |
| 4 | `PREPARE`, `SLICING` or `RUNNING` at layer zero: preparation. Ignore old layer counts during preparation. Show job check if current plate facts exist and no specific operation supersedes them. Present `stage` from `internal/printer/stages.go` as words. Heating bars require positive targets. Reaching a target does not prove readiness. |
| 5 | Other `RUNNING`: prioritize `changing_filament`, `filament_loading` and `filament_unloading`. Otherwise show first layer only at layer one. Use live `remaining_minutes`, never the slice duration, for finish time. |

Combine `problems[].codes`, display alerts and detection findings. Preserve severity, complete messages and links. Cover `needsAttention` in `internal/camera/camwall.html:847–860`. Avoid duplicate findings.

Scope job observations to serial and `started_at`. Invalidate continuity on job replacement, changed name, regressing progress or lost updates. Never use filename alone as proof. If identity is uncertain, show current state without a recovery claim. Store at most one color change per integer percent through completion. Keep up to 300 one-second temperature and power samples per serial in memory across jobs, idle periods and Focus changes. Reset on lost updates, disconnect, removal or clock reversal. Break traces at missing readings and gaps over three seconds. Compare the start and end of the latest continuous segment. Changes below 0.5 °C or 10 W count as stable. Do not infer energy, material sufficiency, safe removal temperature or collection.

## Phase 4: integrate the live client

From `web/wall`, run `bun install --frozen-lockfile` and `bun run build` to regenerate both pages. Commit `internal/camera/wall-next.html` with its sources. The Go binary embeds the pilot. Go and Docker builds do not need Bun. Open `/wall-next` only when you intend to use the live proxy.

- **Status:** `web/wall/src/live.ts` reads `GET /camera/status` as `{printers: Tile[]}`. Use `internal/printer/view.go:18–121` and `internal/camera/camwall.go:77–107,189–235`. Poll once per second while visible. Use no cache, one request at a time and a five-second timeout. On invalid data or failure retain last known values and disable control commands while status is stale. Refresh immediately on visibility. Discard obsolete responses. Encode real serials, never MQTT aliases.
- **Camera:** port `internal/camera/camwall.html:2250–2391` to `feeds.ts`. Use `GET /camera/{serial}/stream` for focus then visible active printers. Retain eligible holders. Use `/camera/{serial}/snapshot` for remaining visible cameras. Respect `camera_supported`, `camera_reason`, `frame_seq` and `frame_age_seconds`. No hidden, offscreen, unsupported or disconnected feeds. Default to four streams. Cap HTTP/1 at four and HTTP/2 or HTTP/3 at 16. Serialize HTTP/1 snapshots. Refresh every eight seconds by default, adjustable from 2 to 60. Mark stills stale after three intervals. Retry live streams after 5 seconds, doubling to 60 seconds. Abort obsolete requests, revoke retired object URLs and release timers and streams. Preserve `?kiosk=1`, `maxLive` and `interval`. Feature-detect Wake Lock and Fullscreen.
- **Activity:** use the 20 embedded entries. For additional history in Activity fetch `GET /activity/{serial}` as `{serial,events}`. Bound to 50. Refresh on newest ID change. Ignore superseded responses. On error show current embedded entries and the cause.
- **Commands:** in `commands.ts` use advertised `controls` and same-origin JSON `POST /control/{serial}`. Send `action` equal to `pause`, `resume`, `stop`, `light` with boolean `on`, or `speed` with `profile` in `silent|standard|sport|ludicrous`. Offer explicit On and Off when light state is unknown. Confirm Stop for an active or preparing job. Bind confirmation to the selected serial and job. Dismiss on target change. Stop supersedes any pending non-stop request. Closing or canceling after send cannot recall a dispatched command.
- **Feedback:** allow one active control request per serial. Keep pending effects per action. Ignore superseded results. A 200 with `sent:true` means the proxy sent the command, not that the printer confirmed it. Show the server error on 400/404/502/503. Treat a transport failure or 10-second timeout as an uncertain outcome. Never retry writes automatically. After 15 seconds identify the unconfirmed action. Compare later connected polls for pause, running, end, light or speed. Distinguish an ended job from proof that Stop caused it. Recovery requires the same job running and the relevant fault gone.
- **Material:** use `ams[].slots[].active` or `ext_spool.active`. Validate `RRGGBBAA` before extracting RGB. Show one-based unit and slot numbers. Distinguish empty, loaded and unknown. Reuse `slotFaults` at `internal/camera/camwall.html:1327–1344`. Do not infer runout from empty slots or color changes. Sliced material IDs are not tray IDs.

## Module contract

Keep presentation mappings in `web/wall/src/modules.ts`, outside the panel layout and Go core. Read optional state at `tile[name]`. Render `tile.modules[name]` readings, alerts and panel rows per `internal/module/module.go:30–81`. Preserve unknown display contributions in Printer. Route all alerts through the same priority rules. Missing modules remove their content, not their tab.

| Module | Contract and limitation |
|---|---|
| jobpreview | Check `job_preview.current` and `status`. Use versioned `image_url` only when ready. Reject obsolete image callbacks. Render archive text as text, never HTML. Label past data as last job. `job_metadata.plate.bed_type` names the sliced surface only. |
| platecheck | Show latest occupancy, `homing`, clarity, thresholds and reason. Do not invent two retained scores. Treat `first_layer` independently after layer one. Preserve skipped, blocked, inconclusive and warning results. Incomplete material alone is warning-only. Report pause outcome separately. |
| detection | Separate native flags from Gadget. Quality is 1–10, not probability. Mark results older than 120 seconds historical during monitoring or attention. Preserve camera loss, suspension and unconfirmed pause. Use `PUT /detection/{serial}` with `{enabled,session_id}` only when supported, not blocked or suspended. Explain per-job versus idle scope. Pass the current token or empty idle token. Respect `disabled_until`. On 409 refresh without replay. |
| pandabreath | Prefer `chamber_temp` as the main reading. Show accessory link, fresh `chamber_c`, trend and `rate_c_per_min` separately. |
| pandapwr | Use `power_w` when supplied. Lost accessory link does not imply 0 W or printer disconnection. |
| safety | `internal/safety/safety.go:136–168,241–305` supplies the last trip alert until the next job. Preserve actual stop and plug request outcomes. Do not infer enabled status from silence. |
| notification | `internal/notification/module.go:6–8` registers only a worker and exposes no wall state. Link to `/config` for ordinary Pushover and thermal safety settings. Emergency notification is independent of ordinary notifications. No delivery receipt. |

The prototype's safety thresholds and notification settings have no current wall fields. Keep them as labeled simulator data only. Additional module-owned Display panels would also change the legacy page and need separate approval. Do not fetch raw configuration.

## Delivery and rollback

- **Build:** use `web/wall/build.ts` with Bun and Tailwind CLI. Inline minified JS, CSS, SVGs, font and notices into `internal/camera/wall-next.html`. Escape inline closing tags. No splitting, source maps, timestamps, external dependencies or samples. Commit reproducible output with its source. Keep dependency directories out of Git and Docker context. Add frozen-lockfile regeneration to `.github/workflows/ci.yml`. Keep Go and Docker builds independent of Bun.
- **Serve:** embed the artifact in `internal/camera/camwall.go`. Share compression and serving through `newWallHandler(body []byte) http.HandlerFunc`. Give each page its own weak ETag and gzip bytes. Preserve `acceptsGzip`, Vary, no-cache, MIME, HEAD and 304 handling. Register `GET /wall-next` beside `GET /camwall` in `StatusRenderer.RegisterStatus`. Keep the camera gate and home redirect in `cmd/bambu-mqtt-proxy/main.go:394–400`.
- **Phase 5:** compare both walls on fake printers before an authorized live trial. Keep real command testing supervised. Document the pilot in `README.md` only when available. Roll back by using `/camwall` and reverting pilot registration. No migration. Require approval before default replacement.

## Pilot acceptance checks

Define typecheck, build and test:browser scripts for the pilot. Use Bun tests for selectors and Playwright for browser scenarios.

```sh
(cd web/wall && bun install --frozen-lockfile && bun run typecheck && bun test src && bun run build && bun run test:browser)
git diff --exit-code -- internal/camera/wall-next.html
go test ./internal/camera ./internal/control ./internal/activity ./internal/detection ./internal/platecheck ./internal/jobpreview
test -z "$(gofmt -l .)"
go vet ./...
go test -race -p 1 ./...
docker buildx build --platform linux/amd64,linux/arm64 .
```

| Check | Required result |
|---|---|
| Geometry | At 320, 360, 390, 430, 656, 728, 936, 1280 and 1920 px compare the four regions across scenarios. No movement beyond 1 CSS px at fixed density and text size. Include delayed fonts, long labels, 100%, overnight estimates, both themes and reduced motion. Separately verify wrapping and access at 200% text size. |
| Interaction | Keyboard and touch reach all controls. Tabs, scroll and focus survive polling. Cancel sends nothing. Auto-arrange freezes during interaction. Alerts cannot retarget a command. |
| Evidence | Cover missing modules, unknown contributions, stale camera, lost polls, stale tokens, changed jobs, active warnings, reload while paused, late responses, Stop supersession and recovery. Fixtures make no live requests. |
| Feeds and build | No overlapping status requests, duplicate zoom stream, excess connections, hidden feeds or external assets. Regeneration gives no diff. |
| Go and rollout | Extend `TestCamWallRoutesServeEmbeddedWall` for distinct validators, HEAD, gzip and 304. Camera-off and setup exclude both walls. Existing routes and commands pass. CI and both target builds pass. Record untested devices before promotion. |
