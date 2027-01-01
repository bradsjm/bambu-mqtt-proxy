# Camera wall architecture

The camera wall is a Preact application in `web/wall/`. Its build writes one self-contained page, `internal/camera/camwall.html`, which the Go binary embeds and serves at `/camwall`. [Camera wall design](../DESIGN.md) describes what the page shows and why.

## Build and test

Bun 1.4.2 builds the page. Go and Docker builds use the committed page and do not need Bun.

```sh
cd web/wall
bun install --frozen-lockfile
bun run typecheck
bun test src
bun run build
bun run playwright install
bun run test:browser
```

Commit `internal/camera/camwall.html` with every source change. CI rebuilds it and fails on a difference, so the output has no timestamps or source maps. The build inlines the JavaScript, CSS, icons, font and license notices.

| Dependency | Use |
|---|---|
| `preact` | Rendering |
| `@dnd-kit/dom` | Pointer and touch reordering from the grip |
| `@phosphor-icons/core` | Icons, copied into the page at build time |
| `@fontsource-variable/mona-sans` | Font, copied into the page at build time |

## Simulator

The build also writes `web/wall/dist/simulator.html`. Open it in a browser to try every view without a printer. Select **Play demo**, or choose a **Sample stage** and a **Sample condition**. The simulator uses the same components with sample data, and its content security policy blocks all network requests. The live page contains no sample data.

## Source files

| File in `web/wall/src` | Responsibility |
|---|---|
| `main.tsx` | Live entry: status, commands, wake lock and URL parameters |
| `simulator.tsx`, `fixtures.ts` | Offline entry and its sample reports |
| `live.ts` | Reads `/camera/status` and `/activity/{serial}`, and rejects invalid data |
| `commands.ts` | Sends controls and matches them with later reports |
| `feeds.ts` | Assigns live streams and snapshots to visible cameras |
| `modules.ts` | Status types, problems from every source, spool positions and color validation |
| `panel.ts` | Derives state, timing and available controls from one report |
| `trends.ts` | Keeps up to five minutes of measurements |
| `format.ts` | Rounds and names every displayed value |
| `App.tsx` | Views, order, filters, settings and dialogs |
| `PrinterPanel.tsx`, `Detail.tsx`, `Scales.tsx`, `Spools.tsx` | Printer content |

## Rules

- **One camera element:** each printer keeps one `<article>` and one camera image through every view. A view change must not open a second stream.
- **One source of state:** every view uses the result of `derivePanel`. Connectivity, camera, problems and commands stay independent. A warning never implies a pause.
- **Reports are evidence:** a `200` response means that the proxy sent the command, not that the printer obeyed. `matchesEffect` accepts only a later report for the same printer and job. Writes are never retried.
- **Stale data:** after a failed poll, the page keeps the last report, disables the controls and discards the trends.
- **Untrusted text:** print names, archive text and module text render as text. Colors pass `rgb` before they reach a style.
- **Modules:** a module's own state is at `tile[name]`, and its generic readings, alerts and panels are at `tile.modules[name]`. Unknown modules show their generic content in the **Now** tab, below **Printer details**.

## Connections

- **Status:** one request per second while the page is visible, with a five-second timeout.
- **Cameras:** the open printer and active prints stream first. The default is four streams, with a limit of four on HTTP/1 and 16 on HTTP/2 or HTTP/3. Other visible cameras refresh a snapshot every eight seconds. Hidden, offscreen and disconnected cameras use no connection.
- **Commands:** `POST /control/{serial}` and `PUT /detection/{serial}`, one active request per printer. Stop replaces a pending request.
- **Preferences:** order, filters, tile size and display settings are in browser local storage under `wall-next.v1`. `?maxLive=` and `?interval=` override them for one visit.
