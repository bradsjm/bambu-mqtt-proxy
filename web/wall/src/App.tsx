import { useEffect, useLayoutEffect, useRef, useState } from 'preact/hooks'
import { DragDropManager, PointerActivationConstraints, PointerSensor } from '@dnd-kit/dom'
import { Sortable, isSortable } from '@dnd-kit/dom/sortable'
import { Reference } from './Detail'
import { clock } from './format'
import { PrinterPanel, Icon, type PanelProps } from './PrinterPanel'
import { attention, derivePanel, summary, type Panel } from './panel'
import type { Snapshot, Command } from './panel'
import type { ComponentChildren } from 'preact'

/** Only these preferences survive a visit. */
type Preferences = {
  order: string[]
  filters: string[]
  auto: boolean
  size: string
  maxLive?: number
  interval?: number
  wake?: boolean
}
/** The pilot's key, kept so that its saved order and settings survive. */
const storageKey = 'wall-next.v1'
/** Filters combine by union. */
const filters = ['Attention', 'Printing', 'Preparing', 'Paused', 'Idle', 'Finished', 'Offline']
/** Ignore unknown and corrupt preferences. */
function preferences(): Preferences {
  try {
    // Stored identifiers are not evidence that a printer still exists.
    const p = JSON.parse(localStorage.getItem(storageKey) ?? 'null')
    if (
      p &&
      Array.isArray(p.order) &&
      p.order.every((s: unknown) => typeof s === 'string') &&
      Array.isArray(p.filters) &&
      p.filters.every((s: string) => filters.includes(s)) &&
      typeof p.auto === 'boolean' &&
      ['Small', 'Default', 'Large'].includes(p.size)
    )
      return { ...p, order: [...new Set<string>(p.order)] }
  } catch {
    /* Storage may be disabled. */
  }
  return { order: [], filters: [], auto: false, size: 'Default' }
}

/** A warning need not take a printer out of its state filter. */
function matches(p: Panel, filter: string) {
  if (filter === 'Attention') return attention(p)
  if (p.status === 'Stale' || p.status === 'Offline') return filter === 'Offline'
  if (filter === 'Printing') return p.running
  if (filter === 'Preparing') return p.preparing
  if (filter === 'Finished') return p.ended
  return filter === p.state
}

/** Questions identify the selected printer and job, never a grid position. */
type Modal = {
  kind: 'stop' | 'issue'
  motion?: 'pause' | 'resume'
  serial: string
  start?: string
  job?: string
  progress?: number
}

/** Show every problem in full without changing the printer. */
function Problems({
  p,
  close,
  motion,
  emergency,
}: {
  p: Panel
  close: () => void
  motion?: { action: 'pause' | 'resume'; send: () => void }
  emergency: string
}) {
  // Show once per target, not on telemetry changes.
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    // Close before removal so focus returns to the opener.
    const node = ref.current!
    node.showModal()
    return () => node.close()
  }, [])
  return (
    <dialog
      ref={ref}
      onCancel={(e) => {
        e.preventDefault()
        close()
      }}
      aria-labelledby="problems"
    >
      <div class="scroll" tabIndex={0}>
        {emergency && (
          <p role="alert" class="emergency">
            {emergency}
          </p>
        )}
        <h2 id="problems">
          {p.t.name}: {p.issues.length === 1 ? '1 problem' : p.issues.length + ' problems'}
        </h2>
        {p.issues.map((i) => (
          <p key={i.text}>{i.text}</p>
        ))}
        {p.t.problems?.flatMap((problem) =>
          problem.codes.map((c) => (
            <p key={c.code} class="muted">
              {c.message} ({c.code}) <Reference url={c.url} />
            </p>
          )),
        )}
      </div>
      <div class="buttons">
        {motion && (
          <button type="button" class="act" onClick={motion.send}>
            {motion.action === 'pause' ? 'Pause' : 'Resume'}
          </button>
        )}
        <button type="button" class="act primary" autoFocus onClick={close}>
          Close
        </button>
      </div>
    </dialog>
  )
}

/** Keep settings keyboard navigation inside a native modal. */
function Settings({
  children,
  close,
  emergency,
}: {
  children: ComponentChildren
  close: () => void
  emergency: string
}) {
  // Only mount the dialog while open.
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    // Restore keyboard focus before removing the dialog.
    const node = ref.current!
    node.showModal()
    return () => node.close()
  }, [])
  return (
    <dialog class="settings" ref={ref} aria-labelledby="settings-title" onCancel={close}>
      {emergency && (
        <p class="emergency" role="alert">
          {emergency}
        </p>
      )}
      <h2 id="settings-title">Wall settings</h2>
      {children}
      <div class="buttons">
        <button type="button" class="act primary" onClick={close}>
          Close
        </button>
      </div>
    </dialog>
  )
}

/** Keep one sortable manager per visible manual grid. */
function useGrips(key: string, move: (from: number, to: number) => void) {
  // Avoid reconstructing the sensor while data is updating.
  const commit = useRef(move)
  commit.current = move
  useLayoutEffect(() => {
    if (!key) return
    // Only the reorder button can start a drag.
    const manager = new DragDropManager({
      // The dedicated grip does not scroll the page. Start after a small movement, not a long press.
      sensors: [
        PointerSensor.configure({
          activationConstraints: [new PointerActivationConstraints.Distance({ value: 5 })],
        }),
      ],
    })
    // DnD Kit's optimistic sorting tracks the final DOM index.
    const items = Array.from(document.querySelectorAll<HTMLElement>('article:not([hidden])')).map(
      (element, index) =>
        new Sortable(
          {
            id: element.dataset.serial!,
            index,
            element,
            handle: element.querySelector<HTMLButtonElement>('.grip')!,
            transition: matchMedia('(prefers-reduced-motion: reduce)').matches ? null : { duration: 170 },
          },
          manager,
        ),
    )
    manager.monitor.addEventListener('dragend', (e) => {
      // Canceled drags never change saved order.
      const source = e.operation.source
      if (!e.canceled && isSortable(source)) commit.current(source.initialIndex, source.index)
    })
    return () => {
      items.forEach((i) => i.destroy())
      manager.destroy()
    }
  }, [key])
}

/** Live entry owns the camera transport and optional browser features. */
export type Display = {
  /** Start in full screen layout and hide the wall buttons on unattended displays. */
  kiosk: boolean
  /** Protocol-dependent upper bound. */
  limit: number
  /** URL settings override saved values without rewriting storage. */
  query: URLSearchParams
  /** Match committed camera nodes to the shared view. */
  sync: ReturnType<typeof import('./feeds').cameras>
  /** Reconcile wake lock with the persisted preference. */
  awake: (wanted: boolean) => void
  /** Optional browser settings. */
  tools: (awake: boolean, change: (enabled: boolean) => void) => ComponentChildren
}

/** One serial-keyed snapshot drives the grid, switcher, dialogs and inspector. */
export function App({
  fleet,
  send,
  halt,
  history,
  display,
}: {
  fleet: Snapshot
  send: (serial: string, c: Command) => void
  halt?: () => void
  history?: PanelProps['history']
  display?: Display
}) {
  // User-controlled display options.
  const [prefs, setPrefs] = useState(preferences)
  // Settings share the interaction lock with the other questions.
  const [settings, showSettings] = useState(false)
  // An unattended display cannot ask for browser full screen, but uses its layout.
  const kiosk = display?.kiosk
  const [full, setFull] = useState(!!kiosk)
  useEffect(() => {
    // The browser can leave full screen without a click on the page.
    const leave = () => {
      if (!document.fullscreenElement && !kiosk) setFull(false)
    }
    document.addEventListener('fullscreenchange', leave)
    return () => document.removeEventListener('fullscreenchange', leave)
  }, [kiosk])
  // The layout still fills the page where the browser does not offer full screen.
  function toggleFull(on: boolean) {
    setFull(on)
    if (on) void document.documentElement.requestFullscreen?.().catch(() => {})
    else if (document.fullscreenElement) void document.exitFullscreen()
  }
  // Only accept whole seconds and stream counts within the supported range.
  const bounded = (key: 'maxLive' | 'interval', lo: number, hi: number, fallback: number) => {
    // A query parameter is local to this visit.
    const n = Number(display?.query.get(key) ?? prefs[key])
    return Number.isInteger(n) ? Math.max(lo, Math.min(hi, n)) : fallback
  }
  // Keep four slots by default even on multiplexed connections.
  const maxLive = bounded('maxLive', 1, display?.limit ?? 4, 4),
    interval = bounded('interval', 2, 60, 8)
  // The open printer can be outside the saved wall filter.
  const [focus, setFocus] = useState('')
  // Modal identity is independent of auto-arrangement.
  const [modal, setModal] = useState<Modal | null>(null)
  // Preserve wall position and origin even after switching printers.
  const origin = useRef({ serial: '', scroll: 0 })
  // Safari may leave pointer-activated buttons blurred, so track entry separately from switching.
  const previousFocus = useRef('')
  // Pointer and keyboard locks can overlap.
  const [hover, setHover] = useState(false),
    [keyboard, setKeyboard] = useState(false),
    [touch, setTouch] = useState(false)
  // Announce non-numeric navigation changes.
  const [notice, announce] = useState('')
  // An invalidated confirmation must be visible even outside a screen reader.
  const [cancelled, setCancelled] = useState(false)
  useEffect(() => {
    if (!cancelled) return
    // Leave enough time to read the outcome before restoring the unobstructed controls.
    const timer = window.setTimeout(() => setCancelled(false), 15000)
    return () => clearTimeout(timer)
  }, [cancelled])
  // Use the same selector instance per serial throughout this render.
  const panels: Record<string, Panel> = Object.fromEntries(
    Object.entries(fleet.records).map(([id, r]) => [id, derivePanel(r.tile, r.stale, fleet.now)]),
  )
  useEffect(() => display?.awake(!!kiosk || prefs.wake === true), [display, kiosk, prefs.wake])
  useLayoutEffect(() => display?.sync(panels, focus, maxLive, interval))
  // Retain unseen printers at the end in response order.
  const manual = [...new Set([...prefs.order, ...Object.keys(panels)])].filter((id) =>
    Object.hasOwn(panels, id),
  )
  // Stable sort preserves manual order on ties.
  const sorted = prefs.auto
    ? [...manual].sort((a, b) => {
        // Missing ETAs sort after timed prints within the active group.
        const x = panels[a],
          y = panels[b]
        return (
          (x.issues[0]?.rank ?? 7) - (y.issues[0]?.rank ?? 7) ||
          Number(y.running) - Number(x.running) ||
          (x.eta ?? Infinity) - (y.eta ?? Infinity)
        )
      })
    : manual
  // Keep the last applied order until all interactions end.
  const last = useRef(sorted)
  if (!prefs.auto || !(hover || keyboard || touch || modal || focus || settings || fleet.error))
    last.current = sorted
  // Fleet additions and removals still take effect during a lock.
  const order = [...new Set([...last.current, ...sorted])].filter((id) => Object.hasOwn(panels, id))
  // Filtering hides cards, never removes them from the switcher or a shared display.
  const visible = order.filter(
    (id) => full || !prefs.filters.length || prefs.filters.some((f) => matches(panels[id], f)),
  )
  // A trip must survive a filter, focus switch or modal.
  const emergency = manual
    .flatMap((id) =>
      panels[id].issues.filter((i) => i.rank === 0).map((i) => panels[id].t.name + ': ' + i.text),
    )
    .join('\n')
  // Cancel confirmation if the printer or its job changes.
  const target = modal && Object.hasOwn(panels, modal.serial) && panels[modal.serial]
  // A confirmation never follows a replacement job, a lost connection or a different selection.
  const sameTarget = !!(
    modal &&
    target &&
    modal.start === target.t.started_at &&
    modal.job === target.t.job_name &&
    (modal.progress == null || target.t.progress == null || modal.progress <= target.t.progress)
  )
  // A poll can withdraw the original action but never swap it for its inverse.
  const motion = modal?.motion
  useLayoutEffect(() => {
    if (modal && (!target || (modal.kind === 'stop' && (!sameTarget || !target.controls.includes('stop'))))) {
      if (modal.kind === 'stop') setCancelled(true)
      setModal(null)
    }
  }, [modal, target, sameTarget])
  useLayoutEffect(() => {
    try {
      localStorage.setItem(storageKey, JSON.stringify(prefs))
    } catch {
      /* Session preferences still work. */
    }
  }, [prefs])
  useEffect(() => {
    // Release interaction even if the gesture finishes outside the grid.
    const release = () => setTouch(false)
    window.addEventListener('pointerup', release)
    window.addEventListener('pointercancel', release)
    return () => {
      window.removeEventListener('pointerup', release)
      window.removeEventListener('pointercancel', release)
    }
  }, [])
  useLayoutEffect(() => {
    // Native dialog Escape must never also leave Focus.
    const escape = (e: KeyboardEvent) => {
      if (e.key !== 'Escape' || settings || modal?.kind === 'issue') return
      if (modal) setModal(null)
      else if (focus) setFocus('')
      else if (full && !kiosk) toggleFull(false)
    }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [modal, focus, full, settings])
  useLayoutEffect(() => {
    if (focus && !Object.hasOwn(panels, focus)) {
      announce('Printer removed. Returned to the wall.')
      setFocus('')
    }
  }, [focus, fleet])
  useLayoutEffect(() => {
    // Only entering from the wall should move keyboard focus to Back.
    const switching = previousFocus.current !== ''
    previousFocus.current = focus
    if (focus) {
      window.scrollTo(0, 0)
      // On a switch, keep keyboard navigation at the chosen printer.
      const current = document.querySelector<HTMLButtonElement>('.switcher [aria-current]')
      if (switching) current?.focus({ preventScroll: true })
      else document.querySelector<HTMLButtonElement>('.back')?.focus({ preventScroll: true })
      current?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
      // Opacity shows the change without moving the camera.
      if (!matchMedia('(prefers-reduced-motion: reduce)').matches)
        document
          .querySelector<HTMLElement>('article:not([hidden]) .camera')
          ?.animate({ opacity: [0.68, 1] }, 170)
    } else if (origin.current.serial) {
      // Look up by data rather than interpolating a serial into a selector.
      const card = Array.from(document.querySelectorAll<HTMLElement>('article:not([hidden])')).find(
        (el) => el.dataset.serial === origin.current.serial,
      )
      window.scrollTo(0, origin.current.scroll)
      ;(
        card?.querySelector<HTMLButtonElement>('.camera') ??
        document.querySelector<HTMLButtonElement>('.filters button')
      )?.focus({ preventScroll: true })
      origin.current.serial = ''
    }
  }, [focus])
  // Substitute only visible positions, leaving hidden printers in place.
  function move(from: number, to: number) {
    if (from === to || to < 0 || to >= visible.length || prefs.auto) return
    // Reorder locally before saving the full manual list.
    const reordered = visible.slice()
    reordered.splice(to, 0, ...reordered.splice(from, 1))
    setPrefs({ ...prefs, order: manual.map((id) => (visible.includes(id) ? reordered.shift()! : id)) })
    announce(panels[visible[from]].t.name + ' · ' + (to + 1) + ' / ' + visible.length)
    requestAnimationFrame(() =>
      document.querySelectorAll<HTMLButtonElement>('article:not([hidden]) .grip')[to]?.focus(),
    )
  }
  // One printer has nothing to reorder.
  const sortable = !full && !focus && !prefs.auto && visible.length > 1
  useGrips(sortable ? visible.join('|') : '', move)
  // Presentation changes never remount a printer.
  const mode = focus ? 'detail' : full ? 'full' : 'wall'
  return (
    <div class="app" data-mode={mode}>
      <h1 class="sr-only">Camera wall</h1>
      <span role="status" class="sr-only">
        {notice}
      </span>
      <div class="notices">
        {emergency && (
          <div role="alert" class="emergency">
            {emergency}
          </div>
        )}
        <div key="connection" class={fleet.error || cancelled ? 'connection' : 'sr-only'} role="status">
          {cancelled && <div>The printer's status changed. Stop was not sent.</div>}
          {fleet.error}
        </div>
      </div>
      {focus ? (
        <nav class="top">
          <button type="button" class="back" onClick={() => setFocus('')}>
            <Icon name="caret-left" />
            All printers
          </button>
          <div class="switcher">
            {order.map((id) => {
              // The switcher never mounts another frame.
              const p = panels[id]
              return (
                <button
                  key={id}
                  type="button"
                  aria-current={focus === id ? 'true' : undefined}
                  title={p.label}
                  data-tone={p.tone}
                  onClick={() => setFocus(id)}
                >
                  {attention(p) ? <Icon name="warning" /> : <i class="dot" />}
                  {p.t.name}
                  <span class="sr-only">
                    {[
                      p.label,
                      p.progress != null && Math.round(p.progress) + '%',
                      attention(p) && 'needs attention',
                    ]
                      .filter(Boolean)
                      .join(', ')}
                  </span>
                </button>
              )
            })}
          </div>
        </nav>
      ) : (
        <header>
          <div class="top">
            <p class="summary">{manual.length > 0 && !fleet.error && summary(manual.map((id) => panels[id]))}</p>
            {full && <span class="clock">{clock(display ? Date.now() : fleet.now)}</span>}
            {!kiosk && (
              <button
                type="button"
                class="tool"
                aria-label={full ? 'Exit full screen' : 'Full screen'}
                onClick={() => toggleFull(!full)}
              >
                <Icon name={full ? 'corners-in' : 'corners-out'} />
              </button>
            )}
            {!full && (
              <button type="button" class="tool" aria-label="Settings" onClick={() => showSettings(true)}>
                <Icon name="gear-six" />
              </button>
            )}
          </div>
          {!full && (order.length > 3 || prefs.filters.length > 0) && (
            <div class="filters">
              <button
                type="button"
                aria-pressed={!prefs.filters.length}
                onClick={() => setPrefs({ ...prefs, filters: [] })}
              >
                All {order.length}
              </button>
              {filters.map((f) => {
                // Selected filters remain available even when their count reaches zero.
                const active = prefs.filters.includes(f),
                  count = order.filter((id) => matches(panels[id], f)).length
                return (
                  (active || count > 0) && (
                    <button
                      key={f}
                      type="button"
                      aria-pressed={active}
                      onClick={() =>
                        setPrefs({
                          ...prefs,
                          filters: active ? prefs.filters.filter((v) => v !== f) : [...prefs.filters, f],
                        })
                      }
                    >
                      <i class="dot" data-filter={f} />
                      {f === 'Attention' ? 'Needs attention' : f} {count}
                    </button>
                  )
                )
              })}
            </div>
          )}
        </header>
      )}
      {!focus && !visible.length && (
        <div key="empty" class="emptyWall">
          {manual.length ? (
            <>
              <p>No printers match the filters.</p>
              <button type="button" class="act" onClick={() => setPrefs({ ...prefs, filters: [] })}>
                Clear filters
              </button>
            </>
          ) : fleet.condition === 'Waiting for status' ? (
            'Waiting for printer status…'
          ) : (
            <>
              <p>No printers configured.</p>
              <a href="/config">Proxy configuration</a>
            </>
          )}
        </div>
      )}
      <div
        key="grid"
        class="gridwall"
        data-size={prefs.size}
        style={{ '--columns': Math.ceil(Math.sqrt(visible.length)) }}
        onPointerOver={(e) => {
          if (e.pointerType === 'mouse') setHover(true)
        }}
        onPointerLeave={() => setHover(false)}
        onPointerDown={(e) => {
          if (e.pointerType !== 'mouse') setTouch(true)
        }}
        onFocusIn={() => setKeyboard(true)}
        onFocusOut={(e) => {
          if (!e.currentTarget.contains(e.relatedTarget as Node)) setKeyboard(false)
        }}
      >
        {order.map((id) => {
          // All printer-specific handlers close over a serial, not a position.
          const p = panels[id],
            selected = focus === id,
            shown = focus ? selected : visible.includes(id)
          // Direct actions never fall through to a camera click.
          const open: PanelProps['open'] = (kind) => {
            if (kind !== 'camera') {
              halt?.()
              if (kind === 'stop') setCancelled(false)
              setModal({
                kind,
                motion: p.controls.includes('resume')
                  ? 'resume'
                  : p.controls.includes('pause')
                    ? 'pause'
                    : undefined,
                serial: id,
                start: p.t.started_at,
                job: p.t.job_name,
                progress: p.t.progress,
              })
            } else if (selected) setFocus('')
            else {
              origin.current = { serial: id, scroll: window.scrollY }
              setFocus(id)
            }
          }
          return (
            <article
              key={id}
              data-serial={id}
              data-state={p.status}
              data-tone={p.tone}
              aria-label={p.t.name}
              hidden={!shown}
            >
              <PrinterPanel
                p={p}
                mode={mode}
                visible={shown}
                record={fleet.records[id]}
                history={history}
                open={open}
                send={(c) => send(id, c)}
                confirm={
                  modal?.kind === 'stop' && modal.serial === id
                    ? {
                        close: () => setModal(null),
                        stop: () => {
                          if (sameTarget && p.controls.includes('stop')) send(id, { action: 'stop' })
                          setModal(null)
                        },
                      }
                    : undefined
                }
              >
                {sortable && (
                  <button
                    type="button"
                    class="grip"
                    aria-label={'Move ' + p.t.name}
                    onKeyDown={(e) => {
                      // Arrow keys reorder directly; only pointers use the drag manager.
                      const delta = (
                        { ArrowUp: -1, ArrowLeft: -1, ArrowRight: 1, ArrowDown: 1 } as Record<string, number>
                      )[e.key]
                      if (delta) {
                        e.preventDefault()
                        move(visible.indexOf(id), visible.indexOf(id) + delta)
                      }
                    }}
                  >
                    <Icon name="dots-six-vertical" />
                  </button>
                )}
              </PrinterPanel>
            </article>
          )
        })}
      </div>
      {settings && (
        <Settings close={() => showSettings(false)} emergency={emergency}>
          <label>
            Tile size
            <select value={prefs.size} onChange={(e) => setPrefs({ ...prefs, size: e.currentTarget.value })}>
              {['Small', 'Default', 'Large'].map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          </label>
          <label>
            Sort printers automatically
            <input
              type="checkbox"
              role="switch"
              checked={prefs.auto}
              onChange={() => setPrefs({ ...prefs, auto: !prefs.auto })}
            />
          </label>
          <p class="muted">Problems first, then the earliest finish.</p>
          {display &&
            (['maxLive', 'interval'] as const).map((key) => (
              <label key={key}>
                {key === 'maxLive' ? 'Live streams' : 'Snapshot interval'}
                <select
                  value={key === 'maxLive' ? maxLive : interval}
                  onChange={(e) => {
                    display.query.delete(key)
                    setPrefs({ ...prefs, [key]: Number(e.currentTarget.value) })
                  }}
                >
                  {Array.from({ length: key === 'maxLive' ? display.limit : 59 }, (_, i) => (
                    <option key={i} value={i + (key === 'maxLive' ? 1 : 2)}>
                      {key === 'maxLive' ? i + 1 : i + 2 + ' s'}
                    </option>
                  ))}
                </select>
              </label>
            ))}
          {display?.tools(prefs.wake === true, (wake) => setPrefs({ ...prefs, wake }))}
          {display && <a href="/config">Proxy configuration</a>}
        </Settings>
      )}
      {modal?.kind === 'issue' && target && (
        <Problems
          p={target}
          emergency={emergency}
          close={() => setModal(null)}
          motion={
            sameTarget &&
            motion &&
            target.controls.includes(motion) &&
            !fleet.records[modal.serial].pending &&
            !fleet.records[modal.serial].waiting?.includes(motion)
              ? {
                  action: motion,
                  send: () => {
                    send(modal.serial, { action: motion })
                    setModal(null)
                  },
                }
              : undefined
          }
        />
      )}
    </div>
  )
}
