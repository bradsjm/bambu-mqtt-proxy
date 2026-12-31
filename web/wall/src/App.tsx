import { useEffect, useLayoutEffect, useRef, useState } from 'preact/hooks'
import { animate } from 'motion/mini'
import { DragDropManager, PointerActivationConstraints, PointerSensor } from '@dnd-kit/dom'
import { Sortable, isSortable } from '@dnd-kit/dom/sortable'
import { Inspector, Issues, type Tab } from './Inspector'
import { PrinterPanel, Icon, type PanelProps } from './PrinterPanel'
import { derivePanel, type Panel } from './panel'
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
/** Keep the legacy wall's preferences independent. */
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
  if (filter === 'Attention') return p.issues.some((i) => i.rank < 6)
  if (p.status === 'Stale' || p.status === 'Offline') return filter === 'Offline'
  if (filter === 'Printing') return p.running
  if (filter === 'Preparing') return p.preparing
  if (filter === 'Finished') return p.ended
  return filter === p.state
}

/** Dialogs identify the selected printer and job, never a grid position. */
type Modal = {
  kind: 'stop' | 'issue'
  motion?: 'pause' | 'resume'
  serial: string
  start?: string
  job?: string
  progress?: number
}

/** Native focus trapping, cancellation and explicit confirmation. */
function Dialog({
  modal,
  p,
  close,
  stop,
  motion,
  emergency,
}: {
  modal: Modal
  p: Panel
  close: () => void
  stop: () => void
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
      aria-labelledby="question"
    >
      <div class="issueBody" tabIndex={0}>
        {emergency && (
          <p role="alert" class="urgent">
            {emergency}
          </p>
        )}
        <h2 id="question">
          {modal.kind === 'stop' ? 'Stop print on ' + p.t.name + '?' : p.t.name + ' · ' + p.status}
        </h2>
        {modal.kind === 'stop' ? (
          <p>{p.t.job_name ?? 'Unknown job'} · You cannot resume a stopped print.</p>
        ) : (
          <Issues p={p} />
        )}
      </div>
      <div class="flex justify-end gap-2">
        {modal.kind === 'issue' && motion && (
          <button onClick={motion.send}>{motion.action === 'pause' ? 'Pause' : 'Resume'}</button>
        )}
        <button autoFocus onClick={close}>
          {modal.kind === 'stop' ? 'Cancel' : 'Close'}
        </button>
        {modal.kind === 'stop' && (
          <button class="urgent" onClick={stop}>
            Stop print
          </button>
        )}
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
        <p class="urgent" role="alert">
          {emergency}
        </p>
      )}
      <h2 id="settings-title">Wall settings</h2>
      {children}
      <button onClick={close}>Close</button>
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
  /** Hide wall furniture on unattended displays. */
  kiosk: boolean
  /** Protocol-dependent upper bound. */
  limit: number
  /** URL settings override saved values without rewriting storage. */
  query: URLSearchParams
  /** Match committed camera nodes to the shared view. */
  sync: ReturnType<typeof import('./feeds').cameras>
  /** Reconcile wake lock with the persisted preference. */
  awake: (wanted: boolean) => void
  /** Wake lock and full screen controls. */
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
  // Keep Tabler's palette synchronized with system appearance.
  useLayoutEffect(() => {
    // Theme changes do not need a fleet redraw.
    const scheme = matchMedia('(prefers-color-scheme: dark)')
    // Match native controls and the component palette.
    const apply = () => {
      document.documentElement.dataset.bsTheme = scheme.matches ? 'dark' : 'light'
    }
    apply()
    scheme.addEventListener('change', apply)
    return () => scheme.removeEventListener('change', apply)
  }, [])
  // Settings share the modal interaction lock with Stop.
  const [settings, showSettings] = useState(false)
  // URL overrides last until the corresponding operator change.
  const kiosk = display?.kiosk
  // Only accept whole seconds and stream counts within the supported range.
  const bounded = (key: 'maxLive' | 'interval', lo: number, hi: number, fallback: number) => {
    // A query parameter is local to this visit.
    const n = Number(display?.query.get(key) ?? prefs[key])
    return Number.isInteger(n) ? Math.max(lo, Math.min(hi, n)) : fallback
  }
  // Keep four slots by default even on multiplexed connections.
  const maxLive = bounded('maxLive', 1, display?.limit ?? 4, 4),
    interval = bounded('interval', 2, 60, 8)
  // The zoomed printer can be outside the saved wall filter.
  const [focus, setFocus] = useState('')
  // Remember the tab per printer, not the tab's position.
  const [tabs, setTabs] = useState<Record<string, Tab>>({})
  // Inspecting a position cannot change which feeder the printer uses.
  const [inspected, setInspected] = useState<Record<string, string>>({})
  // Return to the exact rack button on Back, even after the feed changed.
  const opener = useRef<HTMLButtonElement | null>(null)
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
    Object.entries(fleet.records).map(([id, r]) => [id, derivePanel(r.tile, r.history, fleet.now)]),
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
  // Filtering hides cards, never removes them from the focus switcher.
  const visible = order.filter(
    (id) => !prefs.filters.length || prefs.filters.some((f) => matches(panels[id], f)),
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
      if (e.key === 'Escape' && !modal && focus) setFocus('')
    }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [modal, focus])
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
      const current = document.querySelector<HTMLButtonElement>('.rail [aria-current]')
      if (switching) current?.focus({ preventScroll: true })
      else document.querySelector<HTMLButtonElement>('.back')?.focus({ preventScroll: true })
      current?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
      // Keep the real aspect ratio and animate opacity only.
      const node = document.querySelector<HTMLElement>('article:not([hidden]) .camera')
      if (node && !matchMedia('(prefers-reduced-motion: reduce)').matches) {
        // Stop the previous transition immediately on switch.
        const animation = animate(node, { opacity: [0.68, 1] }, { duration: 0.17 })
        return () => animation.stop()
      }
    } else if (origin.current.serial) {
      // Look up by data rather than interpolating a serial into a selector.
      const card = Array.from(document.querySelectorAll<HTMLElement>('article:not([hidden])')).find(
        (el) => el.dataset.serial === origin.current.serial,
      )
      window.scrollTo(0, origin.current.scroll)
      ;(
        (card?.contains(opener.current) ? opener.current : null) ??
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
  useGrips(!kiosk && !focus && !prefs.auto ? visible.join('|') : '', move)
  return (
    <>
      <span role="status" class="sr-only">
        {notice}
      </span>
      <div class="notices">
        {emergency && (
          <div role="alert" class="emergency urgent">
            {emergency}
          </div>
        )}
        <div key="connection" class={fleet.error || cancelled ? 'connection' : 'sr-only'} role="status">
          {cancelled && <div>Printer status changed. Stop not sent.</div>}
          {fleet.error}
        </div>
      </div>
      {focus ? (
        <nav class="flex items-center gap-2">
          <button class="back" onClick={() => setFocus('')}>
            <Icon name="arrow-left" />
            Wall
          </button>
          <div class="rail flex gap-2">
            {order.map((id) => {
              // The switcher never mounts another frame.
              const p = panels[id]
              return (
                <button
                  key={id}
                  aria-current={focus === id ? 'true' : undefined}
                  title={p.status}
                  aria-label={
                    p.t.name +
                    ' · ' +
                    p.status +
                    (p.progress == null ? '' : ' · ' + p.progress + '%') +
                    ' ' +
                    (p.issues[0]?.text ?? '')
                  }
                  onClick={() => setFocus(id)}
                >
                  <span class="ring" style={{ '--pct': (p.progress ?? 0) + '%' }}>
                    {p.issues.length ? <Icon name="warning-octagon" /> : null}
                  </span>
                  {p.t.name}
                </button>
              )
            })}
          </div>
        </nav>
      ) : (
        <header hidden={kiosk && !prefs.filters.length}>
          <div hidden={kiosk} class="flex items-center justify-between gap-2 flex-wrap">
            <h1>Printer wall</h1>
            <div class="flex items-center gap-3 flex-wrap">
              <label class="switch form-switch">
                Auto-arrange
                <input
                  type="checkbox"
                  role="switch"
                  class="form-check-input"
                  checked={prefs.auto}
                  onChange={() => setPrefs({ ...prefs, auto: !prefs.auto })}
                />
              </label>
              {display && (
                <button aria-label="Wall settings" onClick={() => showSettings(true)}>
                  <Icon name="gear-six" />
                </button>
              )}
              <label class="size" hidden={!!display}>
                <Icon name="gear-six" />
                {prefs.size}
                <select
                  aria-label="Panel size"
                  value={prefs.size}
                  onChange={(e) => setPrefs({ ...prefs, size: e.currentTarget.value })}
                >
                  {['Small', 'Default', 'Large'].map((s) => (
                    <option key={s}>{s}</option>
                  ))}
                </select>
              </label>
            </div>
          </div>
          <div class="filters flex gap-1">
            <button aria-pressed={!prefs.filters.length} onClick={() => setPrefs({ ...prefs, filters: [] })}>
              All {order.length}
            </button>
            {filters.map((f) => {
              // Selected filters remain available even when their count reaches zero.
              const active = prefs.filters.includes(f)
              return (
                <button
                  key={f}
                  aria-pressed={active}
                  onClick={() =>
                    setPrefs({
                      ...prefs,
                      filters: active ? prefs.filters.filter((v) => v !== f) : [...prefs.filters, f],
                    })
                  }
                >
                  {f} {order.filter((id) => matches(panels[id], f)).length}
                </button>
              )
            })}
          </div>
        </header>
      )}
      {!focus && !visible.length && (
        <div key="empty" class="emptyWall">
          {manual.length ? (
            <button onClick={() => setPrefs({ ...prefs, filters: [] })}>Clear filters</button>
          ) : fleet.condition === 'Waiting for status' ? (
            'Waiting for printer status…'
          ) : (
            'No printers configured.'
          )}
        </div>
      )}
      <div
        key="grid"
        class={'gridwall ' + (focus ? 'focused' : '')}
        data-size={prefs.size}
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
            selected = focus === id
          // Tab choices are independent of the filter and camera.
          const select = (tab: Tab) => setTabs({ ...tabs, [id]: tab })
          // Use the selected slot only in the Filament inspector.
          const tab = Object.hasOwn(tabs, id) ? tabs[id] : 'Printer'
          // Direct actions never fall through to a camera click.
          const open: PanelProps['open'] = (kind) => {
            if (kind === 'stop' || kind === 'issue') {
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
            } else {
              if (!focus) {
                origin.current = { serial: id, scroll: window.scrollY }
                opener.current = null
              }
              select(kind === 'filament' ? 'Filament' : kind === 'job' ? 'Job' : 'Printer')
              setFocus(id)
            }
          }
          // Share the exact same panel across wall and zoom.
          const props: PanelProps = {
            p,
            focus: selected,
            visible: focus ? selected : visible.includes(id),
            record: fleet.records[id],
            history,
            open,
            chosen: selected && tab === 'Filament' ? inspected[id] : undefined,
            inspect: (slot, button) => {
              setInspected({ ...inspected, [id]: slot })
              if (button) {
                open('filament')
                if (!focus) opener.current = button
                requestAnimationFrame(() => {
                  // Jump to the inspector on stacked layouts without scrolling past the selected tab.
                  const target = document.querySelector<HTMLButtonElement>(
                    'article:not([hidden]) [role=tab][aria-selected=true]',
                  )
                  target?.focus({ preventScroll: true })
                  if (target && matchMedia('(width < 936px)').matches) {
                    // Leave room for any safety notice above the tab and selected slot.
                    const top = document.querySelector('.notices')?.getBoundingClientRect().height ?? 0
                    window.scrollBy(0, target.getBoundingClientRect().top - top - 8)
                  } else target?.scrollIntoView({ block: 'nearest' })
                })
              }
            },
            send: (c) => send(id, c),
          }
          return (
            <article key={id} data-serial={id} hidden={focus ? !selected : !visible.includes(id)}>
              <PrinterPanel {...props}>
                {!focus && !kiosk && (
                  <button
                    class="grip"
                    aria-label={'Move ' + p.t.name}
                    disabled={prefs.auto}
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
              {selected && <Inspector {...props} tab={tab} select={select} />}
            </article>
          )
        })}
      </div>
      {display && settings && (
        <Settings close={() => showSettings(false)} emergency={emergency}>
          <label>
            Panel size
            <select value={prefs.size} onChange={(e) => setPrefs({ ...prefs, size: e.currentTarget.value })}>
              {['Small', 'Default', 'Large'].map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          </label>
          {(['maxLive', 'interval'] as const).map((key) => (
            <label key={key}>
              {key === 'maxLive' ? 'Live streams' : 'Snapshot interval (s)'}
              <select
                value={key === 'maxLive' ? maxLive : interval}
                onChange={(e) => {
                  display.query.delete(key)
                  setPrefs({ ...prefs, [key]: Number(e.currentTarget.value) })
                }}
              >
                {Array.from({ length: key === 'maxLive' ? display.limit : 59 }, (_, i) => (
                  <option key={i}>{i + (key === 'maxLive' ? 1 : 2)}</option>
                ))}
              </select>
            </label>
          ))}
          {display.tools(prefs.wake === true, (wake) => setPrefs({ ...prefs, wake }))}
          <a href="/config">Proxy settings</a>
        </Settings>
      )}
      {modal && target && (
        <Dialog
          modal={modal}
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
          stop={() => {
            if (sameTarget && target.controls.includes('stop')) send(modal.serial, { action: 'stop' })
            setModal(null)
          }}
        />
      )}
    </>
  )
}
