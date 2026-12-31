import { useEffect, useLayoutEffect, useRef, useState } from 'preact/hooks'
import { animate } from 'motion/mini'
import { DragDropManager, PointerActivationConstraints, PointerSensor } from '@dnd-kit/dom'
import { Sortable, isSortable } from '@dnd-kit/dom/sortable'
import { Inspector, Issues } from './Inspector'
import { PrinterPanel, Icon, type PanelProps } from './PrinterPanel'
import { derivePanel, type Panel } from './panel'
import type { Fleet, Command } from './fixtures'

/** Only these preferences survive a visit. */
type Preferences = { order: string[]; filters: string[]; auto: boolean; size: string }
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
type Modal = { kind: 'stop' | 'issue'; serial: string; start?: string; job?: string }

/** Native focus trapping, cancellation and explicit confirmation. */
function Dialog({
  modal,
  p,
  close,
  stop,
  emergency,
}: {
  modal: Modal
  p: Panel
  close: () => void
  stop: () => void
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
      <div class="flex justify-end gap-2">
        <button onClick={close}>{modal.kind === 'stop' ? 'Cancel' : 'Close'}</button>
        {modal.kind === 'stop' && (
          <button class="urgent" onClick={stop}>
            Stop print
          </button>
        )}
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

/** One serial-keyed snapshot drives the grid, switcher, dialogs and inspector. */
export function App({
  fleet,
  send,
  halt,
}: {
  fleet: Fleet
  send: (serial: string, c: Command) => void
  halt: () => void
}) {
  // User-controlled display options.
  const [prefs, setPrefs] = useState(preferences)
  // The zoomed printer can be outside the saved wall filter.
  const [focus, setFocus] = useState('')
  // Only tab indices survive switching during this visit.
  const [tabs, setTabs] = useState<Record<string, number>>({})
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
  // Use the same selector instance per serial throughout this render.
  const panels: Record<string, Panel> = Object.fromEntries(
    Object.entries(fleet.records).map(([id, r]) => [id, derivePanel(r.tile, r.history, fleet.now)]),
  )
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
  if (!prefs.auto || !(hover || keyboard || touch || modal || focus)) last.current = sorted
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
    .join(' ')
  // Cancel confirmation if the printer or its job changes.
  const target = modal && panels[modal.serial]
  useEffect(() => {
    if (
      modal &&
      (!target ||
        (modal.kind === 'stop' &&
          (!target.controls.includes('stop') ||
            modal.start !== target.t.started_at ||
            modal.job !== target.t.job_name)))
    )
      setModal(null)
  }, [modal, target])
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
    if (focus && !panels[focus]) {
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
  useGrips(!focus && !prefs.auto ? visible.join('|') : '', move)
  return (
    <>
      <span role="status" class="sr-only">
        {notice}
      </span>
      {emergency && (
        <div key="emergency" role="alert" class="emergency urgent">
          {emergency}
        </div>
      )}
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
        <header>
          <div class="flex items-center justify-between gap-2 flex-wrap">
            <h1>Printer wall</h1>
            <div class="flex items-center gap-3">
              <label class="switch">
                Auto-arrange
                <input
                  type="checkbox"
                  role="switch"
                  checked={prefs.auto}
                  onChange={() => setPrefs({ ...prefs, auto: !prefs.auto })}
                />
              </label>
              <label class="size">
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
        <div key="empty" class="empty">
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
          const select = (tab: number) => setTabs({ ...tabs, [id]: tab })
          // Direct actions never fall through to a camera click.
          const open: PanelProps['open'] = (kind) => {
            if (kind === 'stop' || kind === 'issue') {
              halt()
              setModal({ kind, serial: id, start: p.t.started_at, job: p.t.job_name })
            } else {
              if (!focus) origin.current = { serial: id, scroll: window.scrollY }
              if (kind === 'job' || selected) select(0)
              setFocus(id)
            }
          }
          // Share the exact same panel across wall and zoom.
          const props: PanelProps = {
            p,
            focus: selected,
            record: fleet.records[id],
            open,
            send: (c) => send(id, c),
          }
          return (
            <article key={id} data-serial={id} hidden={focus ? !selected : !visible.includes(id)}>
              <PrinterPanel {...props} />
              {!focus && (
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
              {selected && <Inspector {...props} tab={tabs[id] ?? 0} select={select} />}
            </article>
          )
        })}
      </div>
      {modal && target && (
        <Dialog
          modal={modal}
          p={target}
          emergency={emergency}
          close={() => setModal(null)}
          stop={() => {
            if (
              modal.start === target.t.started_at &&
              modal.job === target.t.job_name &&
              target.controls.includes('stop')
            )
              send(modal.serial, { action: 'stop' })
            setModal(null)
          }}
        />
      )}
    </>
  )
}
