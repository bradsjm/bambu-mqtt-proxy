import { cause } from './live'
import { findings, type Tile } from './modules'
import { derivePanel, profiles, sameJob, type Command, type Snapshot } from './panel'

/** One request and its subsequent evidence are bound to the original target. */
type Effect = {
  /** Exact dispatch intent, including the desired switch state. */
  command: Command
  /** Original job, session and serial. */
  target: Tile
  /** Exclude responses from polls already in flight. */
  generation: number
  /** Present until the HTTP result or cancellation. */
  controller?: AbortController
  /** Confirmation deadline starts after dispatch acknowledgement. */
  until?: number
  /** One timer tracks either the confirmation deadline or the final notice. */
  timer?: number
  /** Operator feedback persists through telemetry refreshes. */
  message: string
  /** Explicitly rejected or disconnected requests cannot establish recovery. */
  retired?: boolean
}

/** No negative state predicate is proof that a printer complied. */
export function matchesEffect(before: Tile, c: Command, t: Tile) {
  if (!t.connected || before.serial !== t.serial) return false
  if (c.action === 'light') return t.chamber_light === (c.on ? 'on' : 'off')
  if (c.action === 'monitor') return t.detection?.enabled === c.on && t.detection?.session_id === c.token
  if (!sameJob(before, t)) return false
  switch (c.action) {
    case 'pause':
      return t.print_state === 'PAUSE' || t.print_state === 'PAUSED'
    case 'resume':
      return t.print_state === 'RUNNING' && !findings(t).some((i) => i.rank <= 3)
    case 'stop':
      return t.print_state === 'FINISH' || t.print_state === 'FAILED'
    case 'speed':
      return ['RUNNING', 'PAUSED', 'PAUSE'].includes(t.print_state ?? '') && t.speed_profile === c.profile
    default:
      return false
  }
}

/** Display command names separately from the wire spelling. */
function label(action: string) {
  return (
    {
      pause: 'Pause',
      resume: 'Resume',
      light: 'Light change',
      stop: 'Stop',
      speed: 'Speed change',
      monitor: 'Monitoring change',
    } as Record<string, string>
  )[action]
}

/** Direct the operator to the system that owns the requested change. */
function check(action: string) {
  return action === 'monitor' ? 'Check the proxy.' : 'Check the printer.'
}

/** Track writes outside the immutable status snapshot. Only a report changes an action's state. */
export function commands(
  current: () => Snapshot,
  generation: () => number,
  refresh: () => void,
  draw: () => void,
) {
  // The map is bounded by printer count and the six supported actions.
  const effects = new Map<string, Map<string, Effect>>()
  /** Remove both request ownership and confirmation work before aborting. */
  function discard(group: Map<string, Effect>, action: string) {
    // Aborting cannot recall an already published printer command.
    const old = group.get(action)
    group.delete(action)
    old?.controller?.abort()
    clearTimeout(old?.timer)
  }
  /** Give final feedback a reading window without permanently replacing telemetry. */
  function expire(group: Map<string, Effect>, e: Effect) {
    clearTimeout(e.timer)
    e.timer = window.setTimeout(() => {
      if (group.get(e.command.action) !== e) return
      discard(group, e.command.action)
      draw()
    }, 15000)
  }
  /** Disable only commands still in flight or awaiting their own effect. */
  function present(fleet: Snapshot): Snapshot {
    // Never mutate evidence or carry a retired printer across a refresh.
    const records = { ...fleet.records }
    for (const [id, group] of effects) {
      // Newer actions should not hide unconfirmed earlier actions.
      const items = Array.from(group.values())
      if (!items.length || !Object.hasOwn(records, id)) continue
      records[id] = {
        ...records[id],
        pending: items.find((v) => v.controller)?.command,
        waiting: items.filter((v) => v.until && v.until > Date.now()).map((v) => v.command.action),
        feedback: items.map((v) => v.message).join(' '),
      }
    }
    return { ...fleet, records }
  }
  /** Reject effects after a lost observation, a new job, or a changed session. */
  function observe(fleet: Snapshot, poll: number) {
    for (const [id, group] of effects) {
      // A removed target cannot inherit replies when re-added.
      if (!Object.hasOwn(fleet.records, id)) {
        for (const action of group.keys()) discard(group, action)
        effects.delete(id)
        continue
      }
      // All pending actions see the same connected report.
      const { tile: t, history } = fleet.records[id]
      for (const [action, e] of group) {
        // Job-independent lamp commands do not require a print start.
        const changed =
          action === 'light'
            ? false
            : action === 'monitor'
              ? e.command.token !== t.detection?.session_id
              : e.target.started_at !== t.started_at ||
                e.target.job_name !== t.job_name ||
                (t.progress != null && e.target.progress != null && t.progress < e.target.progress)
        if (changed) {
          discard(group, action)
          continue
        }
        if (e.retired) continue
        if (!t.connected || history.stale) {
          e.controller?.abort()
          e.controller = undefined
          e.until = undefined
          e.retired = true
          e.message = label(action) + ' not confirmed. ' + check(action)
          expire(group, e)
          continue
        }
        if (poll <= e.generation || e.controller) continue
        if (matchesEffect(e.target, e.command, t)) discard(group, action)
      }
      if (!group.size) effects.delete(id)
    }
  }
  /** Fire a single user-initiated request. Never replay a write on a retry. */
  async function send(id: string, c: Command) {
    // Recheck the latest evidence, even when a modal was already open.
    const fleet = current()
    if (document.hidden || !Object.hasOwn(fleet.records, id)) return
    // Do not allow an old callback to bypass UI availability.
    const { tile: t, history } = fleet.records[id]
    if (!t.connected || history.stale) return
    // Capture the desired effect before crossing the async boundary.
    const { action, profile, token, on } = c
    // Detection uses a separate session contract and endpoint.
    const monitor = action === 'monitor'
    if (monitor) {
      // Never reinterpret an old token as a request for a new session.
      const d = t.detection
      if (
        !d ||
        d.suspended ||
        ['blocked', 'unsupported'].includes(d.state) ||
        d.session_id !== token ||
        typeof on !== 'boolean' ||
        d.enabled === on
      )
        return
    } else if (
      !label(action) ||
      !derivePanel(t, history, fleet.now).controls.includes(action) ||
      (action === 'light' && typeof on !== 'boolean') ||
      (action === 'speed' && !profiles.includes(profile ?? ''))
    )
      return
    // All decisions before fetch are synchronous, including Stop supersession.
    const group = effects.get(id) ?? new Map<string, Effect>()
    // Only Stop may preempt a different request.
    const active = Array.from(group.values()).find((e) => e.controller)
    if (active && (action !== 'stop' || active.command.action === 'stop')) return
    if ((group.get(action)?.until ?? 0) > Date.now()) return
    if (active) discard(group, active.command.action)
    // A newer intent replaces its own previous error or late expectation.
    discard(group, action)
    effects.set(id, group)
    // Distinct identities protect against a late completion for the same action.
    const controller = new AbortController()
    // Use the requested profile or switch value, not a toggled future reading.
    const body = monitor
      ? { enabled: on, session_id: token ?? '' }
      : action === 'light'
        ? { action, on }
        : action === 'speed'
          ? { action, profile }
          : { action }
    // Save a stable label for errors and delayed responses.
    const name = label(action)
    // Response handling checks identity again after reading the body.
    const e: Effect = {
      command: c,
      target: t,
      generation: generation(),
      controller,
      message: 'Sending ' + name.toLowerCase() + '…',
    }
    group.set(action, e)
    draw()
    try {
      // Redirects must not repeat a write.
      const res = await fetch((monitor ? '/detection/' : '/control/') + encodeURIComponent(id), {
        method: monitor ? 'PUT' : 'POST',
        mode: 'same-origin',
        redirect: 'error',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10000)]),
      })
      // An unreadable success is not an acknowledgement.
      const data = await res.json().catch(() => null)
      if (group.get(action) !== e || controller.signal.aborted) return
      if (!res.ok) {
        e.retired = true
        e.message =
          name + ' not sent: ' + (typeof data?.error === 'string' ? data.error : 'HTTP ' + res.status)
        if (monitor && res.status === 409) refresh()
      } else {
        if (
          res.status !== 200 ||
          (monitor
            ? data?.enabled !== on
            : data?.serial !== id || data.action !== action || data.sent !== true)
        )
          throw Error('invalid proxy response')
        if (action === 'stop') for (const other of ['pause', 'resume', 'speed']) discard(group, other)
        if (action === 'resume' || action === 'pause')
          discard(group, action === 'resume' ? 'pause' : 'resume')
        e.until = Date.now() + 15000
        e.message = name + ' sent. Waiting for confirmation.'
        e.timer = window.setTimeout(() => {
          if (group.get(action) !== e || e.retired) return
          e.message = name + ' not confirmed after 15 s. ' + check(action)
          expire(group, e)
          draw()
        }, 15000)
      }
    } catch (err) {
      if (group.get(action) !== e || controller.signal.aborted) return
      e.message = name + ' not confirmed: ' + cause(err) + '. ' + check(action)
    }
    e.controller = undefined
    if (!e.until) expire(group, e)
    draw()
  }
  return { send, present, observe }
}
