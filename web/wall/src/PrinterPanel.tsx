import { useId, useState } from 'preact/hooks'
import { profiles, type Device, type Command } from './panel'
import { rgb } from './modules'
import { Rack } from './Rack'
import { Trace } from './Traces'
import { clock, duration, reading, value, type Panel } from './panel'

/** A shared Phosphor symbol; interactive parents own accessible names. */
export function Icon({ name }: { name: string }) {
  return (
    <svg aria-hidden="true" class="icon">
      <use href={'#' + name} />
    </svg>
  )
}

/** Ignore errors belonging to a retired preview URL. */
export function Preview({ src, compact }: { src: string; compact?: boolean }) {
  // A versioned source changes when the archive changes.
  const [failed, fail] = useState('')
  return failed === src ? (
    <span>Preview unavailable</span>
  ) : (
    <img
      key={src}
      class={compact ? 'preview' : undefined}
      alt={compact ? '' : 'Sliced model'}
      src={src}
      onError={() => fail(src)}
    />
  )
}

/** A single full-size hit target keeps the camera node stable in Focus. */
function Camera({ p, image, open, focus }: { p: Panel; image?: string; open: () => void; focus: boolean }) {
  // The reported identity and job never come from the camera fixture.
  const { t, status, progress } = p
  // Describe the frame with its visible evidence, independently of the action name.
  const id = useId()
  // Live streams and stills share the same image element.
  const live = image === undefined
  // Last-frame age is meaningful only for a retained frame.
  const retained = (status === 'Offline' || status === 'Stale') && image
  return (
    <button
      class="camera"
      onClick={open}
      aria-label={(focus ? 'Show printer details for ' : 'Focus on ') + t.name}
      aria-describedby={id + '-caps ' + id + '-foot' + (!image || retained ? ' ' + id + '-frame' : '')}
    >
      {live ? (
        <>
          <img alt="" data-feed="" hidden decoding="async" />
          <span id={id + '-frame'} class="age feedNote" />
        </>
      ) : image ? (
        <img alt="" src={image} decoding="sync" />
      ) : (
        <span id={id + '-frame'}>{t.camera_reason ?? 'No frame available'}</span>
      )}
      <span id={id + '-caps'} class="caps flex justify-between gap-2">
        <span class="identity" title={t.name}>
          <strong class="truncate">{t.name}</strong> {t.model}
        </span>
        <span class="state">
          <i class={p.light} />
          {status}
        </span>
      </span>
      {retained && (
        <span id={id + '-frame'} class="age">
          Last frame · {reading(t.frame_age_seconds, ' s', 0)}
        </span>
      )}
      <span id={id + '-foot'} class="foot flex items-end justify-between gap-2">
        <span class="min-w-0 text-left">
          <strong title={t.job_name} class="block truncate">
            {p.state === 'Idle' ? '' : t.job_name}
          </strong>
          {progress != null && t.layer_num != null && t.layer_num > 0 && (
            <small>
              Layer {t.layer_num} / {t.total_layers ?? '—'}
            </small>
          )}
        </span>
        {progress != null && (
          <b>
            {progress}
            <small>%</small>
          </b>
        )}
      </span>
    </button>
  )
}

/** Keep segment boundaries at the observed percentages even after reload. */
function Edge({ p }: { p: Panel }) {
  // The unobserved prefix is always neutral.
  const changes = Object.entries(p.colors)
  return (
    <div class="edge" aria-hidden="true">
      <div class="printed" style={{ transform: 'scaleX(' + (p.progress ?? 0) / 100 + ')' }}>
        {changes.map(([start, color]) => (
          <i
            key={start}
            style={{ left: (100 * Number(start)) / Math.max(p.progress ?? 0, 1) + '%', background: color }}
          />
        ))}
      </div>
    </div>
  )
}

/** Swap context without moving telemetry or actions. */
function ContextBand({ p, openIssue, feedback }: { p: Panel; openIssue: () => void; feedback?: string }) {
  // Require current archive evidence before showing a planned surface.
  const { t, state, context, issues } = p
  if (issues.length)
    return (
      <div class="band">
        <button class={'issue ' + (issues[0].rank <= 3 ? 'urgent' : '')} onClick={openIssue}>
          <Icon name="warning-octagon" />
          <span>
            {context}
            {issues.length > 1 ? ' +' + (issues.length - 1) : ''}
            {feedback && <span class="block">{feedback}</span>}
          </span>
        </button>
      </div>
    )
  if (feedback) return <div class="band">{feedback}</div>
  if (state === 'Preparing')
    return (
      <div class="band stack">
        <strong>{context}</strong>
        <div class="heaters">
          {(['nozzle', 'bed'] as const).map((part) => {
            // A positive target is required to show heat progress.
            const actual = t[`${part}_temp`],
              target = t[`${part}_target`]
            return (
              <span key={part} class="capitalize">
                {part} {reading(actual, '', 0)}
                {target != null && target > 0 ? ' / ' + reading(target, '', 0) : ''}
                {actual != null || (target != null && target > 0) ? ' °C' : ''}
                <span class="heatTrack">
                  {target != null && target > 0 && actual != null && (
                    <i
                      style={{
                        clipPath:
                          'inset(0 ' + (100 - Math.min(100, Math.max(0, (100 * actual) / target))) + '% 0 0)',
                      }}
                    />
                  )}
                </span>
              </span>
            )
          })}
        </div>
      </div>
    )
  if (state === 'Idle')
    return (
      <div class="band">
        Nozzle · {value(t.nozzle_diameter, ' mm')} · {t.nozzle_type ?? '—'}
      </div>
    )
  if (state === 'Job check')
    return (
      <div class="band gap-2">
        {t.jobpreview?.job_preview.status === 'ready' && t.jobpreview.job_preview.image_url && (
          <Preview compact src={t.jobpreview.job_preview.image_url} />
        )}
        Required surface · {context ?? '—'}
      </div>
    )
  if (state === 'First layer')
    return (
      <div class="band stack">
        <strong>
          First layer ·{' '}
          {reading(
            t.jobpreview?.job_preview.current
              ? t.jobpreview.job_metadata?.plate?.first_layer_seconds
              : undefined,
            ' s',
            0,
          )}
        </strong>
        {t.platecheck?.first_layer?.state === 'idle' ? 'Inspection after layer 1' : 'Check adhesion'}
      </div>
    )
  if (state === 'Printing')
    return (
      <div class="band timing">
        <span>
          Started<b>{clock(t.started_at)}</b>
        </span>
        <strong>{p.left == null ? '—' : duration(p.left) + ' left'}</strong>
        <span>
          Finish<b>{clock(p.eta, p.now)}</b>
        </span>
      </div>
    )
  return (
    <div class="band">
      {context}
      {p.ended ? ' · Bed ' + reading(t.bed_temp, ' °C', 0) : ''}
    </div>
  )
}

/** Four reserved positions allow missing accessories without layout changes. */
function Readings({ p, record, visible }: PanelProps) {
  return (
    <dl class="readings">
      {[0, 1, 2, 3].map((i) => {
        // Separate the assessment from the time since inspection.
        const [name, formatted] = p.readings[i] ?? ['—', '—']
        // Keep the two chart positions stable as the window fills.
        const [main, age] = name === 'Gadget' ? formatted.split(' · ') : [formatted]
        // The active feeder address includes the unit for multi-AMS printers.
        const slot = name === 'Filament' ? p.slot : undefined
        return (
          <div key={i} data-meter={name}>
            <dt>{name}</dt>
            <dd title={formatted}>
              {slot && rgb(slot) && <i class="swatch" style={{ background: rgb(slot) }} />}
              {main}
              {visible && (name === 'Chamber' || name === 'Power') ? (
                <Trace samples={record.samples} meter={name} />
              ) : (
                <small>
                  {slot?.unit ? 'AMS ' + (slot.unit.id + 1) + ' · ' + (slot.id + 1) : slot ? 'External' : age}
                </small>
              )}
            </dd>
          </div>
        )
      })}
    </dl>
  )
}

/** Actions share the same command adapter in either view. */
export type PanelProps = {
  /** View model for one serial. */
  p: Panel
  /** Transient request state and image. */
  record: Device
  /** Live activity endpoint, absent in the offline entry. */
  history?: typeof import('./live').history
  /** Whether the panel is expanded. */
  focus: boolean
  /** Open the selected job or current issue. */
  open: (kind: 'camera' | 'job' | 'issue' | 'stop' | 'filament') => void
  /** Avoid populating charts for filtered or hidden panels. */
  visible: boolean
  /** The drag handle lives beside the camera, not over a feeder. */
  children?: import('preact').ComponentChildren
  /** A physical address, not an index into the current list. */
  chosen?: string
  /** Open a read-only inspection of this position. */
  inspect: (slot: string, button?: HTMLButtonElement) => void
  /** Send one action for this serial. */
  send: (c: Command) => void
}

/** Keep lamp and speed at fixed positions. */
function Actions({ p, record, open, send }: PanelProps) {
  // Inverse commands never run while a response is pending.
  const { t, action, controls } = p
  // The lamp indicates reported state, not the last click.
  const on = t.chamber_light === 'on'
  // An acknowledgement does not unlock the same action until a report or its deadline.
  const busy = (name: string) => !!record.pending || record.waiting?.includes(name)
  // A pending command cannot block access to inspection.
  const detail = action === 'Details' || action === 'How to fix'
  return (
    <div class="actions">
      <button
        class={'btn primary ' + (action === 'How to fix' ? 'btn-danger' : 'btn-primary')}
        disabled={!detail && (busy(action.toLowerCase()) || !controls.includes(action.toLowerCase()))}
        onClick={() =>
          detail ? open(action === 'Details' ? 'job' : 'issue') : send({ action: action.toLowerCase() })
        }
      >
        <Icon
          name={
            action === 'Pause'
              ? 'pause'
              : action === 'Resume'
                ? 'play'
                : action === 'Details'
                  ? 'info'
                  : 'wrench'
          }
        />
        {action}
      </button>
      {!on && t.chamber_light !== 'off' ? (
        <label class="speed">
          <Icon name="lightbulb" />
          <span>{t.chamber_light === 'flashing' ? 'Flashing' : 'Light'}</span>
          <select
            aria-label={t.name + ' light'}
            value=""
            disabled={busy('light') || !controls.includes('light')}
            onChange={(e) => {
              send({ action: 'light', on: e.currentTarget.value === 'on' })
              e.currentTarget.value = ''
            }}
          >
            <option value="" disabled>
              {t.chamber_light === 'flashing' ? 'Flashing' : 'Light'}
            </option>
            <option value="on">On</option>
            <option value="off">Off</option>
          </select>
        </label>
      ) : (
        <button
          class="btn"
          aria-label={t.name + ' light'}
          aria-pressed={on}
          disabled={busy('light') || !controls.includes('light')}
          onClick={() => send({ action: 'light', on: !on })}
        >
          <Icon name="lightbulb" />
          <span>Light</span>
        </button>
      )}
      <label class="speed">
        <Icon name="gauge" />
        <span class="capitalize">{t.speed_profile ?? 'Speed'}</span>
        <select
          aria-label={t.name + ' speed'}
          value={t.speed_profile ?? ''}
          disabled={busy('speed') || !controls.includes('speed')}
          onChange={(e) => send({ action: 'speed', profile: e.currentTarget.value })}
        >
          {!t.speed_profile && (
            <option value="" disabled>
              Speed
            </option>
          )}
          {profiles.map((profile) => (
            <option key={profile} value={profile}>
              {profile[0].toUpperCase() + profile.slice(1)}
            </option>
          ))}
        </select>
      </label>
    </div>
  )
}

/** Shared keyed panel. The hardware line sits below it, never inside the slots. */
export function PrinterPanel(props: PanelProps) {
  // Use names only for presentation, not as component keys.
  const { p, record, focus, open } = props
  // Keep the current physical state visible even with pending commands.
  const { t } = p
  return (
    <div class="panelColumn">
      <section class="panel card" data-state={p.status} style={{ '--filament': p.color }} aria-label={t.name}>
        <Rack {...props} />
        <div class="viewport">
          <Camera p={p} image={record.image} open={() => open('camera')} focus={focus} />
          {props.children}
        </div>
        <div class="context">
          <Edge p={p} />
          <ContextBand p={p} openIssue={() => open('issue')} feedback={record.feedback} />
        </div>
        <Readings {...props} />
        <Actions {...props} />
        <span class="sr-only" role="status">
          {p.status} {p.issues[0]?.text} {record.feedback}
        </span>
      </section>
      {focus && (
        <div class="hardware flex items-center justify-between gap-2">
          <span>
            {value(t.nozzle_diameter, ' mm')} · {t.nozzle_type ?? '—'}
            <br />
            Wi-Fi {value(t.wifi_signal_dbm, ' dBm')}
          </span>
          <button
            class="danger btn btn-outline-danger"
            disabled={
              !p.controls.includes('stop') ||
              record.pending?.action === 'stop' ||
              record.waiting?.includes('stop')
            }
            onClick={() => open('stop')}
          >
            <Icon name="stop" />
            Stop print
          </button>
        </div>
      )}
    </div>
  )
}
