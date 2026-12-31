import { useId } from 'preact/hooks'
import { frame, profiles, type Sample, type Command } from './fixtures'
import { rgb, spools } from './modules'
import { clock, duration, value, type Panel } from './panel'

/** A shared Phosphor symbol; interactive parents own accessible names. */
export function Icon({ name }: { name: string }) {
  return (
    <svg aria-hidden="true" class="icon">
      <use href={'#' + name} />
    </svg>
  )
}

/** A single full-size hit target keeps the camera node stable in Focus. */
function Camera({ p, image, open, focus }: { p: Panel; image: string; open: () => void; focus: boolean }) {
  // The reported identity and job never come from the camera fixture.
  const { t, status, progress } = p
  // Describe the frame with its visible evidence, independently of the action name.
  const id = useId()
  // Last-frame age is meaningful only for a retained frame.
  const retained = (status === 'Offline' || status === 'Stale') && image
  return (
    <button
      class="camera"
      onClick={open}
      aria-label={(focus ? 'Show job for ' : 'Focus on ') + t.name}
      aria-describedby={id + '-caps ' + id + '-foot' + (!image || retained ? ' ' + id + '-frame' : '')}
    >
      {image ? (
        <img alt="" src={frame(image)} decoding="sync" />
      ) : (
        <span id={id + '-frame'}>{t.camera_reason ?? 'No frame available'}</span>
      )}
      <span id={id + '-caps'} class="caps flex justify-between gap-2">
        <span class="identity" title={t.name}>
          <strong class="truncate">{t.name}</strong> {t.model}
        </span>
        <span class="state">
          <i />
          {status}
        </span>
      </span>
      {retained && (
        <span id={id + '-frame'} class="age">
          Last frame · {value(t.frame_age_seconds, ' s')}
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
      <div class="progress" style={{ transform: 'scaleX(' + (p.progress ?? 0) / 100 + ')' }}>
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
  if (issues.length && (!feedback || issues[0].rank <= 3))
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
                {part} {value(actual, '°')}
                {target != null && target > 0 && (
                  <>
                    {' '}
                    / {target}°{actual != null && <progress max={target} value={actual} />}
                  </>
                )}
              </span>
            )
          })}
        </div>
      </div>
    )
  if (state === 'Idle')
    return (
      <div class="band justify-between">
        <span>Nozzle · {value(t.nozzle_diameter, ' mm')}</span>
        <span class="flex items-center gap-1">
          {spools(t)
            .filter((s) => s.loaded)
            .map((s) => (
              <i
                key={s.label}
                title={s.label + ' · ' + (s.material ?? 'Loaded')}
                class="swatch"
                style={{ background: rgb(s) }}
              />
            ))}
        </span>
      </div>
    )
  if (state === 'Job check')
    return (
      <div class="band gap-2">
        <img class="preview" alt="" src={frame('render')} />
        Required surface · {context ?? '—'}
      </div>
    )
  if (state === 'First layer')
    return (
      <div class="band stack">
        <strong>
          First layer ·{' '}
          {value(
            t.jobpreview?.job_preview.current
              ? t.jobpreview.job_metadata?.plate?.first_layer_seconds
              : undefined,
            ' s',
          )}
        </strong>
        {t.platecheck?.first_layer?.state === 'idle' ? 'Inspection after layer 1' : 'Check adhesion'}
      </div>
    )
  if (state === 'Printing')
    return (
      <div class="band timeline">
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
      {p.ended ? ' · Bed ' + value(t.bed_temp, '°') : ''}
    </div>
  )
}

/** Four reserved positions allow missing accessories without layout changes. */
function Readings({ p }: { p: Panel }) {
  return (
    <dl class="readings">
      {[0, 1, 2, 3].map((i) => (
        <div key={i}>
          <dt>{p.readings[i]?.[0] ?? '—'}</dt>
          <dd>{p.readings[i]?.[1] ?? '—'}</dd>
        </div>
      ))}
    </dl>
  )
}

/** Actions share the same command adapter in either view. */
export type PanelProps = {
  /** View model for one serial. */
  p: Panel
  /** Transient request state and image. */
  record: Sample
  /** Whether the panel is expanded. */
  focus: boolean
  /** Open the selected job or current issue. */
  open: (kind: 'camera' | 'job' | 'issue' | 'stop') => void
  /** Send one local action. */
  send: (c: Command) => void
}

/** Keep lamp and speed at fixed positions. */
function Actions({ p, record, open, send }: PanelProps) {
  // Inverse commands never run while a response is pending.
  const { t, action, controls } = p
  // The lamp indicates reported state, not the last click.
  const on = t.chamber_light === 'on'
  // A pending command cannot block access to inspection.
  const detail = action === 'Details' || action === 'How to fix'
  return (
    <div class="actions">
      <button
        class="primary"
        disabled={!detail && (!!record.pending || !controls.includes(action.toLowerCase()))}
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
      <button
        aria-label={t.name + ' light'}
        aria-pressed={on}
        disabled={!!record.pending || !controls.includes('light')}
        onClick={() => send({ action: 'light' })}
      >
        <Icon name="lightbulb" />
        <span>Light</span>
      </button>
      <label class="speed">
        <Icon name="gauge" />
        <span class="capitalize">{t.speed_profile ?? 'Speed'}</span>
        <select
          aria-label={t.name + ' speed'}
          value={t.speed_profile ?? ''}
          disabled={!!record.pending || !controls.includes('speed')}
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
      <section class="panel" data-state={p.status} style={{ '--accent': p.accent }} aria-label={t.name}>
        <Camera p={p} image={record.image} open={() => open('camera')} focus={focus} />
        <Edge p={p} />
        <ContextBand p={p} openIssue={() => open('issue')} feedback={record.feedback} />
        <Readings p={p} />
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
            class="danger"
            disabled={!p.controls.includes('stop') || record.pending?.action === 'stop'}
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
