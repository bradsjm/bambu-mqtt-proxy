import type { ComponentChildren } from 'preact'
import { useId, useLayoutEffect, useRef, useState } from 'preact/hooks'
import { Detail } from './Detail'
import { duration, reading, split, words } from './format'
import { gadget, headline, profiles, times, type Command, type Device, type Panel } from './panel'
import { Heat, Score, Trace } from './Scales'
import { Strip } from './Spools'

/** The three presentations of one mounted printer. */
export type Mode = 'wall' | 'full' | 'detail'

/** Data and actions for one serial, shared by every presentation. */
export type PanelProps = {
  /** View model for one serial. */
  p: Panel
  /** Transient request state and measurements. */
  record: Device
  /** Current presentation. */
  mode: Mode
  /** Live activity endpoint, absent in the offline entry. */
  history?: typeof import('./live').history
  /** Avoid drawing trends for hidden printers. */
  visible: boolean
  /** Open or close this printer, or explain its problems. */
  open: (kind: 'camera' | 'issue' | 'stop') => void
  /** Present while this printer waits for the Stop answer. */
  confirm?: { stop: () => void; close: () => void }
  /** Send one action for this serial. */
  send: (c: Command) => void
  /** The drag handle sits beside the camera button, not inside it. */
  children?: ComponentChildren
}

/** A shared Phosphor symbol; interactive parents own accessible names. */
export function Icon({ name }: { name: string }) {
  return (
    <svg aria-hidden="true" class="icon">
      <use href={'#' + name} />
    </svg>
  )
}

/** Ignore errors belonging to a retired preview URL. */
export function Preview({ p, detail }: { p: Panel; detail?: boolean }) {
  // A versioned source changes when the archive changes.
  const [failed, fail] = useState('')
  const preview = p.t.jobpreview?.job_preview
  // The wall must not show the previous job's model as the current one.
  const src = preview?.status === 'ready' && (detail || preview.current) ? preview.image_url : undefined
  if (!src || failed === src) return null
  return <img key={src} class="preview" alt="Sliced model" src={src} onError={() => fail(src)} />
}

/** A single full-size hit target keeps the camera node stable in every presentation. */
function Camera({ p, record, mode, open }: PanelProps) {
  // The reported identity and job never come from the camera frame.
  const { t, progress } = p
  // Describe the frame with its visible evidence, independently of the action name.
  const id = useId()
  // Live streams and stills share the same image element.
  const live = record.image === undefined
  // Last-frame age is meaningful only for a retained frame.
  const retained = p.tone === 'offline' && record.image
  // Idle printers can still report the previous job.
  const job = p.state === 'Idle' ? undefined : t.job_name
  return (
    <button
      type="button"
      class="camera"
      onClick={() => open('camera')}
      aria-label={mode === 'detail' ? 'Close ' + t.name : 'Open ' + t.name}
      aria-describedby={`${id}-caps ${id}-foot ${id}-frame`}
    >
      {live ? (
        <>
          <img alt="" data-feed="" hidden decoding="async" />
          <span id={id + '-frame'} class="cap feedNote" />
        </>
      ) : record.image ? (
        <>
          <img alt="" src={record.image} decoding="sync" />
          <span id={id + '-frame'} class="cap feedNote">
            {retained && 'Last frame ' + duration(t.frame_age_seconds) + ' ago'}
          </span>
        </>
      ) : (
        <span id={id + '-frame'} class="cap feedNote">
          {t.camera_reason ?? 'No camera image'}
        </span>
      )}
      <span id={id + '-caps'} class="caps">
        <span class="cap identity" title={t.name}>
          <strong>{t.name}</strong> <small>{t.model}</small>
        </span>
        <span class="cap state" title={p.label}>
          <i class="dot" />
          <span>{p.label}</span>
        </span>
      </span>
      <span id={id + '-foot'} class={job ? 'foot' : undefined}>
        {job && (
          <>
            <span>
              <strong title={job}>{job}</strong>
              {t.total_layers != null && (
                <small>
                  {progress != null && t.layer_num
                    ? `Layer ${t.layer_num} of ${t.total_layers}`
                    : t.total_layers + ' layers'}
                </small>
              )}
            </span>
            {progress != null && (
              <b>
                {reading(progress, '')}
                <small>%</small>
              </b>
            )}
          </>
        )}
      </span>
      {(p.running || p.preparing || p.state === 'Paused') && (
        <span class="progress">
          <i style={{ width: (progress ?? 0) + '%' }} />
        </span>
      )}
    </button>
  )
}

/** One label, value and scale. */
export function Cell({
  name,
  children,
  scale,
  title,
}: {
  name: string
  children: ComponentChildren
  scale: ComponentChildren
  title?: string
}) {
  return (
    <div title={title} data-reading={name}>
      <dt>{name}</dt>
      <dd>{children}</dd>
      <dd class="scale">{scale}</dd>
    </div>
  )
}

/** Measurements with a scale. A module that is not installed has no cell. */
export function Readings({ p, record, visible, children }: PanelProps) {
  // Nozzle and bed are present on every printer.
  const { t } = p
  // Gadget always supplies words, and a score when it has one.
  const result = t.detection && gadget(t.detection)
  return (
    <dl class="readings">
      {(['Nozzle', 'Bed'] as const).map((name) => {
        // Zero means that the heater is off, not a target.
        const actual = name === 'Nozzle' ? t.nozzle_temp : t.bed_temp,
          target = name === 'Nozzle' ? t.nozzle_target : t.bed_target
        // At the target, the mark on the bar is enough.
        const heating = actual != null && !!target && target - actual > 3
        return (
          <Cell
            key={name}
            name={name}
            title={reading(actual, ' °C') + (target ? ', target ' + reading(target, ' °C') : '')}
            scale={<Heat meter={name} actual={actual} target={target} />}
          >
            {reading(actual, heating ? '' : '°')}
            {heating && <small>/{reading(target)}</small>}
          </Cell>
        )
      })}
      {t.chamber_temp != null && (
        <Cell name="Chamber" scale={<Heat meter="Chamber" actual={t.chamber_temp} />}>
          {reading(t.chamber_temp)}
        </Cell>
      )}
      {t.pandapwr && (
        <Cell name="Power" scale={visible && <Trace meter="Power" samples={record.samples} />}>
          {reading(t.pandapwr.power_w, ' W')}
        </Cell>
      )}
      {result && (
        <Cell
          name="Gadget"
          title={result.score ? `${result.text}, ${result.score} of 10` : result.text}
          scale={<Score result={result} />}
        >
          <span class={result.band ? undefined : 'word'}>{result.text}</span>
        </Cell>
      )}
      {children}
    </dl>
  )
}

/** Keep the leading problem visible and open the complete report. */
export function Issue({ p, open }: Pick<PanelProps, 'p' | 'open'>) {
  // Informational findings must not look like a fault.
  const issue = p.issues[0]
  if (!issue) return null
  // The first sentence states the problem and the rest is guidance.
  const [problem, guidance] = split(issue.text)
  return (
    <button
      type="button"
      class="issue"
      data-level={issue.rank === 0 ? 'urgent' : issue.rank < 6 ? 'warning' : 'info'}
      onClick={() => open('issue')}
    >
      <Icon name={issue.rank < 6 ? 'warning' : 'info'} />
      <span>
        <strong>{problem}</strong>
        {guidance && <span>{guidance}</span>}
        {p.issues.length > 1 && <span>{p.issues.length - 1} more</span>}
      </span>
    </button>
  )
}

/** Keep pause, lamp, speed and stop at fixed positions. */
export function Actions({ p, record, confirm, open, send }: PanelProps) {
  // The lamp shows its reported state, not the last click.
  const { t, controls } = p,
    on = t.chamber_light === 'on'
  // An acknowledgement does not unlock the same action until a report or its deadline.
  const busy = (name: string) => !!record.pending || !!record.waiting?.includes(name)
  // Resume replaces Pause only when the printer offers it.
  const motion = controls.includes('resume') || p.state === 'Paused' ? 'resume' : 'pause'
  // The question replaces the buttons, so return the focus that it took.
  const stop = useRef<HTMLButtonElement>(null),
    keep = useRef<HTMLButtonElement>(null),
    asked = useRef(false)
  useLayoutEffect(() => {
    if (confirm && !asked.current) keep.current?.focus({ preventScroll: true })
    // Do not take the focus from a control that the user has since chosen.
    if (!confirm && asked.current && document.activeElement === document.body)
      stop.current?.focus({ preventScroll: true })
    asked.current = !!confirm
  }, [!!confirm])
  if (confirm)
    return (
      <div key="confirm" class="confirm" role="group" aria-label={'Stop print on ' + t.name}>
        <span>
          <strong>Stop this print?</strong> You can't resume it.
        </span>
        <button type="button" class="act danger" onClick={confirm.stop}>
          Stop print
        </button>
        {/* Keep printing covers the column where Stop was, so a double tap cannot stop the print. */}
        <button type="button" class="act" ref={keep} onClick={confirm.close}>
          Keep printing
        </button>
      </div>
    )
  return (
    <div key="actions" class="actions">
      <button
        type="button"
        class={'act motion' + (motion === 'resume' ? ' primary' : '')}
        disabled={busy(motion) || !controls.includes(motion)}
        onClick={() => send({ action: motion })}
      >
        <Icon name={motion === 'resume' ? 'play' : 'pause'} />
        {motion === 'resume' ? 'Resume' : 'Pause'}
      </button>
      {!on && t.chamber_light !== 'off' ? (
        <label class="act light">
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
              Light
            </option>
            <option value="on">On</option>
            <option value="off">Off</option>
          </select>
        </label>
      ) : (
        <button
          type="button"
          class="act light"
          aria-label={t.name + ' light'}
          aria-pressed={on}
          disabled={busy('light') || !controls.includes('light')}
          onClick={() => send({ action: 'light', on: !on })}
        >
          <Icon name="lightbulb" />
          Light
        </button>
      )}
      <label class="act speed">
        <Icon name="gauge" />
        <span>{t.speed_profile ? words(t.speed_profile) : 'Speed'}</span>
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
              {words(profile)}
            </option>
          ))}
        </select>
      </label>
      <button
        type="button"
        class="act stop"
        ref={stop}
        disabled={
          !controls.includes('stop') || record.pending?.action === 'stop' || record.waiting?.includes('stop')
        }
        onClick={() => open('stop')}
      >
        <Icon name="stop" />
        Stop
      </button>
    </div>
  )
}

/** Time first, with a command outcome in place of the finish time. */
export function Headline({ p, record }: Pick<PanelProps, 'p' | 'record'>) {
  // The status region announces the outcome, so this copy is only visual.
  const [now, detail] = headline(p)
  return (
    <div class="headline">
      <strong>{now}</strong>
      <span class={record.feedback ? 'feedback' : 'muted'}>{record.feedback || detail}</span>
    </div>
  )
}

/** Everything needed to run a printer without opening it. */
function WallBody(props: PanelProps) {
  // Old measurements must not look current.
  const { p } = props
  return (
    <div class="body">
      <Issue {...props} />
      <div class="now">
        <Headline {...props} />
        <Preview p={p} />
      </div>
      {p.status !== 'Offline' && (
        <div class="measures">
          <Readings {...props} children={undefined} />
          <Strip p={p} />
        </div>
      )}
      <Actions {...props} />
    </div>
  )
}

/** Large times for a shared display, with the controls one step away. */
function FullBody(props: PanelProps) {
  const { p, record, confirm, open, send } = props,
    { t } = p
  // Keep the display readable until someone asks for the controls.
  const [controls, show] = useState(false)
  // Only a stopped print or a serious fault replaces the finish time.
  const loud = p.issues.length > 0 && (p.issues[0].rank <= 3 || p.state === 'Paused')
  // The question must stay reachable after a poll changes the state.
  const expanded = controls || !!confirm
  const toggle = p.tone !== 'offline' && (
    <button
      type="button"
      class="toggle"
      aria-label={t.name + ' controls'}
      aria-expanded={expanded}
      onClick={() => {
        confirm?.close()
        show(!expanded)
      }}
    >
      <Icon name={expanded ? 'x' : 'sliders-horizontal'} />
    </button>
  )
  return (
    <div
      class="body"
      data-loud={loud ? (p.issues[0].rank === 0 ? 'urgent' : 'warning') : undefined}
    >
      {expanded ? (
        <div class="withToggle">
          <Actions {...props} />
          {toggle}
        </div>
      ) : loud ? (
        <>
          <Issue p={p} open={open} />
          <div class="withToggle">
            {p.controls.includes('resume') ? (
              <button
                type="button"
                class="act primary"
                disabled={!!record.pending || record.waiting?.includes('resume')}
                onClick={() => send({ action: 'resume' })}
              >
                <Icon name="play" />
                Resume
              </button>
            ) : (
              /* The camera already names the state of a printer with no finish time. */
              <strong>{p.left == null ? '' : headline(p)[0]}</strong>
            )}
            {toggle}
          </div>
        </>
      ) : (
        <>
          <Issue p={p} open={open} />
          <div class="times">
            {times(p).map(([label, value]) => (
              <div key={label}>
                <span>{label}</span>
                <strong>{value}</strong>
              </div>
            ))}
            {toggle}
          </div>
        </>
      )}
      {record.feedback && <div class="feedback">{record.feedback}</div>}
      {!loud && p.tone !== 'offline' && <Readings {...props} children={undefined} />}
    </div>
  )
}

/** One keyed printer. The camera stays first so its connection survives every change. */
export function PrinterPanel(props: PanelProps) {
  const { p, record, mode } = props
  return (
    <>
      <div class="viewport">
        <Camera {...props} />
        {props.children}
      </div>
      {mode === 'detail' ? (
        <Detail {...props} />
      ) : mode === 'full' ? (
        <FullBody {...props} />
      ) : (
        <WallBody {...props} />
      )}
      <span class="sr-only" role="status">
        {p.label} {p.issues[0]?.text} {record.feedback}
      </span>
    </>
  )
}
