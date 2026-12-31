import { render } from 'preact'
import { App, type Display } from './App'
import { cause, history, poll, stale, update } from './live'
import { cameras, limit } from './feeds'
import { commands } from './commands'
import type { Snapshot } from './panel'

/** URL settings are local to this visit. */
const query = new URLSearchParams(location.search)
/** Only visible pages can hold a screen lock. */
let wanted = false,
  requesting = false
/** A released lock must not outlive the page or preference. */
let lock: WakeLockSentinel | undefined
/** Keep a denied display request separate from printer state. */
let displayError = ''
/** Reacquire on visibility, not on every status update. */
async function wake() {
  if (!('wakeLock' in navigator)) return
  if (!wanted || document.hidden) {
    await lock?.release()
    lock = undefined
    return
  }
  if (requesting || lock) return
  requesting = true
  try {
    // The page may have become hidden during the permission request.
    const acquired = await navigator.wakeLock.request('screen')
    if (!wanted || document.hidden) await acquired.release()
    else {
      lock = acquired
      acquired.addEventListener(
        'release',
        () => {
          if (lock === acquired) lock = undefined
        },
        { once: true },
      )
    }
  } catch (e) {
    displayError = 'Cannot keep screen awake: ' + cause(e)
    draw()
  } finally {
    requesting = false
  }
}
document.addEventListener('visibilitychange', wake)
/** Browser-only controls never enter the simulator entry. */
const display: Display = {
  query,
  limit,
  kiosk: query.get('kiosk') === '1',
  sync: cameras(),
  awake(on) {
    wanted = on
    void wake()
  },
  tools: (awake, change) => (
    <>
      {'wakeLock' in navigator && (
        <label>
          Keep screen awake
          <input
            type="checkbox"
            checked={awake}
            onChange={(e) => {
              displayError = ''
              change(e.currentTarget.checked)
            }}
          />
        </label>
      )}
      {document.fullscreenEnabled && (
        <button
          onClick={async () => {
            try {
              if (document.fullscreenElement) await document.exitFullscreen()
              else await document.documentElement.requestFullscreen()
              displayError = ''
            } catch (e) {
              displayError = 'Full screen unavailable: ' + cause(e)
            }
            draw()
          }}
        >
          {document.fullscreenElement ? 'Exit full screen' : 'Enter full screen'}
        </button>
      )}
      {displayError && <p role="status">{displayError}</p>}
    </>
  ),
}
/** One authoritative fleet; the command layer decorates it but never changes printer evidence. */
let fleet: Snapshot = { now: Date.now(), records: {}, condition: 'Waiting for status' }
/** Dispatch and poll callbacks share one serial-keyed view. */
function draw() {
  render(
    <App fleet={controls.present(fleet)} send={controls.send} display={display} history={history} />,
    document.querySelector('main')!,
  )
}
/** Each write records the last poll that started before dispatch. */
const controls = commands(
  () => fleet,
  () => reader.generation(),
  () => void reader.refresh(),
  draw,
)
/** Replace missing printers only after a complete, valid read. */
const reader = poll(
  (tiles, generation) => {
    fleet = update(fleet, tiles, Date.now())
    controls.observe(fleet, generation)
    draw()
  },
  (error) => {
    fleet = stale(fleet, error)
    controls.observe(fleet, reader.generation())
    draw()
  },
)
draw()
