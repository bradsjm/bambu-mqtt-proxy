import { render } from 'preact'
import { useEffect, useReducer, useState } from 'preact/hooks'
import { App } from './App'
import { Icon } from './PrinterPanel'
import { steps, conditions, command, sample, type Fleet } from './fixtures'
import type { Command } from './panel'

/** A seek replaces the recorded evidence and invalidates earlier simulated replies. */
type Event = { step: number; condition: string } | { serial: string; request: Command; reply?: boolean }
/** Local actions update only fixture data. */
function reduce(f: Fleet, e: Event) {
  return 'step' in e ? sample(e.step, e.condition) : command(f, e.serial, e.request, e.reply)
}

/** Keep developer transport separate from actual panel interactions. */
function Simulator() {
  // A single authoritative fleet snapshot, including in-flight local actions.
  const [fleet, dispatch] = useReducer(reduce, 4, sample)
  // Playback is deliberately opt-in.
  const [playing, play] = useState(false)
  // Allow only one timer to advance the recorded sample.
  const { step, condition } = fleet
  useEffect(() => {
    if (!playing) return
    if (step === steps.length - 1) {
      play(false)
      return
    }
    // Cancel advancement on pause, dialog or seek.
    const timer = setTimeout(() => dispatch({ step: step + 1, condition }), 3400)
    return () => clearTimeout(timer)
  }, [playing, step, condition])
  // Dispatch and report are separate events, even for the simulator.
  function send(serial: string, request: Command) {
    play(false)
    dispatch({ serial, request })
    setTimeout(() => dispatch({ serial, request, reply: true }), 400)
  }
  // Jumping to a recording cancels outstanding effects by identity.
  function seek(next: number, mode = condition) {
    play(false)
    dispatch({ step: next, condition: mode })
  }
  return (
    <>
      <div class="transport">
        <strong>Atlas simulator</strong>
        <select aria-label="Sample stage" value={step} onChange={(e) => seek(Number(e.currentTarget.value))}>
          {steps.map((label, i) => (
            <option key={label} value={i}>
              {i + 1} · {label}
            </option>
          ))}
        </select>
        <select
          aria-label="Sample condition"
          value={condition}
          onChange={(e) => seek(step, e.currentTarget.value)}
        >
          {conditions.map((c) => (
            <option key={c}>{c}</option>
          ))}
        </select>
        <div class="flex gap-1">
          <button aria-label="Reset sample" onClick={() => seek(0, 'Normal')}>
            <Icon name="arrow-counter-clockwise" />
          </button>
          <button aria-label="Previous stage" disabled={!step} onClick={() => seek(step - 1)}>
            <Icon name="arrow-left" />
          </button>
          <button
            class="play"
            onClick={() => {
              if (!playing && step === 10) seek(0, 'Normal')
              play(!playing)
            }}
          >
            <Icon name={playing ? 'pause' : 'play'} />
            {playing ? 'Pause demo' : 'Play demo'}
          </button>
          <button aria-label="Next stage" disabled={step === 10} onClick={() => seek(step + 1)}>
            <Icon name="arrow-right" />
          </button>
        </div>
      </div>
      <App fleet={fleet} send={send} halt={() => play(false)} />
    </>
  )
}
render(<Simulator />, document.querySelector('main')!)
