/** Round a measurement for display. A missing value never becomes zero. */
export function reading(n: number | null | undefined, unit = '°', digits = 0) {
  return n == null || !Number.isFinite(n) ? '—' : Number(n.toFixed(digits)) + unit
}

/** Keep one decimal only for the small weights where it matters. */
export function grams(n?: number) {
  return reading(n, ' g', n != null && n < 10 ? 1 : 0)
}

/** Show whole minutes from one minute, and at most the two largest units. */
export function duration(seconds?: number) {
  if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return '—'
  if (Math.round(seconds) < 60) return Math.round(seconds) + 's'
  // Round once so that carried minutes also carry into hours and days.
  const minutes = Math.round(seconds / 60),
    hours = Math.floor(minutes / 60),
    days = Math.floor(hours / 24)
  if (days) return days + 'd' + (hours % 24 ? ' ' + (hours % 24) + 'h' : '')
  return hours ? hours + 'h ' + String(minutes % 60).padStart(2, '0') + 'm' : minutes + 'm'
}

/** Local 24-hour time. */
export function clock(time?: number | string) {
  return time == null ? '—' : new Date(time).toTimeString().slice(0, 5)
}

/** Name a day relative to now, or return nothing for today. */
export function day(time: number | string, now: number) {
  // Compare calendar dates so that daylight-saving changes cannot shift the day.
  const index = (d: Date) => Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()) / 86400000
  // Positive offsets are finish estimates; negative offsets are past events.
  const date = new Date(time),
    offset = index(date) - index(new Date(now))
  if (!offset) return ''
  if (offset === 1) return 'tomorrow'
  if (offset === -1) return 'yesterday'
  return offset > 0 && offset < 7
    ? date.toLocaleDateString(undefined, { weekday: 'long' })
    : date.toLocaleDateString(undefined, { day: 'numeric', month: 'short' })
}

/** Add the day to a time that is not today. */
export function when(time: number | string, now: number) {
  return (day(time, now) + ' ' + clock(time)).trim()
}

/** Firmware, slicer and Gadget names that do not read well as plain words. */
const names: Record<string, string> = {
  heatbed_preheating: 'Heating bed',
  heating_hotend: 'Heating nozzle',
  auto_bed_leveling: 'Leveling bed',
  textured_plate: 'Textured PEI',
  hot_plate: 'High-temperature plate',
  supertack_plate: 'SuperTack plate',
  awaiting_reports: 'Awaiting printer reports',
  api_retrying: 'Retrying Gadget',
  request_invalid: 'Gadget rejected the request',
  user_disabled: 'Turned off by the user',
  pause_unconfirmed: 'Pause not confirmed by the printer',
}

/** Present a wire identifier as a sentence-case label. */
export function words(name?: string) {
  if (!name) return '—'
  return Object.hasOwn(names, name) ? names[name] : name[0].toUpperCase() + name.slice(1).replaceAll('_', ' ')
}

/** Separate a report's first sentence from the guidance after it. */
export function split(text: string) {
  // A decimal point has no following space, so measurements stay intact.
  const match = /^(.+?)[.!?]\s+(\S.*)$/s.exec(text)
  return match ? [match[1], match[2]] : [text.replace(/\.$/, ''), '']
}
