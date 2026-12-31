import { cause } from './live'
import { duration } from './format'
import type { Panel } from './panel'

/** HTTP/1 needs connections for status, snapshots and controls. */
const multiplexed = /^h[23]/.test(
  (performance.getEntriesByType('navigation')[0] as PerformanceNavigationTiming)?.nextHopProtocol,
)
/** A missing protocol is treated as HTTP/1. */
export const limit = multiplexed ? 16 : 4

/** Resources are owned by the mounted image, not by its current grid position. */
class Feed {
  /** The current allocation, independent of image readiness. */
  mode = ''
  /** Intersection alone cannot detect a filtered or disconnected tile. */
  visible = false
  /** Current demand is updated after the grid commits. */
  active = false
  /** Keep a visible camera through status loss, marking its last known frame age. */
  stale = false
  /** A changed sequence identifies a fresh source frame. */
  seq?: number
  /** Source time from status, not time of the latest successful poll. */
  captured?: number
  /** Last successfully decoded still. */
  still = 0
  /** At most one retained blob per mounted camera. */
  url = ''
  /** Set while a snapshot is in flight. */
  request?: AbortController
  /** A failed stream waits before reconnecting. */
  retry = 0
  /** Retry delay doubles after consecutive failures. */
  delay = 5000
  /** Oldest eligible request gets the next HTTP/1 connection. */
  requested = 0
  /** Distinguish failed loads from an open connection awaiting a frame. */
  error = ''
  /** Keep one camera element through changes in mode. */
  constructor(
    readonly img: HTMLImageElement,
    readonly path: string,
    readonly box: HTMLElement,
  ) {}

  /** Release connections before reallocating their slots. */
  stop() {
    this.request?.abort()
    this.request = undefined
    this.img.onload = this.img.onerror = null
    this.img.removeAttribute('src')
    if (this.url) URL.revokeObjectURL(this.url)
    this.url = this.mode = this.error = ''
    this.requested = this.still = this.retry = 0
    this.delay = 5000
  }

  /** Multipart responses belong to the original image in both views. */
  stream() {
    this.retry = 0
    this.img.onload = () => {
      this.delay = 5000
      this.error = ''
      if (this.img.hidden) {
        this.img.hidden = false
        this.note('')
      }
    }
    this.img.onerror = () => {
      this.error = 'Stream interrupted. Retrying…'
      this.retry = Date.now() + this.delay
      this.delay = Math.min(60000, this.delay * 2)
      this.img.hidden = true
      this.note(this.error)
    }
    this.img.src = this.path + '/stream?start=' + Date.now()
  }

  /** Decode offscreen, then swap the visible still without flashing. */
  async snapshot() {
    // Retired callbacks cannot change the new mode.
    const ctrl = (this.request = new AbortController())
    this.requested = Date.now()
    // Keep ownership local until the image is decoded.
    let url = ''
    try {
      // The deadline starts when the serialized request actually begins.
      const res = await fetch(this.path + '/snapshot', {
        cache: 'no-store',
        signal: AbortSignal.any([ctrl.signal, AbortSignal.timeout(10000)]),
      })
      if (!res.ok) throw Error('HTTP ' + res.status)
      url = URL.createObjectURL(await res.blob())
      // Only verified images can replace a usable frame.
      const next = new Image()
      next.src = url
      await next.decode()
      if (ctrl.signal.aborted) return
      if (this.url) URL.revokeObjectURL(this.url)
      this.img.src = this.url = url
      url = ''
      this.still = Date.now()
      this.error = ''
      this.img.hidden = false
      this.note('')
    } catch (e) {
      if (!ctrl.signal.aborted) this.error = 'Snapshot failed: ' + cause(e) + '. Retrying…'
    } finally {
      if (url) URL.revokeObjectURL(url)
      if (this.request === ctrl) this.request = undefined
    }
  }

  /** This empty overlay belongs to the scheduler; it is not a live region. */
  note(text: string) {
    // The adjacent span stays in the camera's accessible description.
    const label = this.img.nextElementSibling as HTMLElement
    if (label.textContent !== text) label.textContent = text
    this.img.classList.toggle('old', !!text)
  }
}

/** Allocate only intersecting cameras, retaining eligible stream holders first. */
export function cameras() {
  // Map by mounted element so removing and re-adding a serial frees its resources.
  const feeds = new Map<HTMLImageElement, Feed>()
  // The newest committed presentation defines eligibility and ordering.
  let ordered: Feed[] = []
  // Only Focus may promote idle to a live stream.
  let focus: Feed | undefined
  // Stream and refresh bounds are validated by the settings controls.
  let cap = 4,
    interval = 8000
  // Include retired requests until their abort actually settles.
  let busy = 0
  /** Give waiting snapshots priority over repeat requests. */
  function drain() {
    if (document.hidden) return
    for (const feed of ordered
      .filter((f) => f.mode === 'still' && !f.request && Date.now() - f.requested >= interval)
      .sort((a, b) => a.requested - b.requested)) {
      if (!multiplexed && busy) break
      busy++
      void feed.snapshot().finally(() => {
        busy--
        drain()
      })
    }
  }
  /** Release old allocations before starting their replacements. */
  function allocate() {
    // Intersections are asynchronous; also check the current filter and tab.
    const eligible = ordered.filter(
      (f) => !document.hidden && f.visible && f.img.closest('article')?.hidden === false,
    )
    // Stable sorting keeps allocation ties in current wall order.
    const priority = (f: Feed) => (f === focus ? 0 : f.mode === 'live' ? 1 : 2)
    // Retain streams when cards move or Focus expands an existing stream.
    const holders = new Set(
      eligible
        .filter((f) => f.active || f === focus)
        .sort((a, b) => priority(a) - priority(b))
        .slice(0, cap),
    )
    for (const feed of feeds.values()) {
      // Stop all old requests before the next allocation loop.
      const mode = holders.has(feed) ? 'live' : eligible.includes(feed) ? 'still' : ''
      if (mode !== feed.mode) {
        feed.stop()
        feed.mode = mode
        feed.img.hidden = true
        feed.note(mode ? 'Loading camera…' : '')
      }
    }
    for (const feed of holders)
      if (!feed.img.hasAttribute('src') || (feed.retry && Date.now() >= feed.retry)) feed.stream()
    drain()
    for (const feed of eligible) {
      // A fresh status response need not mean a fresh displayed snapshot.
      const at = feed.still ? Math.min(feed.still, feed.captured ?? Infinity) : feed.captured
      // A sequence can be absent until the first frame arrives.
      const age = at && (Date.now() - at) / 1000
      if (!feed.img.hidden && age != null && (feed.stale || age * 1000 > 3 * interval || feed.error))
        feed.note('Last frame ' + duration(age) + ' ago' + (feed.error ? '. Retrying…' : ''))
      else feed.note(feed.error || (feed.img.hidden ? 'Loading camera…' : ''))
    }
  }
  // Watch the fixed camera box rather than the image hidden during loading.
  const observer = new IntersectionObserver((entries) => {
    for (const entry of entries) {
      // A removed camera can have a final queued observation.
      const feed = feeds.get(entry.target.querySelector('img')!)
      if (feed)
        feed.visible =
          entry.isIntersecting && entry.intersectionRect.width > 0 && entry.intersectionRect.height > 0
    }
    allocate()
  })
  document.addEventListener('visibilitychange', allocate)
  /** A single callback reconciles status, navigation, filters and settings. */
  return (panels: Record<string, Panel>, selected: string, maxLive: number, seconds: number) => {
    cap = maxLive
    interval = seconds * 1000
    ordered = []
    focus = undefined
    for (const article of document.querySelectorAll<HTMLElement>('article[data-serial]')) {
      // Never construct a selector from a serial.
      const id = article.dataset.serial!,
        panel = panels[id],
        t = panel.t
      // Keep the unsupported or disconnected placeholder under Preact's control.
      const img = article.querySelector<HTMLImageElement>('.camera img[data-feed]')
      if (!img) continue
      if (!t.camera_supported || t.camera_reason || !t.connected) {
        img.hidden = true
        img.nextElementSibling!.textContent =
          t.camera_reason || (!t.camera_supported ? 'Camera unavailable' : 'Camera offline')
        continue
      }
      // Reuse the same object through data updates and transitions.
      let feed = feeds.get(img)
      if (!feed) {
        feed = new Feed(img, '/camera/' + encodeURIComponent(id), img.parentElement!)
        feeds.set(img, feed)
        observer.observe(img.parentElement!)
      }
      if (id === selected) focus = feed
      feed.stale = panel.status === 'Stale'
      feed.active = panel.running || panel.preparing || panel.state === 'Paused'
      if (feed.seq !== t.frame_seq || t.frame_age_seconds != null) {
        feed.seq = t.frame_seq
        feed.captured = t.frame_seq ? panel.now - (t.frame_age_seconds ?? 0) * 1000 : undefined
      }
      ordered.push(feed)
    }
    for (const [img, feed] of feeds)
      if (!ordered.includes(feed)) {
        feed.stop()
        observer.unobserve(feed.box)
        feeds.delete(img)
      }
    allocate()
  }
}
