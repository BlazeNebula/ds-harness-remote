/**
 * Browser-side status feed. One EventSource subscription replaces the fixed
 * interval of unary `status` control calls, and degrades to that interval when
 * the Host exposes no event stream — an older Host, or a carrier whose control
 * channel serves POST only.
 */

/** The EventSource members the feed drives. */
export interface StatusStreamSource {
  close(): void
  onmessage: ((event: MessageEvent) => void) | null
  onerror: ((event: Event) => void) | null
  readonly readyState: number
}

/** Why a status stream stopped pushing and fell back to unary status reads. */
export type StatusStreamFallback = 'unsupported' | 'unavailable' | 'silent'

/** Construction options for {@link createStatusFeed}. */
export interface StatusStreamOptions<T> {
  /** Document-relative or absolute URL of the Host status event stream. */
  url: string
  /** Authenticated unary lookup for polling and tabs that share the stream. */
  readStatus: () => Promise<T>
  /** Share the loopback Host status stream with same-origin tabs. */
  shareAcrossTabs?: boolean
  /** EventSource factory; tests supply a scripted source. */
  createSource?: (url: string) => StatusStreamSource
  pollIntervalMs?: number
  openTimeoutMs?: number
  /** Reports the one reason the stream yielded to the fallback. */
  onFallback?: (reason: StatusStreamFallback) => void
}

/** One shared status source for every component that renders Host status. */
export interface StatusFeed<T> {
  /** Latest pushed status; the same reference until the next frame arrives. */
  getSnapshot(): T | undefined
  /** Listen to status frames; the first subscriber opens the stream, the last closes it. */
  subscribe(listener: (status: T) => void): () => void
  /** Stop streaming and forget every listener, keeping the latest snapshot. */
  close(): void
}

/** Fallback poll period: the interval the unary status polling used. */
export const STATUS_STREAM_POLL_INTERVAL_MS = 1_500

/** How long a stream may deliver nothing before the fallback replaces it. */
export const STATUS_STREAM_OPEN_TIMEOUT_MS = 4_000

/** EventSource readyState after a permanent failure, where the browser never retries. */
const SOURCE_CLOSED = 2

/** Parse one SSE payload; a missing or non-object frame keeps the last status. */
function parseStatus<T>(data: unknown): T | undefined {
  if (typeof data !== 'string') return undefined
  try {
    const parsed = JSON.parse(data) as T | null
    return parsed === null || typeof parsed !== 'object' ? undefined : parsed
  } catch {
    return undefined
  }
}

/**
 * Create the status feed.
 * @param options - stream URL, fallback reader, and timing overrides.
 * @returns feed with a stable snapshot accessor and a ref-counted subscription.
 */
export function createStatusFeed<T>(options: StatusStreamOptions<T>): StatusFeed<T> {
  const listeners = new Set<(status: T) => void>()
  const pollIntervalMs = options.pollIntervalMs ?? STATUS_STREAM_POLL_INTERVAL_MS
  const openTimeoutMs = options.openTimeoutMs ?? STATUS_STREAM_OPEN_TIMEOUT_MS
  const createSource = options.createSource
    ?? ((url: string): StatusStreamSource => new EventSource(url))
  let status: T | undefined
  let source: StatusStreamSource | undefined
  let openTimer: ReturnType<typeof setTimeout> | undefined
  let pollTimer: ReturnType<typeof setInterval> | undefined
  let generation = 0
  let running = false
  let stopSharing: (() => void) | undefined

  const publish = (next: T): void => {
    status = next
    for (const listener of [...listeners]) listener(next)
  }

  const stopSource = (): void => {
    generation++
    if (openTimer !== undefined) {
      clearTimeout(openTimer)
      openTimer = undefined
    }
    if (pollTimer !== undefined) {
      clearInterval(pollTimer)
      pollTimer = undefined
    }
    source?.close()
    source = undefined
  }

  const poll = (emit: (next: T) => void): void => {
    const current = generation
    void options.readStatus().then(next => {
      // A read that lands after teardown must not resurrect the subscription.
      if (current === generation && pollTimer !== undefined) emit(next)
    }).catch(() => undefined)
  }

  const fallbackToPolling = (reason: StatusStreamFallback, emit: (next: T) => void): void => {
    if (pollTimer !== undefined || listeners.size === 0) return
    if (openTimer !== undefined) {
      clearTimeout(openTimer)
      openTimer = undefined
    }
    source?.close()
    source = undefined
    options.onFallback?.(reason)
    pollTimer = setInterval(() => poll(emit), pollIntervalMs)
    poll(emit)
  }

  const openStream = (emit: (next: T) => void): void => {
    let opened: StatusStreamSource
    try {
      opened = createSource(options.url)
    } catch {
      // A carrier without EventSource support reports the same degradation as a
      // Host without the stream route.
      fallbackToPolling('unsupported', emit)
      return
    }
    source = opened
    let received = false
    openTimer = setTimeout(() => {
      if (!received) fallbackToPolling('silent', emit)
    }, openTimeoutMs)
    opened.onmessage = event => {
      if (source !== opened) return
      const next = parseStatus<T>(event.data)
      if (next === undefined) return
      received = true
      if (openTimer !== undefined) {
        clearTimeout(openTimer)
        openTimer = undefined
      }
      emit(next)
    }
    opened.onerror = () => {
      // A permanent failure (a non-2xx response or a non-event-stream content
      // type) closes the source and never retries; a transient one stays
      // CONNECTING, and the browser's own reconnect delivers the current status
      // as the next first frame.
      if (source === opened && opened.readyState === SOURCE_CLOSED) fallbackToPolling('unavailable', emit)
    }
  }

  const resume = (): void => {
    if (running || listeners.size === 0) return
    running = true
    if (options.shareAcrossTabs) {
      stopSharing = shareHostStatus(options.url, options.readStatus, publish, openStream)
      if (stopSharing !== undefined) return
    }
    openStream(publish)
  }

  const suspend = (): void => {
    if (!running) return
    running = false
    stopSource()
    stopSharing?.()
    stopSharing = undefined
  }

  const page = globalThis.window
  const document = globalThis.document
  const teardown = (): void => {
    page?.removeEventListener('pagehide', suspend)
    page?.removeEventListener('pageshow', resume)
    document?.removeEventListener?.('freeze', suspend)
    document?.removeEventListener?.('resume', resume)
    suspend()
  }

  return {
    getSnapshot: () => status,
    subscribe: listener => {
      listeners.add(listener)
      if (status !== undefined) listener(status)
      if (listeners.size === 1) {
        page?.addEventListener('pagehide', suspend)
        page?.addEventListener('pageshow', resume)
        document?.addEventListener?.('freeze', suspend)
        document?.addEventListener?.('resume', resume)
        resume()
      }
      return () => {
        listeners.delete(listener)
        if (listeners.size === 0) teardown()
      }
    },
    close: () => {
      listeners.clear()
      teardown()
    },
  }
}

function shareHostStatus<T>(
  url: string,
  readStatus: () => Promise<T>,
  publish: (next: T) => void,
  openStream: (emit: (next: T) => void) => void,
): (() => void) | undefined {
  const locks = globalThis.navigator?.locks
  const base = globalThis.document?.baseURI
  if (!locks || !base || typeof BroadcastChannel !== 'function') return undefined

  let key: string
  let channel: BroadcastChannel
  try {
    const endpoint = new URL(url, base)
    if (endpoint.origin === 'null' || endpoint.origin !== new URL(base).origin) return undefined
    key = `ds-harness-remote:host-status:${endpoint.pathname}`
    channel = new BroadcastChannel(key)
  } catch {
    return undefined
  }
  const queued = new AbortController()
  let release!: () => void
  const lease = new Promise<void>(resolve => { release = resolve })
  let leader = false
  let reading = false
  let pending = false
  const following = (): boolean => !queued.signal.aborted && !leader
  const refresh = async (): Promise<void> => {
    pending = true
    if (reading) return
    reading = true
    try {
      while (pending && following()) {
        pending = false
        const next = await readStatus().catch(() => undefined)
        if (next !== undefined && following()) publish(next)
      }
    } finally {
      reading = false
    }
  }
  // 跨页只发送更新通知，状态仍由每个页面通过宿主鉴权后读取。
  channel.onmessage = event => { if (event.data === 'refresh') void refresh() }
  void locks.request(key, { signal: queued.signal }, async () => {
    if (queued.signal.aborted) return
    leader = true
    openStream(next => {
      if (!queued.signal.aborted) channel.postMessage('refresh')
      publish(next)
    })
    await lease
  }).catch(() => {
    if (queued.signal.aborted) return
    leader = true
    channel.close()
    openStream(publish)
  })
  void refresh()
  return () => {
    queued.abort()
    channel.close()
    release()
  }
}
