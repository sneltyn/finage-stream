import WebSocket from 'ws'

import {
  FEED_TRACE_SYMBOL,
  FINAGE_SOCKET_KEY,
  FINAGE_WS_URL,
  FOREX_PAIRS,
  NATS_SUBJECT_FOREX,
  RECONNECT_MIN_MS,
  RESUBSCRIBE_AFTER_MS,
  RESUBSCRIBE_ENABLED,
  RESUBSCRIBE_MIN_INTERVAL_MS,
  STALE_CHECK_INTERVAL_MS,
  STALE_TIMEOUT_MS,
  STATS_INTERVAL_MS,
  SYNTHETIC_SPREAD_FRAC,
  TICK_GAP_LOG_MS,
} from '@config/env'
import { logger } from '@config/logger'
import { nats } from '@config/nats'

/**
 * Finage forex producer → NATS.
 *
 * INDEPENDENT BY DESIGN: it knows about a vendor socket and a NATS subject and
 * nothing else. No shared code, image or config with any other producer; every
 * consumer reaches it by subscribing to the subject.
 *
 * WHAT THE VENDOR ACTUALLY SENDS (measured 2026-08-26 on a live socket):
 *
 *   {"s":"EUR/USD","p":"1.16704","q":"11","dc":"0.0178","dd":"0.0002","t":1787746097486}
 *
 *   s  symbol, WITH a slash (subscribe takes it WITHOUT one)
 *   p  last price — a STRING, not a number
 *   q  size. NOT a quote. There is no bid/ask on this channel.
 *   t  UNIX MILLISECONDS, genuinely per tick (2457 distinct stamps in 2458
 *      frames), so unlike some vendors the timestamp is usable as the tick time
 *      and nothing has to fall back to arrival time.
 *
 * MEASURED CHARACTER OF THIS FEED, because it decides where it can be used:
 * ~1.35 ticks/s per symbol against Massive's ~3.6, but EVENLY — the spread
 * between the fastest and slowest pair is x3 (Massive x2, Finnhub x19), i.e.
 * this is an aggregated book and not a trade tape, so quiet crosses keep
 * quoting. Over the 22-pair set only 0.1% of the session sat outside
 * exchange's 3 s freshness gate (worst pair 2.5%). It cannot fill a 1 s candle
 * though: at ~1.3 ticks per second a one-second bar is a single point and its
 * wick is zero by arithmetic, not by market calm.
 */

interface FinageTradeFrame {
  s: string
  p: string | number
  q?: string | number
  t: number
}

interface FinageStatusFrame {
  status_code: number
  message: string
}

export interface PriceTick {
  symbol: string
  price: number
  /** UNIX milliseconds, the vendor's own per-tick stamp. */
  timestamp: number
  bid?: number
  ask?: number
}

const PUBLISH_FREEZE_WARN_MS = 10_000
// Consecutive (re)connects that produced no tick at all before closing. A
// revoked key, an unentitled subscription and an IP ban all look identical from
// in here and none of them resolve by retrying, so hand the supervisor a
// visible restart instead of an endless warn loop.
const DEAD_CONNECT_FATAL_STREAK = 8

export class FinageForex {
  private static readonly instance = new FinageForex()
  private static readonly fatalHandlers: Array<
    (label: string, reason: string) => void
  > = []

  private readonly label = 'forex'
  private ws: WebSocket | null = null
  private stopped = false
  private healthy = false
  private retryCount = 0
  private retryTimer: NodeJS.Timeout | null = null
  private staleWatchdog: NodeJS.Timeout | null = null
  private statsTimer: NodeJS.Timeout | null = null
  private lastMessageAt = 0
  private lastResubscribeAt = 0
  private deadConnectStreak = 0

  // Per-symbol liveness. A socket-wide gauge hides the incident that matters:
  // "USD/JPY went quiet for 40s" is invisible while EUR/USD keeps streaming.
  private readonly lastTickAt = new Map<string, number>()
  private readonly lastTickPrice = new Map<string, number>()
  /** Last NON-DUPLICATE publish ack — "did anything actually leave". */
  private readonly lastPublishedAt = new Map<string, number>()
  private readonly lastFreezeWarnAt = new Map<string, number>()
  private stats = { published: 0, deduped: 0, rejected: 0, gaps: 0, resubs: 0 }

  public static onFatal(h: (label: string, reason: string) => void): void {
    FinageForex.fatalHandlers.push(h)
  }

  public static init(): void {
    FinageForex.instance.start()
  }

  public static async shutdownAll(): Promise<void> {
    await FinageForex.instance.shutdown()
  }

  private start(): void {
    if (!FINAGE_WS_URL) {
      logger.error(`[${this.label}] FINAGE_WS_URL missing — skipping init`)
      return
    }
    if (!FINAGE_SOCKET_KEY) {
      logger.error(`[${this.label}] FINAGE_SOCKET_KEY missing — skipping init`)
      return
    }
    if (FOREX_PAIRS.length === 0) {
      logger.error(`[${this.label}] empty pair list — skipping init`)
      return
    }

    this.stopped = false
    this.retryCount = 0
    this.healthy = false
    this.lastMessageAt = Date.now()
    this.connect()

    this.staleWatchdog = setInterval(() => {
      const idle = Date.now() - this.lastMessageAt
      if (idle > STALE_TIMEOUT_MS) {
        logger.warn(
          `[${this.label}] stream idle for ${idle}ms, forcing reconnect`
        )
        this.lastMessageAt = Date.now()
        this.forceReconnect()
        return
      }
      this.recoverSilentSymbols()
    }, STALE_CHECK_INTERVAL_MS)

    if (STATS_INTERVAL_MS > 0) {
      this.statsTimer = setInterval(() => {
        this.reportStats()
      }, STATS_INTERVAL_MS)
    }
  }

  public async shutdown(): Promise<void> {
    this.stopped = true
    for (const t of [this.retryTimer, this.staleWatchdog, this.statsTimer]) {
      if (t !== null) clearTimeout(t as NodeJS.Timeout)
    }
    this.retryTimer = null
    this.staleWatchdog = null
    this.statsTimer = null
    this.closeSocket()
  }

  private connect(): void {
    this.healthy = false
    // The key travels in the query string, prefix included — see env.ts.
    const url = `${FINAGE_WS_URL}/?token=${encodeURIComponent(FINAGE_SOCKET_KEY)}`
    logger.info(`[${this.label}] connecting to ${FINAGE_WS_URL}`)

    let ws: WebSocket
    try {
      ws = new WebSocket(url)
    } catch (err) {
      logger.error(`[${this.label}] connect threw: ${String(err)}`)
      this.scheduleRetry()
      return
    }
    this.ws = ws

    ws.on('open', () => {
      logger.info(
        `[${this.label}] socket open — subscribing ${FOREX_PAIRS.length} symbol(s)`
      )
      this.sendSubscribe(FOREX_PAIRS)
    })

    ws.on('message', (raw: WebSocket.RawData) => {
      this.lastMessageAt = Date.now()
      this.handleFrame(raw.toString())
    })

    ws.on('close', (code, reason) => {
      if (this.ws === ws) this.ws = null
      if (this.stopped) return
      logger.warn(
        `[${this.label}] socket closed code=${code} reason=${reason.toString() || '-'}`
      )
      if (!this.healthy) {
        this.deadConnectStreak += 1
        if (this.deadConnectStreak >= DEAD_CONNECT_FATAL_STREAK) {
          this.fail(
            `${this.deadConnectStreak} consecutive connections closed without a ` +
              `single tick — the vendor is refusing this client (key, entitlement, ` +
              `or an IP ban from reconnecting too fast)`
          )
          return
        }
      }
      this.scheduleRetry()
    })

    ws.on('error', (err) => {
      // `error` is always followed by `close` in the ws package; let close own
      // the retry so one failure cannot schedule two.
      logger.error(`[${this.label}] socket error: ${err.message}`)
    })
  }

  /** Subscribe takes the NO-SLASH spelling; responses come back with a slash. */
  private sendSubscribe(pairs: string[]): void {
    if (this.ws === null || this.ws.readyState !== WebSocket.OPEN) return
    try {
      this.ws.send(
        JSON.stringify({
          action: 'subscribe',
          symbols: pairs.map((p) => p.replace('/', '')).join(','),
        })
      )
    } catch (err) {
      logger.error(`[${this.label}] subscribe send failed: ${String(err)}`)
    }
  }

  private handleFrame(raw: string): void {
    let parsed: unknown
    try {
      parsed = JSON.parse(raw)
    } catch (err) {
      logger.error(`[${this.label}] failed to parse message: ${String(err)}`)
      return
    }

    const items = Array.isArray(parsed) ? parsed : [parsed]
    for (const item of items as Array<Record<string, unknown>>) {
      if (
        FEED_TRACE_SYMBOL.length > 0 &&
        JSON.stringify(item).includes(FEED_TRACE_SYMBOL)
      ) {
        logger.info(`[${this.label}] trace-raw ${JSON.stringify(item)}`)
      }

      if (item?.status_code !== undefined) {
        this.handleStatus(item as unknown as FinageStatusFrame)
        continue
      }

      const tick = this.parseTick(item as unknown as FinageTradeFrame)
      if (tick === null) {
        this.stats.rejected += 1
        continue
      }

      this.noteTick(tick)

      if (!this.healthy) {
        this.healthy = true
        this.retryCount = 0
        this.deadConnectStreak = 0
        logger.info(`[${this.label}] stream healthy — receiving ticks`)
      }

      this.publish(tick).catch((err) => {
        logger.error(
          `[${this.label}] publish failed symbol=${tick.symbol} ts=${tick.timestamp}: ${String(err)}`
        )
      })
    }
  }

  /**
   * The vendor reports EVERYTHING through this envelope, including the two
   * failures that are easy to misread:
   *   401 "invalid token format"        — the key lost its `SOCKET_KEY` prefix
   *   401 "use your socket key ..."     — no token in the query at all
   *   401 "your ip is banned ..."       — reconnected too fast; see RECONNECT_MIN_MS
   * All three look like a network fault from outside, so each is named here.
   */
  private handleStatus(msg: FinageStatusFrame): void {
    if (msg.status_code === 401) {
      logger.error(`[${this.label}] vendor refused: ${msg.message}`)
      return
    }
    logger.info(`[${this.label}] ${msg.status_code}: ${msg.message}`)
  }

  private parseTick(m: FinageTradeFrame): PriceTick | null {
    if (!m?.s || m.p === undefined) return null
    const raw = String(m.s)
    // Responses carry the slash; be tolerant either way so a vendor change of
    // spelling does not silently drop every tick.
    const symbol = raw.includes('/') ? raw : `${raw.slice(0, 3)}/${raw.slice(3)}`
    // `p` arrives as a STRING.
    const price = Number(m.p)
    const timestamp = Number(m.t)
    if (!Number.isFinite(price) || price <= 0) return null
    if (!Number.isFinite(timestamp) || timestamp <= 0) return null

    const tick: PriceTick = { symbol, price, timestamp }
    // OFF by default, and deliberately: see SYNTHETIC_SPREAD_FRAC in env.ts for
    // why a producer must not invent a width onto a shared bus.
    if (SYNTHETIC_SPREAD_FRAC > 0) {
      const half = (price * SYNTHETIC_SPREAD_FRAC) / 2
      tick.bid = price - half
      tick.ask = price + half
    }
    return tick
  }

  private noteTick(tick: PriceTick): void {
    const now = Date.now()
    const prevAt = this.lastTickAt.get(tick.symbol)
    if (prevAt !== undefined && now - prevAt > TICK_GAP_LOG_MS) {
      this.stats.gaps += 1
      // Mirrors exchange's `[feed-gap]` threshold AND its binary-open freshness
      // gate, so a line here means an open would have been refused there.
      logger.warn(
        `[${this.label}] gap ${JSON.stringify({
          symbol: tick.symbol,
          gapMs: now - prevAt,
          pricePrev: this.lastTickPrice.get(tick.symbol) ?? null,
          priceNew: tick.price,
          vendorTs: tick.timestamp,
        })}`
      )
    }
    this.lastTickAt.set(tick.symbol, now)
    this.lastTickPrice.set(tick.symbol, tick.price)
  }

  private async publish(tick: PriceTick): Promise<void> {
    if (!nats.isConnected()) {
      // Counted, not hidden: these ticks are gone for good, and a quiet
      // `published` would otherwise read as a quiet market.
      this.stats.rejected += 1
      return
    }
    const ack = await nats.publishJSON(
      NATS_SUBJECT_FOREX,
      tick,
      `${tick.symbol}:${tick.timestamp}`
    )
    if (!ack.duplicate) {
      this.stats.published += 1
      this.lastPublishedAt.set(tick.symbol, Date.now())
      return
    }
    // JetStream ACKs a duplicate msgID as success, so the loss is invisible
    // without this. Expected to be SMALL here — the vendor stamps per tick, so
    // collisions mean it repeated itself, not that it rounded the clock.
    this.stats.deduped += 1
    const sincePublish =
      Date.now() - (this.lastPublishedAt.get(tick.symbol) ?? 0)
    if (sincePublish > PUBLISH_FREEZE_WARN_MS) {
      const lastWarn = this.lastFreezeWarnAt.get(tick.symbol) ?? 0
      if (Date.now() - lastWarn > PUBLISH_FREEZE_WARN_MS) {
        this.lastFreezeWarnAt.set(tick.symbol, Date.now())
        logger.warn(
          `[${this.label}] publish-freeze ${tick.symbol}: ticks arriving but ` +
            `every publish deduped for ${sincePublish}ms (vendor repeating a ` +
            `frozen tick?) price=${tick.price} ts=${tick.timestamp}`
        )
      }
    }
  }

  /**
   * Re-subscribe only the symbols that went silent while the socket stayed up.
   * Conservative on purpose — this failure and a quiet market look identical:
   * only symbols that have ALREADY ticked are eligible, whole-feed silence is
   * left to the reconnect path, and it is rate-limited. Sends on the EXISTING
   * connection, which is what makes it safe against the vendor's IP limiter.
   */
  private recoverSilentSymbols(): void {
    if (!RESUBSCRIBE_ENABLED) return
    if (this.stopped || this.ws === null || !this.healthy) return
    if (this.lastTickAt.size === 0) return

    const now = Date.now()
    if (now - this.lastResubscribeAt < RESUBSCRIBE_MIN_INTERVAL_MS) return

    const silent: string[] = []
    for (const [symbol, at] of this.lastTickAt) {
      if (now - at > RESUBSCRIBE_AFTER_MS) silent.push(symbol)
    }
    if (silent.length === 0) return
    // Whole-feed silence is a dead socket or a closed market, not a lost
    // subscription — the reconnect path owns it.
    if (silent.length === this.lastTickAt.size) return

    this.lastResubscribeAt = now
    this.stats.resubs += 1
    logger.warn(
      `[${this.label}] ${silent.length}/${this.lastTickAt.size} symbols silent ` +
        `>${RESUBSCRIBE_AFTER_MS}ms while socket is live — re-subscribing: ${silent.join(',')}`
    )
    this.sendSubscribe(silent)
  }

  // One line per interval, always emitted — including all-zero. A stream that
  // publishes nothing must look different from a stream nobody is watching.
  private reportStats(): void {
    const now = Date.now()
    const silent: string[] = []
    for (const [symbol, at] of this.lastTickAt) {
      const age = now - at
      if (age > TICK_GAP_LOG_MS) silent.push(`${symbol}:${Math.round(age / 1000)}s`)
    }
    const { published, deduped, rejected, gaps, resubs } = this.stats
    this.stats = { published: 0, deduped: 0, rejected: 0, gaps: 0, resubs: 0 }
    logger.info(
      `[${this.label}] stats published=${published} deduped=${deduped} ` +
        `rejected=${rejected} gaps=${gaps} resubs=${resubs} ` +
        `symbols=${this.lastTickAt.size}` +
        (silent.length > 0 ? ` silent=[${silent.join(' ')}]` : '')
    )
  }

  private forceReconnect(delayMs?: number): void {
    if (this.stopped) return
    this.closeSocket()
    this.scheduleRetry(delayMs)
  }

  private scheduleRetry(delayMs?: number): void {
    if (this.stopped) return
    if (this.retryTimer !== null) return
    const delay = delayMs ?? this.backoff()
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null
      this.retryCount += 1
      logger.info(
        `[${this.label}] retry attempt ${this.retryCount} after ${delay}ms`
      )
      this.connect()
    }, delay)
  }

  private backoff(): number {
    const base = Math.min(30_000, 1_000 * 2 ** Math.min(this.retryCount, 5))
    // The vendor bans by IP for reconnecting too fast, so the floor is not a
    // politeness knob — below it the producer locks itself out entirely.
    return Math.max(RECONNECT_MIN_MS, base) + Math.floor(Math.random() * 500)
  }

  /** Unrecoverable in-process: tear down and let server.ts exit for a restart. */
  private fail(reason: string): void {
    if (this.stopped) return
    logger.error(
      `[${this.label}] unrecoverable: ${reason} — exiting for supervisor restart`
    )
    void this.shutdown()
    for (const h of FinageForex.fatalHandlers) {
      try {
        h(this.label, reason)
      } catch (e) {
        logger.error(`[${this.label}] fatal handler threw: ${String(e)}`)
      }
    }
  }

  private closeSocket(): void {
    if (this.ws === null) return
    const ws = this.ws
    this.ws = null // drop the reference first so this is re-entrancy-safe
    ws.removeAllListeners()
    // `terminate()`, not `close()`: it also kills a socket still in CONNECTING,
    // which `close()` leaves to finish opening. A half-open socket that
    // completes after we abandoned it is an untracked connection against the
    // vendor's per-IP limit — the thing that earns the ban.
    try {
      ws.terminate()
    } catch (err) {
      logger.error(`[${this.label}] close error: ${String(err)}`)
    }
  }
}
