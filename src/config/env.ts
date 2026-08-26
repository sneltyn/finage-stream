import 'dotenv/config'
import { readFileSync } from 'fs'
import { resolve } from 'path'
import * as process from 'process'

// node env
export const NODE_ENV = process.env.NODE_ENV ?? 'development'
export const APP_NAME = process.env.APP_NAME ?? 'finage-stream'

// ── Finage ───────────────────────────────────────────────────────────────
/**
 * The socket endpoint is PER ACCOUNT — host AND port both come from the
 * dashboard (WebSocket section), not from the docs, which only publish the
 * shape `wss://{subdomain}.finage.ws:{port}`. There is therefore no sane
 * default to ship: a wrong host does not fail loudly, it just never upgrades.
 */
export const FINAGE_WS_URL = process.env.FINAGE_WS_URL ?? ''

/**
 * The socket key, INCLUDING its `SOCKET_KEY` prefix.
 *
 * That prefix is part of the credential, not a label on it — this cost hours to
 * find because neither error says so:
 *   - bare 64-hex value      -> 401 "invalid token format"
 *   - no token at all        -> 401 "use your socket key to connect"
 * The dashboard shows it as `SOCKET_KEY<hex>` and that whole string is what
 * goes in the query.
 */
export const FINAGE_SOCKET_KEY = process.env.FINAGE_SOCKET_KEY ?? ''

if (!FINAGE_WS_URL) {
  // eslint-disable-next-line no-console
  console.warn('[env] FINAGE_WS_URL is not set — the socket cannot be opened')
}
if (!FINAGE_SOCKET_KEY) {
  // eslint-disable-next-line no-console
  console.warn('[env] FINAGE_SOCKET_KEY is not set — the vendor will reject us')
} else if (!/^SOCKET_KEY/i.test(FINAGE_SOCKET_KEY)) {
  // eslint-disable-next-line no-console
  console.warn(
    '[env] FINAGE_SOCKET_KEY has no `SOCKET_KEY` prefix — the vendor answers ' +
      '"invalid token format", which reads like a broken network. Paste the ' +
      'whole string from the dashboard.'
  )
}

// ── Subscription set ─────────────────────────────────────────────────────
// Slash form here and in `Pair.symbolCoin`; the vendor takes the no-slash
// spelling on subscribe and answers WITH a slash, so the socket converts both
// ways and nothing outside it has to know.
const DEFAULT_FOREX_PAIRS = [
  'EUR/USD',
  'USD/JPY',
  'GBP/USD',
  'USD/CHF',
  'AUD/USD',
  'USD/CAD',
  'NZD/USD',
  'EUR/GBP',
  'EUR/JPY',
  'GBP/JPY',
]

function loadPairs(file: string, fallback: string[]): string[] {
  const path = resolve(process.cwd(), file)
  try {
    const parsed = JSON.parse(readFileSync(path, 'utf8'))
    if (!Array.isArray(parsed) || parsed.length === 0) return fallback
    return parsed.filter((s): s is string => typeof s === 'string' && s.length > 0)
  } catch {
    // Absent file is the normal local case; the image ships this default and
    // the deploy mounts the real list over it.
    return fallback
  }
}

export const FOREX_PAIRS = loadPairs(
  process.env.FOREX_PAIRS_FILE ?? 'pairs.forex.json',
  DEFAULT_FOREX_PAIRS
)

/**
 * Half-width used to publish a synthetic L1 quote, as a FRACTION OF PRICE.
 * 0 = publish no bid/ask at all, which is the default and the honest one.
 *
 * The vendor's forex channel carries a LAST PRICE and no book (`q` is a size,
 * not a quote), so any bid/ask we emit is invented. It is left OFF here on
 * purpose: a fabricated width published onto a shared bus is indistinguishable
 * from a real one for every other subscriber, and exchange's `feeds.bidAsk()`
 * takes a present bid/ask VERBATIM — publishing `bid == ask == price` would
 * silently disable its own configured spread fallback and close futures at the
 * mid. coins reconstructs the width where the constant lives next to the code
 * that reads it (`NONOTC_SYNTHETIC_SPREAD_FRAC`).
 */
export const SYNTHETIC_SPREAD_FRAC = process.env.SYNTHETIC_SPREAD_FRAC
  ? Number(process.env.SYNTHETIC_SPREAD_FRAC)
  : 0

// ── NATS ─────────────────────────────────────────────────────────────────
export const NATS_SERVERS = (
  process.env.NATS_SERVERS ?? 'nats://127.0.0.1:4222'
)
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean)
export const NATS_NAME = process.env.NATS_NAME ?? APP_NAME
export const NATS_USER = process.env.NATS_USER || undefined
export const NATS_PASSWORD = process.env.NATS_PASSWORD || undefined
export const NATS_TOKEN = process.env.NATS_TOKEN || undefined
export const NATS_CREDS_FILE = process.env.NATS_CREDS_FILE || undefined
export const NATS_RECONNECT_WAIT_MS = process.env.NATS_RECONNECT_WAIT_MS
  ? Number(process.env.NATS_RECONNECT_WAIT_MS)
  : 2_000
export const NATS_RECONNECT_JITTER_MS = process.env.NATS_RECONNECT_JITTER_MS
  ? Number(process.env.NATS_RECONNECT_JITTER_MS)
  : 500
export const NATS_PUBLISH_TIMEOUT_MS = process.env.NATS_PUBLISH_TIMEOUT_MS
  ? Number(process.env.NATS_PUBLISH_TIMEOUT_MS)
  : 5_000

// THE LAST TOKEN NAMES THE VENDOR and is load-bearing: coins ingests everything
// matching `prices.*.>` into one durable, so this subject and
// `prices.forex.polygon` both arrive and coins picks between them by this token
// (`NONOTC_PRICE_PROVIDER`). Rename it here without renaming it there and coins
// silently stops recognising the provider.
export const NATS_SUBJECT_FOREX =
  process.env.NATS_SUBJECT_FOREX ?? 'prices.forex.finage'

export const NATS_STREAM_NAME = process.env.NATS_STREAM_NAME ?? 'PRICES'
export const NATS_STREAM_SUBJECTS = (
  process.env.NATS_STREAM_SUBJECTS ?? 'prices.>'
)
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean)
export const NATS_STREAM_MAX_AGE_MS = process.env.NATS_STREAM_MAX_AGE_MS
  ? Number(process.env.NATS_STREAM_MAX_AGE_MS)
  : 300_000
export const NATS_STREAM_MAX_BYTES = process.env.NATS_STREAM_MAX_BYTES
  ? Number(process.env.NATS_STREAM_MAX_BYTES)
  : 1024 * 1024 * 1024
export const NATS_STREAM_REPLICAS = process.env.NATS_STREAM_REPLICAS
  ? Number(process.env.NATS_STREAM_REPLICAS)
  : 1

// ── Liveness ─────────────────────────────────────────────────────────────
// TICK_GAP_LOG_MS 3000 matches exchange's `[feed-gap]` AND its
// NON_OTC_OPEN_MAX_REAL_TICK_AGE_MS, so a warn here means an open would have
// been refused there — measured median 0.1% of the session on the 22-pair set,
// which is why the threshold can stay this tight without becoming noise.
export const STALE_TIMEOUT_MS = process.env.STALE_TIMEOUT_MS
  ? Number(process.env.STALE_TIMEOUT_MS)
  : 60_000
export const STALE_CHECK_INTERVAL_MS = process.env.STALE_CHECK_INTERVAL_MS
  ? Number(process.env.STALE_CHECK_INTERVAL_MS)
  : 15_000
export const TICK_GAP_LOG_MS = process.env.TICK_GAP_LOG_MS
  ? Number(process.env.TICK_GAP_LOG_MS)
  : 3_000
export const STATS_INTERVAL_MS = process.env.STATS_INTERVAL_MS
  ? Number(process.env.STATS_INTERVAL_MS)
  : 60_000

/**
 * RECONNECT FLOOR. The vendor rate-limits by IP and says so plainly —
 * "your ip is banned for 30 seconds due to high activity" — so a tight
 * reconnect loop does not merely fail, it locks the whole producer out. This
 * floor sits under the exponential backoff for that reason; do not lower it to
 * "recover faster".
 */
export const RECONNECT_MIN_MS = process.env.RECONNECT_MIN_MS
  ? Number(process.env.RECONNECT_MIN_MS)
  : 5_000

// Per-symbol subscription recovery on the EXISTING socket (no new connection).
export const RESUBSCRIBE_ENABLED = process.env.RESUBSCRIBE_ENABLED !== 'false'
export const RESUBSCRIBE_AFTER_MS = process.env.RESUBSCRIBE_AFTER_MS
  ? Number(process.env.RESUBSCRIBE_AFTER_MS)
  : 8_000
export const RESUBSCRIBE_MIN_INTERVAL_MS = process.env
  .RESUBSCRIBE_MIN_INTERVAL_MS
  ? Number(process.env.RESUBSCRIBE_MIN_INTERVAL_MS)
  : 30_000

/** Log every raw vendor frame containing this string. Empty = off. */
export const FEED_TRACE_SYMBOL = process.env.FEED_TRACE_SYMBOL ?? ''
