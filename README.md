# finage-stream

Finage forex → NATS. One vendor socket in, one JetStream subject out.

```
wss://{subdomain}.finage.ws:{port}   →   prices.forex.finage
```

Nothing else. No HTTP surface, no database, no dependency on any other
producer: consumers reach it by subscribing to the subject, so adding one needs
no change here.

## Published payload

```jsonc
{ "symbol": "EUR/USD", "price": 1.16704, "timestamp": 1787746097486 }
```

`timestamp` is UNIX **milliseconds** and is the vendor's own per-tick stamp —
not an arrival time. JetStream `msgID` is `{symbol}:{timestamp}`.

## Connecting: three things the docs do not tell you

Each of these cost real time to find, and none of them fails in a way that
names itself.

**1. The endpoint is PER ACCOUNT.** The docs publish only the shape
`wss://{subdomain}.finage.ws:{port}`; the actual subdomain and port come from
the dashboard's WebSocket section. A guessed hostname does not resolve at all,
which looks exactly like a network problem.

**2. `SOCKET_KEY` is part of the key, not a label on it.** The dashboard shows
`SOCKET_KEY<hex>` and that whole string goes in the query:

| what you send | what you get back |
|---|---|
| `?token=SOCKET_KEY<hex>` | works |
| `?token=<hex>` | `401 invalid token format` |
| no token | `401 use your socket key to connect` |

**3. REST entitlement and WS entitlement are separate.** Our key answers
`/last/forex/EURUSD` with *"You do not have permission"* while the socket
streams fine. Do not use a REST probe to decide whether the key works.

Related: the other ports on the same host (8001 / 6002 / 7002 / 9002) answer
`invalid socket key` — those are other asset classes, outside this
subscription. Forex is one port.

## What the vendor sends

```jsonc
{"s":"EUR/USD","p":"1.16704","q":"11","dc":"0.0178","dd":"0.0002","t":1787746097486}
```

- `s` — symbol **with** a slash. Subscribe takes it **without** one.
- `p` — last price, as a **string**.
- `q` — a size. **Not** a quote. There is no bid/ask on this channel.
- `t` — UNIX ms, genuinely per tick (2457 distinct stamps in 2458 frames).

### No bid/ask, and why this producer does not invent one

`SYNTHETIC_SPREAD_FRAC` defaults to `0`, i.e. the fields are omitted entirely.
That is deliberate:

- a fabricated width on a **shared bus** is indistinguishable from a real one
  for every other subscriber;
- exchange's `feeds.bidAsk()` takes a present bid/ask **verbatim** and only
  synthesizes from its own configured spread when the fields are *absent*, so
  publishing `bid == ask == price` would silently switch that fallback off and
  close futures at the mid.

coins rebuilds the quote instead (`NONOTC_SYNTHETIC_SPREAD_FRAC`), where the
constant sits next to the code that reads it.

## Measured character of this feed

From `binodex-backend/scripts/feed-probe.mjs`, 22 pairs, one 120 s window:

| | finage | massive (incumbent) |
|---|---|---|
| ticks/s per symbol | 1.35 | 3.59 |
| spread between fastest and slowest pair | ×3 | ×2 |
| outside exchange's 3 s freshness gate | **0.1%** (worst pair 2.5%) | 0% (0.8%) |
| bid/ask | no | yes |

The ×3 spread is the important number: this is an **aggregated book**, not a
trade tape, so quiet crosses keep quoting. (For contrast, a tape-based vendor
measured ×19 and left AUD/CAD silent for 26 s at a stretch.)

**It cannot fill a 1-second candle.** At ~1.3 ticks/s a one-second bar holds one
or two points, and with two points the high and low *are* the open and close —
so the wick is zero by arithmetic, not because the market was calm. Use it at
5 s and coarser.

## Liveness

- **socket-wide silence** → `STALE_TIMEOUT_MS` forces a reconnect.
- **per-symbol silence** while the socket is alive → re-`subscribe` for just
  those symbols on the *existing* connection. Whole-feed silence is left to the
  reconnect path.
- **`gap` warn** at `TICK_GAP_LOG_MS` (3 s), which matches exchange's
  `[feed-gap]` *and* its binary-open freshness gate — a line here means an open
  would have been refused there.
- **8 consecutive connections closed without a tick** → clean exit for the
  supervisor.

**Do not lower `RECONNECT_MIN_MS`.** The vendor rate-limits by IP and says so
(`your ip is banned for 30 seconds due to high activity`), so a tight reconnect
loop does not merely fail — it locks the producer out.

## Run

```sh
yarn install
yarn build && yarn start          # or: yarn dev
docker compose up -d --build      # standalone container
```

In binodex the deployment lives in `infra/deploy/compose/feed.yml` beside the
other producers, behind the `finage` compose profile.
