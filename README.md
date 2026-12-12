# Market alert engine

Traders describe market events as rules. The engine watches prices from Twelve Data and alerts each trader exactly once per event, also across a `kill -9`.

**Public URL:** not deployed yet

## Run

Needs Go 1.27 or later and a Twelve Data key.

```bash
cp .env.example .env    # then put your key in it
make run                # API on http://localhost:8080, live stream off
```

Set `STREAM_ENABLED=true` in `.env` to receive live prices. It is off by default because the provider closes older connections when a key opens more than three.

```bash
curl -X POST localhost:8080/users/me/rules -d '{
  "name": "EUR/USD above 1.085 with low RSI",
  "symbols": ["EUR/USD"],
  "condition": {"all": [
    {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}},
    {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}
  ]}
}'
curl localhost:8080/users/me/alerts
```

The full API and rule schema are in [`api/openapi.yaml`](api/openapi.yaml), served at `/openapi.yaml`.

| Command | What it does |
| --- | --- |
| `make check` | `gofmt`, `go vet`, `golangci-lint`, `go test -race` (`make tools` installs the linter) |
| `make kill-test` | Kills the engine during eval ticks and compares every alert with a reference |
| `LIVE_API_KEY=demo go test ./app/marketdata -run MatchAPI -v` | Compares our indicators with the real API |

## Deploy

For an Ubuntu server on Oracle Cloud, ARM or x86, with ports 80 and 443 open in its security list:

```bash
make server-config HOST=ubuntu@<ip> DOMAIN=<ip-with-dashes>.sslip.io   # once; sends API_KEY from .env
make deploy HOST=ubuntu@<ip>
```

[`deploy/install.sh`](deploy/install.sh) sets up systemd, which restarts the engine within seconds, and Caddy, which provides HTTPS and holds requests during a restart.

## Levels

Nothing is claimed until it passes on the public URL.

| Level | Built | Tested so far |
| --- | --- | --- |
| 1 Daily data | yes | All public evals against the real API |
| 2 Stream | yes | All public evals against the real WebSocket |
| 3 Restart | yes | Public evals on the real stream, and `make kill-test` |
| 4 Stream indicators | yes | All six within 0.001% of the API on every interval |
| 5 Scale | by design | Not load tested |
| 6 Fundamentals | yes | All public evals against the real API |
| 7 Credit limit at scale | partly | Limiter, caching and shared requests are tested; a full refresh is not |
| 8 News and earnings | earnings only | Through `field` |
| 9 UI | no | |

**Latency on the live stream:** Twelve Data stamps each forex and crypto tick with the start of its minute, so `detected_at - triggered_at` can reach 60 s however fast the engine is. `triggered_at` keeps the provider's time.

Known limits: 1h candles start on the full hour in UTC, while the API starts them at the exchange's opening time for stocks. A rule cannot mix intraday indicators with daily ones.

## How rules are found for a tick

A registry maps each symbol to its own state: the rules that watch it, its candles, its indicators and its last price. A tick looks up one symbol, takes that symbol's lock and checks only those rules. Ticks of different symbols do not wait for each other. Rules on one symbol that use the same indicator share one calculation, which is updated only when a candle closes.

Live ticks and `POST /eval/ticks` run the same code in [`app/engine`](app/engine/engine.go). Daily rules never see ticks: a worker evaluates them once for each new closed candle, with the same conditions as `backtest`.

## How duplicate alerts are prevented

- Every rule has a saved "firing" flag for each symbol. It fires when the condition becomes true and is armed again only after it was false.
- The alert and the flag are saved in one SQLite transaction. Memory changes only after the commit, so a crash leaves both or neither.
- After a restart, indicators need a moment to load. Until then a condition is *unknown*, not false, and the flag stays as it is. Treating it as false would arm the rule again and repeat its alert.
- The last live price is saved about once a second and with every firing, so a crossing that spans a restart is still seen. A late save cannot replace a newer one.
- Daily rules also save the last candle they evaluated. After downtime they continue with the next one.
- A file lock keeps a second engine away from the same database. The kernel releases it when the process dies.

## How credits are spent

Ticks never cause a REST call. Every call goes through one limiter:

- It allows 600 of the 610 credits per clock minute. Background work may use 510, so a backtest does not wait behind it.
- After a `429`, every caller waits for the next minute.
- Requests for the same data share one call, and responses are cached in the database, so a restart does not fetch them again.

| Data | Fetched |
| --- | --- |
| Daily candles | Once after each candle closes |
| Fundamentals | When older than 16 hours, at most a day old |
| `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc` | Never; computed from candles |
| Other indicators (daily rules) | Once after each candle closes |
| Stream history | Once per symbol and interval that a rule uses, and again if a candle was missed while disconnected |

## Code

```
app/rule        rule schema, validation, conditions, storage
app/engine      ticks, candles, live indicators, firing
app/daily       backtest and the worker for daily rules
app/marketdata  Twelve Data: REST client, limiter, cache, WebSocket
app/indicator   indicator calculations and catalogue
app/alert       stored alerts
app/eval        POST /eval/ticks
platform        HTTP, SQLite and error plumbing
```

To extend it: a new operator goes in `operators` in [`condition.go`](app/rule/condition.go), an operand in `operandKinds` in [`operand.go`](app/rule/operand.go), an indicator in `local` in [`catalogue.go`](app/indicator/catalogue.go), and a fundamentals endpoint in [`fundamentals.go`](app/marketdata/fundamentals.go).
