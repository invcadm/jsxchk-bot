# Load balancer for the Shopify bot

This folder turns the single long-polling process into a horizontally scaled
webhook deployment that is sized for **200–300 concurrent users**.

The important constraint: **Telegram allows exactly one `getUpdates` consumer
per bot token.** You cannot put nginx in front of several `python main.py`
instances — the second instance gets `409 Conflict: terminated by other
getUpdates request`. Scaling therefore starts with switching the transport to a
webhook and distributing the updates inside our own infrastructure.

---

## Architecture

```
Telegram
   │  HTTPS POST /tg/<secret>
   ▼
Caddy (TLS, automatic certificates)          loadbalancer/Caddyfile
   │
   ▼
ingress  (stateless, can run N replicas)     lb/ingress.py
   │  1. validate path + header secret
   │  2. dedupe update_id
   │  3. shard = crc32(user_id) % LB_SHARDS
   ▼
Redis Streams                                 redis:7
   ├── lb:updates:0 ──► worker-0 ─┐
   ├── lb:updates:1 ──► worker-1 ─┤  aiogram Dispatcher.process_update()
   ├── lb:updates:2 ──► worker-2 ─┤  (the existing main.py handlers, unchanged)
   └── lb:updates:3 ──► worker-3 ─┘
                                   │
                                   ▼
                         MySQL + shared /data volume
```

The ingress responds `200 ok` as soon as Redis accepted the update. A slow
`/msh` run or a busy worker can therefore never make Telegram time out the
webhook, and a worker restart does not lose the updates already queued.

### Why per-user sticky shards?

The existing bot keeps several pieces of state in process memory:

| State | Used by |
|---|---|
| `MemoryStorage` FSM | shop, proxy add/remove, plan editor |
| `_get_user_lock(uid)` | one gated command per user |
| `_msh_stop_flags`, `_msh_tasks` | Stop button and `/msh` workers |
| `_msh_recheck_jobs` | "Recheck" button on the error file |
| progress-edit budget | 20 edits/s process-wide |

Round-robin would put `/sh` on worker 1, the Stop callback on worker 2, and the
FSM message on worker 3. Hashing `from.id` to a shard keeps every update from
one user on one worker, so all of that behaves exactly as it does today.

`zlib.crc32` is used because Python's `hash()` is randomised per process.

---

## Folder layout

| File | Purpose |
|---|---|
| `lb/simple.py` | **default** `python main.py` mode: polls, routes over child stdin, no Redis |
| `engine_pool.py` | least-connections pool for the 16 Shopify checkout hosts |
| `lb/ingress.py` | aiohttp webhook receiver; validates, dedupes, XADDs to a shard |
| `lb/standalone.py` | `LB_MODE=redis`: polls Telegram, routes onto streams, supervises workers |
| `lb/worker.py` | one shard consumer; imports `main.py`, calls `dp.process_update` |
| `lb/routing.py` | stable user → shard mapping |
| `lb/config.py` | all environment settings and validation |
| `lb/redis_streams.py` | stream/key names, the atomic dedupe+XADD, consumer groups |
| `lb/interprocess.py` | `flock`/`msvcrt` around `orders.json` / `settings.json` writers |
| `lb/metrics.py` | minimal Prometheus text exporter |
| `Dockerfile` | one image for ingress and workers |
| `docker-compose.yml` | Redis + bootstrap + ingress + 4 workers + Caddy |
| `Caddyfile` | TLS termination and automatic certificates |
| `scripts/set_webhook.py` | set / inspect / delete the Telegram webhook |
| `tests/` | routing, ingress, standalone and JSON-state unit tests |

No handler in `main.py` or `database.py` was modified. The worker imports the
existing `bot` and `dp`, installs the same thread pools via `_on_startup`, and
calls the same `process_update` that aiogram's webhook executor uses. `main.py`
gained one branch at its entry point for `LB_ENABLED`.

---

## Three ways to run it

| | **Simple** (`python main.py`) | Redis queue (`LB_MODE=redis`) | Webhook (`docker compose up`) |
|---|---|---|---|
| Telegram transport | polling | polling | webhook |
| Update transport | child's stdin | Redis streams | Redis streams |
| Needs Redis | **no** | yes | yes |
| Needs a public HTTPS domain | **no** | no | yes |
| Needs MySQL to shard | yes | yes | yes |
| Workers | child process per shard | subprocess per shard | container per shard |
| Survives a worker crash | update is lost | replayed | replayed |
| Fits a single host | **yes** | needs Redis add-on | no (see below) |

All three use the same router (`routing.py`) and the same handlers, so the
stickiness rules apply to all of them. Start with **simple**; move up only when
losing an occasional update actually costs you something.

---

## Shopify checkout engine pool

`/sh` and `/msh` send each card through `loadbalancer/engine_pool.py`, which
load-balances across every host in `SHOPIFY_API_URLS`:

| Setting | Default | Meaning |
|---|---:|---|
| `ENGINE_ENDPOINT_CONCURRENCY` | 200 | simultaneous checkouts per host |
| `ENGINE_MAX_CONCURRENCY` | 3200 | aggregate cap (16 hosts x 200) |
| `ENGINE_FAILURE_THRESHOLD` | 3 | consecutive failures before a host is parked |
| `ENGINE_COOLDOWN` | 90 | seconds a failed host stays out of rotation |
| `ENGINE_QUEUE_TIMEOUT` | 60 | max wait for a free engine slot |

Selection is **least-connections** with a round-robin tie-break, so a slow host
sheds load instead of making the other 15 idle. The aiohttp connector uses the
same per-host and aggregate limits.

At the full 3200 slots the process can hold ~3200 engine sockets. Raise the
host's file-descriptor limit (`ulimit -n 65535`) or lower
`ENGINE_ENDPOINT_CONCURRENCY`; the default container limit is often 1024.

These are concurrency limits, not a fixed requests-per-second rate. At a 10s
engine response time, 200 in-flight checks per host is roughly 20 checks/s per
host (about 320/s across all 16).

`/msh` still runs `min(plan.workers, MSH_MAX_WORKERS, cards)` checks at once.
Raise the plan's `workers` in the plan editor when a single run should consume
the whole pool.

In any sharded deployment (simple `LB_ENABLED` children or the Compose
workers) every process owns its own pool. Divide the bot-wide budget per
worker to keep the total at 200 per host. With 4 workers:

```dotenv
ENGINE_ENDPOINT_CONCURRENCY=50
ENGINE_MAX_CONCURRENCY=800
```

---

## Simple mode: `python main.py`

The default when `LB_ENABLED=1`. No Redis, no broker, no new dependency — the
transport is the child's **stdin**, one compact JSON line per update.

* this process stays the only Telegram consumer (`getUpdates`) and does nothing
  but poll → hash the user onto a shard → write a line to that child,
* one child process per shard runs the handlers, with `LB_WORKER_CONCURRENCY`
  updates in flight each,
* a dead child is restarted; Ctrl-C closes each child's stdin, and the EOF makes
  it drain its in-flight updates before exiting.

```bash
export BOT_TOKEN=...          # what you already set to run the bot
export LB_ENABLED=1
python main.py
```

PowerShell: `$env:BOT_TOKEN = "..."; $env:LB_ENABLED = "1"; python main.py`.
There is no `.env` loading outside Docker Compose — simple mode reads the
environment, exactly like `python main.py` already does for `BOT_TOKEN`.

What to expect in the log: `polling as @yourbot`, then one `shard N started`
line per shard, then `load balancer up`.

### Sharding needs MySQL

On `local_db.json` the supervisor **clamps `LB_SHARDS` to 1** and says so:
separate processes would each hold their own copy of credits, plans and users.
So on a local database this runs as a correct single-worker passthrough, and
becomes a real load balancer the moment `MYSQL_URL` is set. Nothing else to
change.

### Trade-offs, stated plainly

* **An update in a pipe or in a dying child is lost.** There is no ack and no
  replay. For a card-checking bot that means a user re-sends a command; if that
  is unacceptable, use `LB_MODE=redis`.
* **A slow child applies backpressure, it does not drop.** The child stops
  reading stdin at its concurrency limit, the pipe fills, and the parent's
  writer thread waits. Polling itself keeps running.
* `LB_SKIP_UPDATES=1` (the default) drops the queued backlog on start, matching
  today's `start_polling(skip_updates=True)`. Set `0` to process it.
* A webhook left over from `scripts/set_webhook.py` makes `getUpdates` return
  409, so the supervisor calls `deleteWebhook` on start. Going back to webhook
  mode means re-running `set_webhook.py`.

---

## Quick start (webhook mode)

### 1. DNS and ports

Point a domain at the host and open `80/tcp`, `443/tcp` and `443/udp` (Caddy
needs port 80 for the HTTP-01 challenge and redirect). The webhook URL must be
HTTPS; Telegram rejects plain HTTP.

### 2. Configure

```bash
cd loadbalancer
cp .env.example .env
```

Fill in at least:

```dotenv
BOT_TOKEN=...
MYSQL_URL=mysql://user:password@host:3306/database
LB_DOMAIN=bot.example.com
LB_PUBLIC_URL=https://bot.example.com
LB_WEBHOOK_PATH_SECRET=<output of: openssl rand -hex 24>
LB_WEBHOOK_HEADER_SECRET=<output of: openssl rand -hex 24>
```

`MYSQL_URL` is mandatory. A sharded worker refuses to start if `database.py`
falls back to `local_db.json`, because every worker would then have an
independent copy of plans, credits and users. For a single-worker local test
only, set `LB_REQUIRE_MYSQL=0`.

### 3. Start

```bash
cd loadbalancer
docker compose up -d --build
docker compose ps
```

Wait for `redis`, `ingress` and all `worker-*` to report healthy. MySQL
initialisation is serialised with a Redis lease, so only one worker creates
tables/seeds plans on first boot.

The `bootstrap` service is a one-shot container that runs `database.init_db()`
before any worker starts. It seeds the shared `/data` volume (so four workers
never race the first copy of `settings.json`/`orders.json`) and exits non-zero
if MySQL is unreachable — in that case the workers deliberately stay down
instead of each falling back to a private `local_db.json`.

### 4. Register the webhook

```bash
python loadbalancer/scripts/set_webhook.py --drop-pending
python loadbalancer/scripts/set_webhook.py --info
```

`--drop-pending` discards the backlog left over from polling. Omit it if you
want Telegram to deliver the queued updates.

`getWebhookInfo` should show your URL, `allowed_updates: ["message",
"callback_query"]`, and no `last_error_message`.

### 5. Smoke test

Send `/start`, `/bal`, then a small `/msh` from a test account. Watch:

```bash
docker compose logs -f ingress worker-0
```

The ingress logs one line per Redis problem, not per update. The workers log
startup, failures and shutdown only; aiogram's per-update INFO logging is
suppressed at scale.

---

## Sizing for 200–300 concurrent users

The defaults assume **4 workers** and keep the total bot-wide budgets close to
the previous single-process configuration:

| Resource | Per worker | 4 workers | Why |
|---|---:|---:|---|
| In-flight updates | 48 | 192 | short commands run now; long `/msh` runs wait in Redis |
| `HEAVY_MAX` | 40 | 160 | same global gate capacity as before |
| `GATE_MAX` | 20 | 80 | same per-gate cap as before |
| `API_MAX_INFLIGHT` | 16 | 64 | Telegram is bot-wide; do not multiply this blindly |
| `PROGRESS_EDITS_PER_SECOND` | 5 | 20 | same disposable-edit budget as before |
| `DB_POOL_SIZE` | 8 | 32 | keep MySQL connections below its `max_connections` |
| `MSH_MAX_WORKERS` | 8 | — | per `/msh` run, not global |

For **300 users** the 4-worker defaults are still within the old bot-wide
budgets. If you want more headroom, add workers **and divide the bot-wide
budget**, e.g. for 6 workers:

```dotenv
LB_SHARDS=6
LB_WORKER_CONCURRENCY=48
HEAVY_MAX=26
GATE_MAX=13
API_MAX_INFLIGHT=10
PROGRESS_EDITS_PER_SECOND=3
DB_POOL_SIZE=5
```

Use these formulas when changing the worker count:

```
API_MAX_INFLIGHT          ≈ 64 / workers
PROGRESS_EDITS_PER_SECOND ≈ 20 / workers
HEAVY_MAX                 ≈ 160 / workers
GATE_MAX                  ≈ 80 / workers
DB_POOL_SIZE              ≈ 32 / workers
```

Raising `HEAVY_MAX` above the total 160 only helps if the Shopify engine and
proxy pool can absorb it. Raising `API_MAX_INFLIGHT` above ~64 total does not
increase Telegram's bot-wide message rate; it only increases 429 retries.

**What this scales:** event loops, JSON/HTML/regex CPU, DB wait isolation, and
burst absorption. **What it does not scale:** Telegram's outbound rate limit,
engine/proxy throughput, MySQL latency, and a single `/msh` run's internal
worker count. Those need their own tuning (`mass_limit`, `/set_lmt`, proxy
quality, engine capacity).

---

## Reliability semantics

- **Ingress** returns `503` if Redis is unavailable, so Telegram retries
  instead of dropping the update. `200` means "durably queued".
- **Enqueue is atomic**: the dedupe marker and the `XADD` are a single Lua
  script, so a crash can neither lose an update nor enqueue it twice.
- **Dedupe**: ingress keeps `seen:<update_id>` for 1 hour; workers keep
  `done:<update_id>` for 24 hours. Telegram retries and crash recovery cannot
  double-charge a card run.
- **At-least-once delivery, at-most-once execution**: a message is XACKed after
  dispatch. If a worker dies mid-handler, the pending message is XCLAIMed after
  `LB_CLAIM_IDLE_MS` (120s), but the `done` marker makes the reclaim a no-op.
  A crash exactly between state changes inside a handler is still a partial
  transaction; the bot has no cross-table transaction today.
- **Backlog**: Redis streams are trimmed to `LB_STREAM_MAXLEN` (200k entries,
  ~hundreds of MB). With `maxmemory-policy noeviction`, a full Redis makes the
  ingress return 503 rather than silently dropping updates.
- **Worker crash**: the process exits non-zero and Docker restarts it; the
  shard's queued updates are still in Redis, and pending ones are reclaimed.
- **Graceful deploy**: SIGTERM stops reads, waits up to
  `LB_SHUTDOWN_TIMEOUT=30s` for in-flight handlers, then cancels. Long `/msh`
  runs are interrupted; deploy during low traffic.
- **File state**: `orders.json` and `settings.json` are shared through the
  `botdata` volume and protected by `flock` across workers. This assumes a
  single host / shared volume with working `flock`.

---

## Operations

```bash
cd loadbalancer

docker compose ps
docker compose logs -f --tail=100 ingress
docker compose logs -f --tail=100 worker-0

docker compose exec redis redis-cli XLEN lb:updates:0
docker compose exec redis redis-cli XPENDING lb:updates:0 lb-workers
docker compose exec redis redis-cli XLEN lb:dead
```

Metrics (Prometheus text format) are exposed on `:8080/metrics` inside each
container. Scrape them through your monitoring agent or publish the port
temporarily; do not expose Redis or the ingress directly to the internet.

Metric names include:

```
lb_ingress_updates_total
lb_ingress_enqueued_total
lb_ingress_duplicates_total
lb_ingress_redis_errors_total
lb_worker_messages_total
lb_worker_processed_total
lb_worker_failed_total
lb_worker_reclaimed_total
lb_worker_in_flight
lb_worker_dead_lettered_total
lb_worker_redis_up
```

### Scaling the number of workers

Shards are fixed at deploy time because the mapping is
`crc32(user_id) % LB_SHARDS`. To go from 4 to 6:

1. Stop producers: `set_webhook.py --delete` (or accept remapping during a
   low-traffic window).
2. Set `LB_SHARDS=6` in `.env` and add `worker-4`/`worker-5` services in
   `docker-compose.yml` with `LB_SHARD_INDEX: "4"` and `"5"`.
3. Adjust the per-worker budgets using the formulas above.
4. `docker compose up -d --build`.
5. Re-register the webhook.

Changing `LB_SHARDS` remaps some users to different workers, so an in-progress
FSM flow (shop/proxy/plan editor) can be lost. MemoryStorage has always been
lost on restart; if that matters, migrate FSM to a shared Redis storage before
scaling frequently.

### Switching back to long polling

```bash
python loadbalancer/scripts/set_webhook.py --delete --drop-pending
python main.py
```

Never run `python main.py` while the webhook is active: `getUpdates` and
`setWebhook` conflict with `409`.

---

## Security

- The webhook URL contains `LB_WEBHOOK_PATH_SECRET`; wrong paths get `404`.
- If `LB_WEBHOOK_HEADER_SECRET` is set, Telegram must also send the matching
  `X-Telegram-Bot-Api-Secret-Token`; otherwise `403`.
- Caddy obtains and renews TLS certificates automatically for `LB_DOMAIN`.
- `.env` contains the bot token and MySQL password. It is listed in
  `loadbalancer/.gitignore` and is not copied into the image.
- Keep Redis on the private compose network. It has no published port.
- Rotate the bot token and webhook secrets if the host is compromised, then
  re-run `set_webhook.py`.

### Using nginx instead of Caddy

Caddy is only the TLS edge. Any proxy works as long as it forwards
`POST /tg/*` to `ingress:8080` with the body and the
`X-Telegram-Bot-Api-Secret-Token` header intact. With nginx:

```nginx
location /tg/ {
    proxy_pass http://ingress:8080;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Telegram-Bot-Api-Secret-Token $http_x_telegram_bot_api_secret_token;
    proxy_read_timeout 30s;
    client_max_body_size 4m;
}
```

The ingress remains the component that hashes users onto shards; nginx does not
do the balancing itself.

---

## Local verification (no Telegram)

```bash
python -m compileall -q main.py database.py loadbalancer
python -m unittest discover -s loadbalancer/tests -t .
```

The routing tests do not need Redis, a bot token or aiogram. A full local stack
needs MySQL; without it, set `LB_REQUIRE_MYSQL=0` and run exactly one worker
(the local JSON fallback is not safe for multiple processes).

### Requirements

- Docker Engine 24+ with Compose v2.
- Redis **6.2 or newer** (recovery uses `XPENDING ... IDLE`, added in 6.2).
  The compose file pins `redis:7-alpine`.
- Python 3.11 on the machine that runs `scripts/set_webhook.py`.

---

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `409 Conflict` in logs | `python main.py` polling is still running, or an old webhook consumer exists. `set_webhook.py --delete`, stop polling. |
| Telegram `getWebhookInfo` shows `last_error_message: 502` | Caddy/ingress down or DNS/TLS not ready. `docker compose logs caddy ingress`. |
| ingress returns `503 queue unavailable` | Redis down or out of memory (`noeviction`). Check `docker compose logs redis`; raise `maxmemory` or drain the backlog. |
| `Refusing to start a sharded worker` | MySQL is unreachable and `database.py` fell back to local JSON. Fix `MYSQL_URL`, or set `LB_REQUIRE_MYSQL=0` only for one worker. |
| `bootstrap` service exited with code 1 | MySQL was unreachable at start-up (it deliberately refuses to fall back to local JSON). Fix `MYSQL_URL`/network and `docker compose up -d`. After recreating the MySQL database, re-run it explicitly with `docker compose run --rm bootstrap`. |
| Updates for one user are delayed | That user's shard is busy with a long `/msh`; check `lb_worker_in_flight` and `XLEN` for that shard. Add workers/shards if sustained. |
| `duplicate update ... skipped` warnings | Normal during Redis/worker recovery; the dedupe marker prevented a double run. |
| Webhook works but no replies | Check worker logs for Telegram `RetryAfter`/`Chat not found`; the token may be wrong or the bot removed from the chat. |
| Orders lost / duplicate ids | `flock` not working on the shared volume. Keep one host or use a filesystem with working POSIX locks. |

---

## Limitations / next steps

- `MemoryStorage` FSM is per worker. Sticky sharding keeps it consistent during
  normal operation, but a worker restart or shard-count change loses an
  in-progress flow. Shared FSM storage (Redis) is the next step if this becomes
  a problem.
- One worker per shard. Do not `--scale worker-0=2`: two processes would split
  the same user's updates and break `_user_locks`/`/msh` stop flags.
- The owner panel's **Restart** button does `os.execl` inside the worker that
  received the callback, so it restarts that one shard (the worker rewrites
  `sys.argv` so the exec uses `python -m loadbalancer.lb.worker`). Use
  `docker compose restart` to restart every shard.
- Destructive owner actions (`/import confirm`, `/broad`, `/stats`) run inside a
  single worker while the others keep serving. They are safe on MySQL, but run
  `/import confirm` during low traffic.
- The bot-wide Telegram send rate is the hard wall. This deployment removes
  local bottlenecks; it cannot raise Telegram's limit.
- The load balancer does not change `/msh`'s own `MSH_MAX_WORKERS` or the
  `mass_limit`; tune those separately.
