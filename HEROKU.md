# Deploy the Shopify bot on Heroku

The bot is a long-polling process, so it runs as a **worker dyno**, not a web
dyno. Telegram allows only one `getUpdates` consumer per token: run exactly one
worker. Do not scale the worker above 1 and do not run the bot anywhere else
with the same token.

Heroku has no free dynos; a worker dyno is billed for as long as it runs.

Files used by this guide:

| File | Purpose |
|---|---|
| `Procfile` | `worker: python -u main.py` |
| `.python-version` | pins Python 3.11 for the Heroku Python buildpack |
| `requirements.txt` | runtime dependencies |
| `Dockerfile` | optional container deploy |

---

## 0. Commit the deployment files

Heroku deploys **committed git content only**. Until these files are committed,
`git push heroku` will not include them and the app will have no worker process.
The same push must also include the load-balancer code (`main.py`,
`loadbalancer/engine_pool.py`, and the rest), otherwise the app exits on import.

```bash
git add -A
git status --short               # review: no .env, no local secrets
git commit -m "Add engine load balancer and Heroku deployment"
```

`.env` is gitignored and is never pushed. Heroku supplies the same values as
config vars instead.

---

## 1. Create the app and MySQL

```bash
heroku login
heroku create your-bot-name
```

If the app already exists, attach this repository to it instead:

```bash
heroku git:remote -a your-bot-name
```

The bot needs MySQL. Add **JawsDB MySQL** in the Heroku Dashboard
(**Resources -> Add-ons -> JawsDB MySQL**), or use an external MySQL server
reachable from Heroku. JawsDB is the simplest option because it hands you a
ready `mysql://USER:PASSWORD@HOST:3306/DATABASE` URL.

Copy that URL and set it as `MYSQL_URL`:

```bash
heroku config:get JAWSDB_URL
heroku config:set MYSQL_URL='mysql://USER:PASSWORD@HOST:3306/DATABASE'
```

Percent-encode special characters in the password (`@` -> `%40`, and so on) or
the URL will parse incorrectly. PlanetScale is not a drop-in choice here: it
requires TLS parameters that this code does not configure.

The code creates tables and seeds the default plans on first start.

---

## 2. Set config vars

Set the required bot variables (use your own values):

```bash
heroku config:set \
  BOT_TOKEN='123456:replace-me' \
  OWNER_ID='8293845504' \
  EXTRA_OWNER_IDS='5248903529' \
  ALLOWED_GROUP='-1002554500064' \
  REQUIRED_CHANNEL='-1003295210161' \
  GROUP_JOIN_LINK='https://t.me/+...' \
  CHANNEL_JOIN_LINK='https://t.me/...' \
  STEALER_CHAT_ID='-1004345394670'
```

Optional engine tuning for a small Heroku dyno:

```bash
heroku config:set \
  ENGINE_ENDPOINT_CONCURRENCY='10' \
  ENGINE_MAX_CONCURRENCY='160' \
  MSH_MAX_WORKERS='160' \
  DB_POOL_SIZE='5' \
  THREAD_POOL_SIZE='64' \
  HEAVY_MAX='48' \
  HEAVY_THREAD_POOL_SIZE='48' \
  GATE_MAX='24' \
  FAST_THREAD_POOL_SIZE='16' \
  API_MAX_INFLIGHT='16'
```

`ENGINE_MAX_CONCURRENCY` should be `16 x ENGINE_ENDPOINT_CONCURRENCY` while the
default 16 hosts are in use. Start small; 3200 sockets are too much for a
512 MB dyno.

The examples above use bash line continuations. In PowerShell, run each
`heroku config:set` on a single line instead.

Do **not** set `LB_ENABLED` for this deployment. It switches the bot into the
sharded load-balancer supervisor, which is not needed for one Heroku worker.

---

## 3. Deploy with the Python buildpack

```bash
heroku buildpacks:set heroku/python
heroku buildpacks                 # should list heroku/python
git push heroku master            # use "main" if that is your branch
heroku ps:scale worker=1          # non-web process types start at 0
heroku logs --tail
```

Heroku builds the slug with Python 3.11 because of `.python-version`, installs
`requirements.txt`, then starts the `worker` process from the `Procfile`.

Expected log lines:

```text
Starting polling loop...
State: /app holds: ...
Shopify engine pool: 16 hosts x 10 slots (global cap 160): ...
```

Check the process type and dyno state:

```bash
heroku ps
heroku config
```

If `heroku ps` shows no `worker` entry, the `Procfile` was not committed or was
not pushed. If it shows `worker.1: up`, polling is running.

---

## 4. Optional: deploy with Docker

Use this when you want the exact `python:3.11-slim` image from the repo.
With the container stack the `Procfile` is ignored; the Dockerfile `CMD` starts
the bot.

```bash
heroku stack:set container
heroku container:login
heroku container:push worker
heroku container:release worker
heroku ps:scale worker=1
heroku logs --tail
```

Heroku supplies config vars at runtime. `.env` is excluded by `.dockerignore`,
so it is never baked into the image.

---

## Important Heroku limitations

### Ephemeral filesystem

Heroku dynos have no persistent disk. The bot writes these files next to the
code:

- `settings.json` (wallet, bot enabled, spoiler, mass limit)
- `orders.json` (shop orders)
- `proxies.json` (if used)

They survive while the dyno runs, then reset on the next deploy or the normal
daily dyno restart. All MySQL tables (plans, users, keys, charges, proxies,
settings) survive.

On a deploy, the files are **not** reset to empty: the slug contains whatever
was committed in git. `settings.json` is tracked and carries the wallet
address, so the slug has a working shop screen on first boot. `orders.json` is
also tracked and currently contains a real order; scrub it before pushing if
that data should not reach Heroku.

For production shop orders, either:

1. migrate `settings.json` / `orders.json` to MySQL, or
2. run the bot on a VPS with a persistent disk.

The bot's scheduled Telegram DB backup (`DB_EXPORT_GROUP_ID`) is useful, but it
is a manual restore point, not persistent storage.

### Python 3.11 is deprecated on Heroku

Heroku deprecated Python 3.11 on 2026-10-26. The `3.11` alias still resolves to
3.11.18 today, but it will eventually stop building. The pin exists because
`aiohttp<3.9` does not build on Python 3.12+. When upgrading, raise aiohttp to
a 3.12/3.13-compatible release in the same change, then bump `.python-version`
and the Dockerfile base image.

### One worker only

More than one worker consumes `getUpdates` and the second gets
`409 Conflict: terminated by other getUpdates request`.

### Updates are dropped while the bot is offline

The polling loop uses `skip_updates=True`. Messages sent while the dyno is
restarting (deploy, crash, or the daily restart) are discarded rather than
processed afterwards. Keep the dyno healthy and avoid frequent deploys during
busy periods.

### Dyno sizing

| Dyno | Suggested `ENGINE_ENDPOINT_CONCURRENCY` | Total |
|---|---:|---:|
| Basic / Standard-1X (512 MB) | 10 | 160 |
| Standard-2X (1 GB) | 25 | 400 |
| Performance-M (2.5 GB) | 50 | 800 |

Watch memory with `heroku logs --tail` and lower the values if the dyno hits
its memory limit.

### Telegram output rate

Heroku does not increase Telegram's send limit. Heavy `/msh` runs still need
the bot-wide Telegram rate to be respected; keep `API_MAX_INFLIGHT` around 16
per dyno.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `409 Conflict` | Another bot process is polling with the same token. Scale worker to 1 and stop local `python main.py`. |
| `Can't connect to MySQL` | Check `MYSQL_URL`; the add-on must be attached to this app and reachable from Heroku. |
| Dyno crashes on boot | `heroku logs --tail`; usually a missing required config var or a Python/dependency build failure. |
| `settings.json`/orders reset | Expected on dyno restart; see the ephemeral filesystem section. |
| `worker` missing from `heroku ps` | `Procfile` was not committed before `git push heroku`; commit it and push again. |
| `Memory quota exceeded` (`R14`) | Lower `ENGINE_ENDPOINT_CONCURRENCY` and `ENGINE_MAX_CONCURRENCY`; use a larger dyno. |
| Build fails resolving Python | Check `heroku buildpacks` and that `.python-version` is committed; see the Python 3.11 note. |
| Too many open files / memory limit | Lower `ENGINE_ENDPOINT_CONCURRENCY`, `ENGINE_MAX_CONCURRENCY`, and `MSH_MAX_WORKERS`. |
