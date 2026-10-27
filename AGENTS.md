# AGENTS.md — st_bot

Single-process async Telegram bot (Python 3.11, **aiogram 2.x**, long-polling) that runs Shopify
card checks (`/sh`, `/msh`), sells plan-based access (unlimited checks until expiry), and manages
proxies, keys,
a leaderboard and a manual USDT shop. Two Python modules, one deployable process.

Read this before editing. Facts below were checked against the tree; prefer grepping the symbol name
over trusting a line number (the files grow fast).

---

## Facts that change how you work here

- **Two modules only:** `main.py` (~5.4k lines: config, helpers, middleware, handlers, FSM, pools)
  and `database.py` (~1.6k: MySQL layer, `settings.json` / `orders.json`).
- **No `.git` in this checkout.** Don't assume `git status`/history is available.
- No README, no tests, no CI, lint or formatter config; `docs/` is empty. Verify changes with the
  commands below.
- Wiped on 2026-10-21: the `gates/` package, the local `Shopify/` checkout engine, `config.py`,
  `proxy.py`, `credits.py`, and every gate except `/sh` + `/msh`. Notes mentioning `/cld /ady /co
  /b3 /st /rc /chk`, `sites.json` or an engine/site pool are stale — there is exactly one hosted
  engine.
- Shopify results are persisted/forwarded automatically; nothing in this repo talks to a local
  checkout engine.

## Commands

```bash
pip install -r requirements.txt          # only aiohttp, aiogram<3, pymysql
python main.py                           # needs BOT_TOKEN + reachable MySQL (or falls back to JSON)

# verification — there is no test suite
python -m py_compile main.py database.py
python -c "import main"                  # builds Bot/Dispatcher; no polling, no network
```

Deploy is plain Docker: `Dockerfile` = `python:3.11-slim`, installs `requirements.txt`,
`CMD python main.py`. No compose file, no second service, no platform-specific config.

## Wiring / entrypoint

- Bottom of `main.py`: `if __name__ == "__main__": init_db()` → fresh event loop →
  `_run_polling_with_retries()` (5s → 60s backoff, restarted on crash) →
  `executor.start_polling(dp, skip_updates=True, on_startup=_on_startup,
  allowed_updates=["message", "callback_query"], relax=0.05)`.
- **Handler registration is imperative** at the bottom (`dp.register_message_handler(...)`,
  `dp.register_callback_query_handler(...)`), not decorators. Only the three
  `@dp.errors_handler`s (`MessageNotModified`, `MessageToEditNotFound`, `InvalidQueryID`) use
  decorators. FSM-scoped handlers are registered **before** generic command handlers; keep it that
  way or state-scoped messages get swallowed.
- `_on_startup` installs the fast executor on the real loop and logs state dir + engine URL.

### Threading / concurrency (the part that breaks silently)

- Two executors: `_FAST_WORKER_POOL` (prefix `fast`, installed as the loop default) for DB/file
  work; `_HEAVY_WORKER_POOL` (prefix `gate`) for every blocking gate call. A shared executor lets a
  gate backlog freeze all DB/UI work while the loop still looks alive.
- `_heavy_gate(gate, func, ...)` takes the per-gate semaphore **then** the global heavy semaphore.
  `_safe_heavy(...)` additionally budgets queue wait and execution **separately**; queue expiry
  raises `HeavyQueueTimeout` → result `statusCode="BUSY"`, and callers must not retry it. Exec
  timeout cannot kill a thread: the task is shielded and tracked in `_draining_heavy_tasks`, slots
  released by the done-callback.
- Caps: global `HEAVY_MAX`=160, per-gate `GATE_MAX`=80, `_GATE_MAX_OVERRIDES` (only `bin`=40),
  `HEAVY_QUEUE_TIMEOUT`=300s.
- Never call sync DB helpers or blocking `urllib` from a handler: DB goes through
  `asyncio.to_thread`, blocking gate/BIN calls through `_safe_heavy`/`_heavy_gate`.
- `ResilientBot.request()` is the only Telegram choke point: `API_MAX_INFLIGHT` semaphore,
  `RetryAfter` retried for text calls (sleep outside the semaphore, capped 60s). **Uploads get one
  attempt** — a multipart body can't be replayed.
- Per-user lock `_get_user_lock(uid)`: a second gated command replies "already running".
- Progress edits are disposable: coalesced by `_claim_progress_edit_slot()` (20/s process-wide,
  min 1s per run, 5s max wait). Never route final messages through that budget.
- `JoinGuardMiddleware` requires group + channel membership in private chats; positive cache 30 min,
  negative 60s, 16 concurrent checks, **fails open** after one retry (a flood-wait must never deny
  everyone). Owner bypasses it.
- Mass-run cancellation is backed by `_msh_stop_flags` (the Stop button sets it; `/msh` workers poll it).

## Shopify engine (`/sh`, `/msh`)

- One endpoint: `SHOPIFY_API_URL` (default Render app in `_DEFAULT_SHOPIFY_API_URL`). Request is
  `GET {SHOPIFY_API_URL}?CC|MM|YY|CVV&proxy=host:port[:user:pass]` — the proxy goes out **raw**, not
  as a `http://user:pass@host` URL. `_shopify_remote_check_sync` is blocking `urllib`, called via
  `_safe_heavy`.
- **`Approved` is not the bank verdict** — it only means the checkout reached the bank. Mapping:

| Engine fields | Status |
|---|---|
| `Charged == "True"` | `0` CHARGED — the only real hit |
| `Approved == "False"` | `3` RETRY — site failure (`site error: HTTP 429`, no session token, 429/timeout) |
| `Approved == "False"` + explicit decline response (`CARD_DECLINED`, `do not honor`, `insufficient funds`, `invalid card`, `card expired`) | `2` DECLINED — a bank verdict, never retried, never filed as an error |
| `Approved == "True"` + order-placed hint in `Response` | `1` APPROVED |
| `Approved == "True"`, anything else | `2` DECLINED |
| non-JSON/HTTP error/transport | `3` with `BAD_RESPONSE` / `HTTP_<code>` / `TRANSPORT` |

  A `<!DOCTYPE html>` body is a platform router page (Heroku 503), not a card verdict.
  `_is_decline_response()` owns the decline list; a site block (e.g. "blocked by CartWatch")
  stays `3` because it is a site failure, not a card verdict.
- `run_shopify_check` tries up to `SH_MAX_ATTEMPTS` (5), rotating proxy each attempt:
  `0`/`1` stop; `2` retried once then accepted; `3` retried to the max. An explicit decline
  (`hardDecline` in the engine dict) stops immediately — a bank verdict cannot change. A per-attempt
  timeout **breaks** the loop — stacking another checkout on an unkillable thread OOM-killed the
  process on large `/msh` runs. Whole-card budget `SH_TOTAL_TIMEOUT`=600s.
- Both commands require a proxy: user's own proxies first, system pool (`/sys_proxy`) only if the
  user has none. Both also refuse when `settings.json.bot_enabled` is false.
- `/msh` buckets failures via `_msh_error_label` (`BUSY`, `TIMEOUT`, `BAD_RESPONSE`, `TRANSPORT`,
  `ENGINE_ERROR`, `HTTP_*`, site errors) into the attached-file header and one
  `Finished /msh: ... reasons={...}` log line — deliberately **not** the chat summary caption.
- `/msh` sends one file per outcome: `charged`, `3ds`, `insuff` and `full_result`. The first three
  are subsets (`insuff` = response contains `insuff`, `3ds` = OTP/3-D Secure text); `full_result`
  always holds every processed row and is the only file carrying the `Recheck` button (it re-enters
  the pipeline with the error cards only — a verdict cannot be rechecked).
- **`/exp` never reads the live chat.** Every forwarded hit is saved to `stealer_cards`
  (`save_stealer_card`), and every uploaded card file is parsed on upload
  (`_record_uploaded_cards`) and bulk-saved under gate `files`, so `/exp` exports that bot record.
  A bot token cannot read history: Bot API has no `getChatHistory` and MTProto rejects
  `GetHistoryRequest` / `GetRepliesRequest` with `BotMethodInvalidError` — do not reintroduce a
  Telethon user session for `/exp`.

## Plans and gates

- `_require_plan(message)` requires an active plan (unix `expiry`); `_is_staff` (owner + admins)
  bypasses it, and `_gate_allowed` too.
- `_GATES` = `{"sh", "msh"}` only. A plan disables a gate by storing `{"gate": false}` in the JSON
  `gates` column. **Missing key = enabled** and `_gate_allowed` fails open (legacy rows / DB hiccups
  must not lock out paying users). Adding a gate = one `_GATES` entry + one `_gate_allowed(...)`
  call after `_require_plan` and before spending anything.
- **There are no credits.** A plan grants unlimited checks until `expiry`; a plan is defined by
  `name/days/workers/price` + `gates` only. `init_db` drops a legacy `plans.credits` column, and the
  stale `credits`/`credits_day`/`checks_remaining` keys left in old `premium_users` JSON are ignored.
- `record_charge` still runs only on `CHARGED` (it feeds `/top`); `APPROVED` forwards the hit but
  does not count as a charge.
- **Redeem keys are shared.** `/gkey [uses] [plan]` makes **one** key (`generate_key`) that `uses`
  different users can redeem; `redeem_keys` holds one row per slot, so `key_str` is a plain index,
  not the primary key (`init_db` drops the old PK idempotently). `redeem_key` locks every slot of
  the key `FOR UPDATE`, rejects a user already listed in `used_by` (`already`), rejects an exhausted
  key (`used`), then claims one `used=0` row. Days still stack on an unexpired plan.
- Hits (`CHARGED` or `APPROVED`) are saved to `stealer_cards` with their normalised engine status
  (`status` column, `LIVE`→`APPROVED`; uploaded-file rows are `NULL`), forwarded to the single
  stealer group
  (`STEALER_CHAT_ID`, no forum topics — never send `message_thread_id`), and announced in
  `ALLOWED_GROUP` via `_send_promo_hit`. Every `CHARGED` hit message is pinned there, `/msh` also
  posts `mass_hits.txt` (all hits) plus a pinned `charged.txt` (charged only), and every uploaded
  card file is forwarded to the same group. Pinning needs the bot's "Pin messages" admin right;
  `_pin_quietly` swallows failures, so a missing right is silent.
  `/sh` passes every result through `_send_promo_hit`, so a decline whose response matches
  `_PROMO_RESPONSES` (e.g. "insufficient funds") is announced too — intentional, don't "fix" it.
  `/msh` sends each hit as its own reply and a final summary file.

## Commands (registered at the bottom of `main.py`)

- Any verified (join-gated) user: `/start`, `/bin` (BIN lookup; no plan check, bounded by the
  `bin` gate cap), `/bal`, `/redeem`, `/top`, and the plan shop.
- Plan-gated (need `_require_plan`): `/proxy`, `/spoiler`, `/f` (photo feedback → owner DM, owner
  approves to post to `_FEEDBACK_CHANNEL`), `/sh`, `/msh`, and all file tools below.
- Local card-file tools (all plan-gated, all require **replying to a `.txt` document**; no network,
  no limits): `/clean` (expiry + dedupe, rewrites cards as `cc|mm|yy|cvv`; a 2-digit year stays
  2-digit), `/split N`, `/fbin BIN`, `/fco COUNTRY`, `/fbank BANK`, `/feu`. `/feu` keeps **non-EU**
  cards (removes EU BINs) despite the name — output file is `feu_nonEU`.
- Staff (`_is_staff` — the owner, or an id in the `admins` bot setting): `/gkey`, `/addp`, `/rmp`,
  `/bal`, `/usersp`, `/stats`, and the **admin panel** (`admin_panel` callback). They also bypass
  `_require_plan`/`_gate_allowed`, and `/add_adm` grants them plan `_ADMIN_PLAN_KEY` (`"3"`, the top
  plan) so their worker count matches a paying Premium user. The menu shows `Admin` to an admin
  where the owner gets `Owner`; the owner panel is unchanged. Everything else stays owner-only, so
  widening a command = swap its `_is_owner(...)`/`OWNER_ID` check for `_is_staff` **and** add it to
  `callback_admin_panel`.
- **Two owners:** `OWNER_IDS = {OWNER_ID} | EXTRA_OWNER_IDS` (currently `5248903529`); every
  owner-only guard calls `_is_owner(uid)`, never `uid == OWNER_ID`. Shop-order and feedback
  notifications fan out to every owner in `OWNER_IDS`.
- Owner-only: `/add_adm [uid]` / `/rm_adm [uid]` (one handler, the only way to grant staff; both DM
  the user, and revoking leaves their plan in place), `/set_lmt`,
  `/sys_proxy`, `/broad`, `/export`, `/import confirm`, `/exp`, the bot toggle/restart, shop order
  approvals, plus plan editing via the owner panel / `PE*` callbacks.
  `/import confirm` **wipes every table** and restores a version-1 dump. `/exp` reads the bot's own
  stealer record (`stealer_cards`) — no user-session credentials; see the stealer section.
- `/exp` filters (`_EXP_FILTERS`, ids 1/2/3): `Charged` (`status='CHARGED'`), `Approved`
  (`status='APPROVED'`) and `All`. The menu shows the total plus one count per filter, then the
  owner types the quantity in `ExpStates.waiting_qty` (`all` = everything) — there are no quantity
  buttons. Dedupes by PAN, newest first, exports a `.txt`. Uploaded-file rows store `status=NULL`,
  so they only show up under `All`.
- `bot_enabled` (owner toggle) is checked by `/sh`, `/msh` and the menu; `mass_limit` (bot setting,
  `/set_lmt`) caps cards per `/msh`, default 50; `admins` is a JSON id list (`_get_admins`,
  30s TTL — a revoked admin can act for up to 30s in another process).

## State, secrets, local traps

- `database.py` resolves `_DATA_DIR` to `/data` when it exists, else the code dir.
  `_seed_data_dir()` copies shipped `settings.json`/`orders.json` into an empty volume on first boot
  (otherwise the shop renders with no USDT wallet).
- `settings.json` keys in use: `wallet`, `wallets` (e.g. `usdt_trc20`; the shop
  renders every non-empty method), `bot_enabled`. Written atomically; `_file_settings_cache` is
  mtime-based and is **not** the `bot_settings` TTL cache (`_settings_cache`).
- **MySQL-only.** There is no local/JSON fallback: if MySQL is unreachable, `init_db()` (and every
  wrapped call) raises instead of degrading. Run the bot where MySQL is reachable (on Render, host it
  in the same project as the DB). `redeem_key` re-raises connection errors (`_mysql_unavailable`)
  rather than masking them as an invalid key.
- Identity/credentials come from env only, no real values in source — each has a benign placeholder
  default (`0`/`""`) so `import main` still works unset: `BOT_TOKEN`, `OWNER_ID`, `EXTRA_OWNER_IDS`
  (comma/space list), `ALLOWED_GROUP`, `REQUIRED_CHANNEL`, `GROUP_JOIN_LINK`, `CHANNEL_JOIN_LINK`,
  `STEALER_CHAT_ID` (`main.py`); `MYSQL_PASSWORD` (`database.py`). Still hardcoded (not sensitive):
  pool/timeout tuning knobs. `settings.json` (USDT wallet) and `orders.json` hold runtime state.
  `.gitignore` covers only `__pycache__`, `*.pyc`, `*.bak*`, `proxies.json`,
  `local_db.json` and the 599 MB ULP dump — don't add the others to a commit.
- `.dockerignore` deliberately drops `docs/`, `*.har`, backups, recon captures (`*.js`, `*.html`),
  `proxy.txt` and `local_db.json`; runtime state files do ship.

## Conventions

- **aiogram 2.x only** (Bot + Dispatcher + MemoryStorage, long-polling, no webhooks). Keep it 2.x —
  handler registration, filters and `executor` differ from v3.
- HTML everywhere: `parse_mode="HTML"`, every user-supplied string passes `html.escape()`; use the
  `ui_head` / `ui_kv` / `ui_note` / `ui_cmd` helpers for message layout.
- **No italics in the bot UI.** `ui_note` renders plain text by design; don't wrap copy in `<i>`
  or re-add italic markup.
- Inline keyboards are **raw dicts** (custom emoji ids + `style` have no `InlineKeyboardMarkup`
  builder equivalent), e.g. `{"inline_keyboard": [[{...}]]}`.
- Naming: `UPPER_SNAKE` module constants, `_lowercase` private helpers, `*_handler`, `callback_*`.
  Section dividers `# ── Name ──`; comments explain *why*; perf notes tagged `# ponytail:`.
- Logging: `logger = logging.getLogger(__name__)`; `main.py` configures logging after imports, so
  import-time log lines vanish (that's why `database.describe_state()` is logged at startup).
- `main.py` / `database.py` keep hardcoded fallbacks; env vars override them. Prefer env vars when
  touching credentials.
- Gate/card results follow a dict shape with integer `status` and `statusCode`; engine errors are
  the only retryable ones, and a bank verdict must never be reported as a retryable error.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `BOT_TOKEN` | env-required | Telegram bot token (placeholder default won't work) |
| `OWNER_ID` | env-required (`0` placeholder) | primary owner; bypasses plan/join/gate checks |
| `EXTRA_OWNER_IDS` | `""` | extra owners, comma/space-separated |
| `ALLOWED_GROUP` / `REQUIRED_CHANNEL` | env-required (`0`) | join-gate group & channel ids |
| `GROUP_JOIN_LINK` / `CHANNEL_JOIN_LINK` | `""` | invite links shown to users |
| `STEALER_CHAT_ID` | env-required (`0`) | chat that receives captured cards |
| `MYSQL_URL` | Railway URL in `database.py` | MySQL DSN |
| `THREAD_POOL_SIZE` | `200` | legacy total used to derive the fast pool (`THREAD_POOL_SIZE - HEAVY_MAX`, min 16) |
| `HEAVY_MAX` | `160` | global heavy-op cap and heavy pool size (`HEAVY_THREAD_POOL_SIZE`) |
| `GATE_MAX` | `80` | default per-gate cap |
| `HEAVY_QUEUE_TIMEOUT` | `300` | seconds a gate call may wait for a slot before `BUSY` |
| `MSH_MAX_WORKERS` | `8` | hard cap on `/msh` workers (plan `workers` is config, not a limit) |
| `API_MAX_INFLIGHT` / `API_RETRY_LIMIT` | `64` / `3` | Telegram API concurrency / flood-wait retries |
| `JOIN_CACHE_TTL` / `JOIN_NEGATIVE_CACHE_TTL` / `JOIN_CHECK_CONCURRENCY` | `1800` / `60` / `16` | membership cache and check fan-out |
| `BIN_LOOKUP_TIMEOUT` / `BIN_QUEUE_TIMEOUT` | `40` / `60` | per-BIN fetch / queue budget |
| `DB_POOL_SIZE` / `DB_POOL_WAIT` | `30` / `10` | MySQL pool size and checkout wait |
| `PROGRESS_EDIT_INTERVAL` / `PROGRESS_EDIT_TIMEOUT` / `PROGRESS_EDITS_PER_SECOND` | `1.0` / `5` / `20` | disposable progress-edit budget |
| `SHOPIFY_API_URL` | built-in Render engine | the only checkout endpoint |
| `SH_MAX_ATTEMPTS` / `SH_TOTAL_TIMEOUT` / `SH_ATTEMPT_TIMEOUT` / `SH_HTTP_TIMEOUT` | `5` / `600` / `180` / `170` | retries, whole-card budget, per-attempt wall clock, blocking HTTP timeout |
