# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

All guidance for this repo lives in [AGENTS.md](AGENTS.md) — read it before editing. It is the single
source of truth for commands, architecture, concurrency rules, the Shopify engine, plans/credits,
state/secrets and conventions. This file only redirects there so the two don't drift apart.

Quick reference (details and caveats are in AGENTS.md):

```bash
pip install -r requirements.txt
python main.py                           # needs BOT_TOKEN + a reachable MySQL
python -m py_compile main.py database.py # verify (no test suite)
python -c "import main"                  # builds Bot/Dispatcher, no network
```

Two modules: `main.py` (config, helpers, middleware, handlers, FSM, thread pools) and `database.py`
(MySQL only — no local/JSON fallback). aiogram **2.x**, long-polling, imperative handler registration
at the bottom of `main.py`. See AGENTS.md for the parts that break silently (dual thread pools,
heavy-op semaphores, Shopify status mapping, credit deduction).
