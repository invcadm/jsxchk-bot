#!/usr/bin/env python3
"""Register (or remove) the Telegram webhook for the load balancer.

Run from the repository root after ``loadbalancer/.env`` is filled in:

    python loadbalancer/scripts/set_webhook.py
    python loadbalancer/scripts/set_webhook.py --info
    python loadbalancer/scripts/set_webhook.py --drop-pending
    python loadbalancer/scripts/set_webhook.py --delete

Only the Telegram Bot API is used; this script does not need aiogram or Redis.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

_DEFAULT_ENV = Path(__file__).resolve().parents[1] / ".env"
_API = "https://api.telegram.org/bot{token}/{method}"
_ALLOWED_UPDATES = ["message", "callback_query"]


def load_env(path: Path) -> None:
    """Minimal .env loader. Existing environment variables win."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)


def _call(token: str, method: str, payload: dict | None = None) -> object:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(
        _API.format(token=token, method=method),
        data=data,
        headers=headers,
        method="POST" if data is not None else "GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = json.load(response)
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise SystemExit(f"Telegram HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise SystemExit(f"Cannot reach Telegram: {exc.reason}") from exc

    if not body.get("ok"):
        raise SystemExit(f"Telegram error: {body.get('description', body)}")
    return body.get("result")


def _redact(url: str) -> str:
    parts = urlsplit(url)
    if "/tg/" in parts.path:
        parent = parts.path.rsplit("/", 1)[0]
        return urlunsplit(
            (parts.scheme, parts.netloc, f"{parent}/***", parts.query, parts.fragment)
        )
    return url


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=_DEFAULT_ENV)
    parser.add_argument("--public-url", default=os.getenv("LB_PUBLIC_URL", ""))
    parser.add_argument("--secret", default=os.getenv("LB_WEBHOOK_PATH_SECRET", ""))
    parser.add_argument(
        "--header-secret", default=os.getenv("LB_WEBHOOK_HEADER_SECRET", "")
    )
    parser.add_argument("--max-connections", type=int, default=100)
    parser.add_argument("--drop-pending", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--delete", action="store_true")
    parser.add_argument("--info", action="store_true")
    args = parser.parse_args()

    load_env(args.env_file)

    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise SystemExit("BOT_TOKEN is not set (shell or loadbalancer/.env)")

    if args.info:
        info = _call(token, "getWebhookInfo")
        if isinstance(info, dict) and info.get("url"):
            info["url"] = _redact(info["url"])
        print(json.dumps(info, indent=2, ensure_ascii=False))
        return

    if args.delete:
        result = _call(
            token,
            "deleteWebhook",
            {"drop_pending_updates": bool(args.drop_pending)},
        )
        print(f"Webhook deleted: {result}")
        print("You can now run `python main.py` (long polling) again.")
        return

    public_url = (args.public_url or os.getenv("LB_PUBLIC_URL", "")).strip().rstrip("/")
    secret = (args.secret or os.getenv("LB_WEBHOOK_PATH_SECRET", "")).strip()
    header_secret = (
        args.header_secret or os.getenv("LB_WEBHOOK_HEADER_SECRET", "")
    ).strip()

    if not public_url:
        raise SystemExit(
            "Set LB_PUBLIC_URL=https://your.domain (or pass --public-url)"
        )
    if not public_url.startswith("https://"):
        raise SystemExit("Telegram requires an https:// webhook URL")
    if not secret:
        raise SystemExit(
            "Set LB_WEBHOOK_PATH_SECRET (or pass --secret); it must match the ingress"
        )

    url = f"{public_url}/tg/{secret}"
    payload = {
        "url": url,
        "allowed_updates": _ALLOWED_UPDATES,
        "max_connections": max(1, min(100, args.max_connections)),
        "drop_pending_updates": bool(args.drop_pending),
    }
    if header_secret:
        payload["secret_token"] = header_secret

    if args.dry_run:
        preview = dict(payload)
        preview["url"] = _redact(url)
        if "secret_token" in preview:
            preview["secret_token"] = "***"
        print(json.dumps(preview, indent=2))
        return

    result = _call(token, "setWebhook", payload)
    print(f"Webhook set: {_redact(url)}")
    print(f"allowed_updates={_ALLOWED_UPDATES} max_connections={payload['max_connections']}")
    print(f"Telegram result: {result}")
    print("Check it with: python loadbalancer/scripts/set_webhook.py --info")


if __name__ == "__main__":
    sys.exit(main())
