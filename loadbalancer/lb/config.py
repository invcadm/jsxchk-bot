"""Environment-driven configuration for the ingress and the workers.

Every value has a production-safe default except the webhook secret and the
bot/MySQL credentials, which must be supplied by the operator.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

_SAFE_SECRET = re.compile(r"^[A-Za-z0-9_-]{8,256}$")


def _env_int(name: str, default: int, *, minimum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise RuntimeError(f"{name} must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise RuntimeError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_float(name: str, default: float, *, minimum: float | None = None) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise RuntimeError(f"{name} must be a number, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise RuntimeError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _secret(name: str, *, required: bool) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        if required:
            raise RuntimeError(
                f"{name} is required; generate one with: openssl rand -hex 24"
            )
        return ""
    if not _SAFE_SECRET.fullmatch(value):
        raise RuntimeError(
            f"{name} must be 8-256 chars of A-Z, a-z, 0-9, '_' or '-'"
        )
    return value


@dataclass(frozen=True)
class IngressConfig:
    """Settings for the stateless webhook receiver."""

    redis_url: str
    shards: int
    stream_prefix: str
    stream_maxlen: int
    dedupe_ttl: int
    webhook_path_secret: str
    webhook_header_secret: str
    host: str
    port: int
    redis_timeout: float
    log_level: str

    @classmethod
    def from_env(cls, *, webhook_required: bool = True) -> "IngressConfig":
        """``webhook_required=False`` for standalone (getUpdates) mode, which
        routes onto the same shards but has no public URL to protect."""

        return cls(
            redis_url=os.getenv("LB_REDIS_URL", "redis://redis:6379/0"),
            shards=_env_int("LB_SHARDS", 4, minimum=1),
            stream_prefix=os.getenv("LB_STREAM_PREFIX", "lb:updates"),
            stream_maxlen=_env_int("LB_STREAM_MAXLEN", 200_000, minimum=1_000),
            dedupe_ttl=_env_int("LB_INGRESS_DEDUPE_TTL", 3_600, minimum=60),
            webhook_path_secret=_secret(
                "LB_WEBHOOK_PATH_SECRET", required=webhook_required
            ),
            webhook_header_secret=_secret("LB_WEBHOOK_HEADER_SECRET", required=False),
            host=os.getenv("LB_INGRESS_HOST", "0.0.0.0"),
            port=_env_int("LB_INGRESS_PORT", 8080, minimum=1),
            redis_timeout=_env_float("LB_REDIS_TIMEOUT", 5.0, minimum=1.0),
            log_level=os.getenv("LB_LOG_LEVEL", "INFO").upper(),
        )


@dataclass(frozen=True)
class WorkerConfig:
    """Settings for one shard consumer."""

    redis_url: str
    shards: int
    shard_index: int
    stream_prefix: str
    group: str
    worker_name: str
    concurrency: int
    read_count: int
    block_ms: int
    claim_idle_ms: int
    claim_interval: float
    dedupe_ttl: int
    dead_stream: str
    health_host: str
    health_port: int
    require_mysql: bool
    startup_timeout: float
    shutdown_timeout: float
    redis_timeout: float
    log_level: str

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        shards = _env_int("LB_SHARDS", 4, minimum=1)
        shard_index = _env_int("LB_SHARD_INDEX", 0, minimum=0)
        if shard_index >= shards:
            raise RuntimeError(
                f"LB_SHARD_INDEX={shard_index} is outside LB_SHARDS={shards}"
            )

        default_name = f"worker-{shard_index}"
        return cls(
            redis_url=os.getenv("LB_REDIS_URL", "redis://redis:6379/0"),
            shards=shards,
            shard_index=shard_index,
            stream_prefix=os.getenv("LB_STREAM_PREFIX", "lb:updates"),
            group=os.getenv("LB_CONSUMER_GROUP", "lb-workers"),
            worker_name=os.getenv("LB_WORKER_NAME", default_name),
            concurrency=_env_int("LB_WORKER_CONCURRENCY", 48, minimum=1),
            read_count=_env_int("LB_READ_COUNT", 32, minimum=1),
            block_ms=_env_int("LB_BLOCK_MS", 2_000, minimum=100),
            claim_idle_ms=_env_int("LB_CLAIM_IDLE_MS", 120_000, minimum=10_000),
            claim_interval=_env_float("LB_CLAIM_INTERVAL", 15.0, minimum=1.0),
            dedupe_ttl=_env_int("LB_WORKER_DEDUPE_TTL", 86_400, minimum=60),
            dead_stream=os.getenv("LB_DEAD_STREAM", "lb:dead"),
            health_host=os.getenv("LB_WORKER_HEALTH_HOST", "0.0.0.0"),
            health_port=_env_int("LB_WORKER_HEALTH_PORT", 8080, minimum=1),
            require_mysql=_env_bool("LB_REQUIRE_MYSQL", True),
            startup_timeout=_env_float("LB_STARTUP_TIMEOUT", 120.0, minimum=5.0),
            shutdown_timeout=_env_float("LB_SHUTDOWN_TIMEOUT", 30.0, minimum=1.0),
            redis_timeout=_env_float("LB_REDIS_TIMEOUT", 5.0, minimum=1.0),
            log_level=os.getenv("LB_LOG_LEVEL", "INFO").upper(),
        )
