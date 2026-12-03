"""
Redis-backed shared API request-rate limiter for translation workers.

Note: This module enforces request frequency (RPM/RPS) across workers via a
Redis Lua token bucket. It does not claim to cover token-level quota accounting.
"""

from dataclasses import dataclass
import os
import re
import time
from typing import Any, Callable, Dict, Optional

from modules.pipeline_types import RateLimiterUnavailableError, ValidationError
from utils.config import BaseConfig, RateLimitConfig, RedisConfig
from utils.logger import setup_logger

try:
    import redis
except ImportError:  # pragma: no cover - optional in pure offline test environments
    redis = None

logger = setup_logger(
    name="RedisRateLimiter",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "rate_limiter.log"),
)

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil or last_refill == nil then
    tokens = capacity
    last_refill = now_ms
else
    local elapsed = math.max(0, now_ms - last_refill)
    tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
    last_refill = now_ms
end

if tokens >= 1 then
    tokens = tokens - 1
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill))
    redis.call('PEXPIRE', key, ttl_ms)
    return {1, 0}
else
    local missing = 1 - tokens
    local wait_ms = math.ceil(missing / refill_per_ms)
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill))
    redis.call('PEXPIRE', key, ttl_ms)
    return {0, wait_ms}
end
"""


def _sanitize_key_part(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"Rate limit key part '{field_name}' must be a non-empty string")
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", value.strip()).strip("-")
    if not cleaned:
        raise ValidationError(f"Rate limit key part '{field_name}' is empty after sanitization")
    return cleaned


def build_rate_limit_key(service: str, model: str, account_alias: str) -> str:
    """
    构造共享限流 Redis Key：rate_limit:{service}:{model}:{account_alias}。
    严禁将 API Key 等敏感凭证传入 account_alias 或 Key 中。
    """
    return (
        f"rate_limit:"
        f"{_sanitize_key_part(service, 'service')}:"
        f"{_sanitize_key_part(model, 'model')}:"
        f"{_sanitize_key_part(account_alias, 'account_alias')}"
    )


@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    wait_ms: int
    key: str


class RedisRateLimiter:
    def __init__(
        self,
        *,
        redis_client: Optional[Any] = None,
        service: Optional[str] = None,
        model: Optional[str] = None,
        account_alias: Optional[str] = None,
        max_requests: Optional[int] = None,
        window_seconds: Optional[float] = None,
        max_wait_seconds: Optional[float] = None,
        unavailable_pause_seconds: Optional[float] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        event_logger: Optional[Any] = None,
    ):
        self._redis_client = redis_client
        self.service = service or RateLimitConfig.SERVICE
        self.model = model or RateLimitConfig.MODEL
        self.account_alias = account_alias or RateLimitConfig.ACCOUNT_ALIAS
        self.key = build_rate_limit_key(self.service, self.model, self.account_alias)
        self.max_requests = max(
            1, int(RateLimitConfig.MAX_REQUESTS if max_requests is None else max_requests)
        )
        self.window_seconds = max(
            0.05,
            float(RateLimitConfig.WINDOW_SECONDS if window_seconds is None else window_seconds),
        )
        self.max_wait_seconds = max(
            0.0,
            float(
                RateLimitConfig.MAX_WAIT_SECONDS if max_wait_seconds is None else max_wait_seconds
            ),
        )
        self.unavailable_pause_seconds = max(
            0.0,
            float(
                RateLimitConfig.UNAVAILABLE_PAUSE_SECONDS
                if unavailable_pause_seconds is None
                else unavailable_pause_seconds
            ),
        )
        self.sleep_fn = sleep_fn
        self.clock_fn = clock_fn
        self.event_logger = event_logger

    def _get_client(self):
        if self._redis_client is not None:
            return self._redis_client
        if redis is None:
            raise RateLimiterUnavailableError("redis package is not installed")
        try:
            self._redis_client = redis.Redis(
                host=RedisConfig.REDIS_HOST,
                port=RedisConfig.REDIS_PORT,
                db=RedisConfig.REDIS_DB,
                password=RedisConfig.REDIS_PASSWORD,
                socket_timeout=RedisConfig.REDIS_SOCKET_TIMEOUT,
                socket_connect_timeout=RedisConfig.REDIS_SOCKET_TIMEOUT,
                decode_responses=True,
            )
            return self._redis_client
        except Exception as exc:
            raise RateLimiterUnavailableError(f"Failed to create Redis client: {exc}") from exc

    def try_acquire(self) -> RateLimitDecision:
        window_ms = max(1, int(round(self.window_seconds * 1000.0)))
        refill_per_ms = self.max_requests / float(window_ms)
        ttl_ms = max(window_ms * 2, 1000)
        try:
            client = self._get_client()
            raw = client.eval(
                TOKEN_BUCKET_LUA,
                1,
                self.key,
                self.max_requests,
                refill_per_ms,
                ttl_ms,
            )
            allowed = bool(int(raw[0]))
            wait_ms = max(0, int(raw[1]))
            return RateLimitDecision(allowed=allowed, wait_ms=wait_ms, key=self.key)
        except RateLimiterUnavailableError:
            raise
        except Exception as exc:
            logger.error(f"Redis rate limiter unavailable for key={self.key}: {exc}")
            raise RateLimiterUnavailableError(
                f"Redis rate limiter unavailable for key={self.key}: {exc}"
            ) from exc

    def acquire_or_wait(self, *, video_id: Optional[str] = None) -> Dict[str, Any]:
        waits = 0
        total_wait_ms = 0
        start = self.clock_fn()

        while True:
            try:
                decision = self.try_acquire()
            except RateLimiterUnavailableError as exc:
                if self.event_logger is not None:
                    self.event_logger.emit(
                        video_id=video_id,
                        stage="RedisRateLimiter",
                        event="rate_limiter_unavailable",
                        outcome="rate_limiter_unavailable",
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                        extra={"rate_limit_key": self.key},
                    )
                if self.unavailable_pause_seconds > 0:
                    logger.warning(
                        f"Pausing translation worker for {self.unavailable_pause_seconds}s "
                        f"due to unavailable Redis rate limiter ({self.key})"
                    )
                    self.sleep_fn(self.unavailable_pause_seconds)
                raise

            if decision.allowed:
                return {
                    "key": self.key,
                    "waits": waits,
                    "total_wait_ms": total_wait_ms,
                }

            elapsed = self.clock_fn() - start
            remaining = self.max_wait_seconds - elapsed
            if remaining <= 0:
                logger.warning(
                    f"Rate limit wait timeout ({self.max_wait_seconds}s) for key={self.key}; "
                    f"requeueing without counting failure"
                )
                if self.event_logger is not None:
                    self.event_logger.emit(
                        video_id=video_id,
                        stage="RedisRateLimiter",
                        event="rate_limiter_wait_timeout",
                        outcome="rate_limiter_unavailable",
                        error_type="RateLimiterUnavailableError",
                        error_message=f"Rate limit wait exceeded {self.max_wait_seconds}s",
                        extra={"rate_limit_key": self.key, "waits": waits},
                    )
                raise RateLimiterUnavailableError(
                    f"Rate limit wait exceeded {self.max_wait_seconds}s for {self.key}"
                )

            sleep_sec = min(max(decision.wait_ms / 1000.0, 0.01), remaining)
            waits += 1
            wait_step_ms = int(round(sleep_sec * 1000))
            total_wait_ms += wait_step_ms
            logger.info(f"rate_limited_wait key={self.key} wait_sec={sleep_sec:.3f} waits={waits}")
            if self.event_logger is not None:
                self.event_logger.emit(
                    video_id=video_id,
                    stage="RedisRateLimiter",
                    event="rate_limited_wait",
                    outcome="delayed",
                    duration_ms=float(wait_step_ms),
                    extra={"rate_limit_key": self.key, "waits": waits},
                )
            self.sleep_fn(sleep_sec)
