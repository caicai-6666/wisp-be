"""web_pin 认证适配器：严格原始 6 位 ASCII 数字 PIN + 按次预约 ZSET 租约有界 Redis Lua 限流。"""

from __future__ import annotations

import asyncio
import hashlib
import secrets
from typing import Any

from pydantic import SecretStr

from app.infrastructure.redis import RedisResource
from app.repository.employee_pin import EmployeePinRepository, PIN_PATTERN, compute_pin_hash
from app.service.errors import (
    AuthenticationError,
    InvalidInputError,
    RateLimitError,
    ServiceUnavailableError,
)

from .base import AuthLoginResult, AuthProviderPublicInfo

# 原子准入：使用 Redis 服务端 TIME 清理过期预约，检查锁（含亚秒级 PTTL >= 0）与 failed + ZCARD(inflight) < max_att；
# 全部维度通过才将本次唯一 req_token 按 (now_ms + lease_ms) 写入 ZSET，确保迟到/重复结算不会误扣新批次名额。
_ADMIT_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local num_dims = tonumber(ARGV[1])
local req_token = ARGV[2]

for d = 0, num_dims - 1 do
  local base_k = d * 3 + 1
  local base_a = 3 + d * 3
  local fail_k = KEYS[base_k]
  local inflight_k = KEYS[base_k + 1]
  local lock_k = KEYS[base_k + 2]
  local max_att = tonumber(ARGV[base_a])
  local lock_ms = tonumber(ARGV[base_a + 1])

  local lpttl = redis.call('PTTL', lock_k)
  if lpttl == -1 then
    return {0, lock_ms}
  end
  if lpttl >= 0 then
    if lpttl == 0 then
      lpttl = 1000
    end
    return {0, lpttl}
  end

  redis.call('ZREMRANGEBYSCORE', inflight_k, '-inf', now_ms)
  local active = redis.call('ZCARD', inflight_k)
  if active == 0 then
    redis.call('DEL', inflight_k)
  end
  local failed = tonumber(redis.call('GET', fail_k) or '0')
  if (failed + active) >= max_att then
    local fpttl = redis.call('PTTL', fail_k)
    local wait_ms = 1000
    if fpttl > 0 then
      wait_ms = fpttl
    else
      local earliest = redis.call('ZRANGE', inflight_k, 0, 0, 'WITHSCORES')
      if #earliest == 2 then
        local remain = math.ceil(tonumber(earliest[2]) - now_ms)
        if remain > 0 then
          wait_ms = remain
        end
      end
    end
    return {0, wait_ms}
  end
end

for d = 0, num_dims - 1 do
  local base_k = d * 3 + 1
  local base_a = 3 + d * 3
  local inflight_k = KEYS[base_k + 1]
  local lease_ms = tonumber(ARGV[base_a + 2])
  local exp_score = now_ms + lease_ms
  redis.call('ZADD', inflight_k, exp_score, req_token)
  local latest = redis.call('ZRANGE', inflight_k, -1, -1, 'WITHSCORES')
  local ttl_ms = lease_ms + 1000
  if #latest == 2 then
    local span = math.ceil(tonumber(latest[2]) - now_ms) + 1000
    if span > ttl_ms then
      ttl_ms = span
    end
  end
  redis.call('PEXPIRE', inflight_k, ttl_ms)
end
return {1, 0}
"""

# 仅当本次 req_token 仍在有效预约集合中（ZREM == 1）才累计失败次数或置锁；迟到/重复结算零副作用。
_SETTLE_FAILURE_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local num_dims = tonumber(ARGV[1])
local req_token = ARGV[2]
local settled_dims = 0

for d = 0, num_dims - 1 do
  local base_k = d * 3 + 1
  local base_a = 3 + d * 3
  local fail_k = KEYS[base_k]
  local inflight_k = KEYS[base_k + 1]
  local lock_k = KEYS[base_k + 2]
  local max_att = tonumber(ARGV[base_a])
  local lock_ms = tonumber(ARGV[base_a + 1])

  redis.call('ZREMRANGEBYSCORE', inflight_k, '-inf', now_ms)
  local removed = redis.call('ZREM', inflight_k, req_token)
  if redis.call('ZCARD', inflight_k) == 0 then
    redis.call('DEL', inflight_k)
  end
  if removed == 1 then
    settled_dims = settled_dims + 1
    local f = redis.call('INCR', fail_k)
    if f == 1 or redis.call('PTTL', fail_k) < 0 then
      redis.call('PEXPIRE', fail_k, lock_ms)
    end
    if f >= max_att then
      redis.call('SET', lock_k, '1', 'PX', lock_ms)
      redis.call('DEL', fail_k)
    end
  end
end
return settled_dims
"""

# 仅释放本次有效预约，且仅在 IP 维度仍有效且未锁定时清除 IP 失败计数；严禁误清并发新建锁或全局计数。
_SETTLE_SUCCESS_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local num_dims = tonumber(ARGV[1])
local req_token = ARGV[2]
local ip_removed = 0

for d = 0, num_dims - 1 do
  local base_k = d * 3 + 1
  local inflight_k = KEYS[base_k + 1]
  redis.call('ZREMRANGEBYSCORE', inflight_k, '-inf', now_ms)
  local removed = redis.call('ZREM', inflight_k, req_token)
  if redis.call('ZCARD', inflight_k) == 0 then
    redis.call('DEL', inflight_k)
  end
  if d == 0 then
    ip_removed = removed
  end
end
if ip_removed == 1 and redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('DEL', KEYS[1])
end
return ip_removed
"""

_SETTLE_ABORT_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local num_dims = tonumber(ARGV[1])
local req_token = ARGV[2]
local total_removed = 0

for d = 0, num_dims - 1 do
  local base_k = d * 3 + 1
  local inflight_k = KEYS[base_k + 1]
  redis.call('ZREMRANGEBYSCORE', inflight_k, '-inf', now_ms)
  local removed = redis.call('ZREM', inflight_k, req_token)
  if redis.call('ZCARD', inflight_k) == 0 then
    redis.call('DEL', inflight_k)
  end
  total_removed = total_removed + removed
end
return total_removed
"""


class WebPinAuthAdapter:
    """单输入框 6 位纯 ASCII 数字 PIN 码登录适配器。"""

    def __init__(
        self,
        *,
        pin_repo: EmployeePinRepository,
        redis: RedisResource,
        secret_key: SecretStr,
        max_attempts: int = 5,
        lockout_seconds: int = 900,
        global_max_attempts: int = 0,
        verify_timeout_seconds: float = 10.0,
    ) -> None:
        self._pin_repo = pin_repo
        self._redis = redis
        self._secret_key = secret_key
        self._max_attempts = max(1, int(max_attempts))
        self._lockout_seconds = max(1, int(lockout_seconds))
        self._global_max_attempts = max(0, int(global_max_attempts))
        self._verify_timeout_seconds = max(0.05, float(verify_timeout_seconds))

    @property
    def name(self) -> str:
        return "web_pin"

    @property
    def verify_timeout_seconds(self) -> float:
        return self._verify_timeout_seconds

    def is_configured(self) -> bool:
        return bool(self._secret_key.get_secret_value())

    def public_info(self) -> AuthProviderPublicInfo:
        return AuthProviderPublicInfo(
            provider=self.name,
            display_name="PIN 码登录",
            configured=self.is_configured(),
            public_config={"pin_length": 6, "digits_only": True},
        )

    def _build_dims(self, client_ip: str, req_token: str) -> tuple[list[str], list[str]]:
        normalized = (client_ip or "unknown").strip() or "unknown"
        ip_digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
        lock_ms = self._lockout_seconds * 1000
        # 租约时长与数据库核验超时严格一致（最小 1000ms 以避免极端测试值抖动）。
        lease_ms = max(1000, int(self._verify_timeout_seconds * 1000))

        keys = [
            self._redis.key("pin-fail", "ip", ip_digest),
            self._redis.key("pin-inflight", "ip", ip_digest),
            self._redis.key("pin-lock", "ip", ip_digest),
        ]
        dim_args = [str(self._max_attempts), str(lock_ms), str(lease_ms)]
        num_dims = 1
        if self._global_max_attempts > 0:
            keys.extend(
                [
                    self._redis.key("pin-fail", "global"),
                    self._redis.key("pin-inflight", "global"),
                    self._redis.key("pin-lock", "global"),
                ]
            )
            dim_args.extend([str(self._global_max_attempts), str(lock_ms), str(lease_ms)])
            num_dims = 2
        return keys, [str(num_dims), req_token, *dim_args]

    async def _admit(self, client_ip: str) -> tuple[list[str], list[str]]:
        client = self._redis.require_client()
        req_token = secrets.token_hex(16)
        keys, args = self._build_dims(client_ip, req_token)
        res = await client.eval(_ADMIT_LUA, len(keys), *keys, *args)
        allowed = int(res[0])
        if allowed != 1:
            wait_ms = max(1, int(res[1]))
            retry_after = max(1, (wait_ms + 999) // 1000)
            raise RateLimitError(
                "pin_rate_limited",
                "尝试次数过多，请稍后再试。",
                retry_after_seconds=retry_after,
            )
        return keys, args

    async def _settle_failure(self, keys: list[str], args: list[str]) -> int:
        client = self._redis.require_client()
        return int(await client.eval(_SETTLE_FAILURE_LUA, len(keys), *keys, *args))

    async def _settle_success(self, keys: list[str], args: list[str]) -> int:
        client = self._redis.require_client()
        return int(await client.eval(_SETTLE_SUCCESS_LUA, len(keys), *keys, args[0], args[1]))

    async def _settle_abort(self, keys: list[str], args: list[str]) -> int:
        client = self._redis.require_client()
        return int(await client.eval(_SETTLE_ABORT_LUA, len(keys), *keys, args[0], args[1]))

    async def authenticate(
        self,
        payload: dict[str, Any],
        *,
        client_ip: str,
    ) -> AuthLoginResult:
        if not self.is_configured():
            raise ServiceUnavailableError(
                "auth_provider_not_configured",
                "PIN 码认证尚未配置服务端密钥。",
            )

        keys, args = await self._admit(client_ip)
        settled = False
        try:
            raw_pin = payload.get("pin")
            # 严格校验原始字符串，禁止 strip，拒绝空白、换行及非 ASCII 数字，保留前导零。
            if not isinstance(raw_pin, str) or PIN_PATTERN.fullmatch(raw_pin) is None:
                await self._settle_abort(keys, args)
                settled = True
                raise InvalidInputError("invalid_pin_format", "PIN 码必须为 6 位纯数字。")

            pin_hash = compute_pin_hash(
                secret_key=self._secret_key.get_secret_value(),
                pin=raw_pin,
            )
            try:
                matched = await asyncio.wait_for(
                    self._pin_repo.verify_and_consume_pin(pin_hash=pin_hash),
                    timeout=self._verify_timeout_seconds,
                )
            except TimeoutError:
                await self._settle_abort(keys, args)
                settled = True
                raise ServiceUnavailableError(
                    "auth_backend_timeout",
                    "认证核验超时，请稍后重试。",
                ) from None

            if matched is None:
                await self._settle_failure(keys, args)
                settled = True
                # 统一脱敏错误提示，不泄露 PIN 是否存在或员工账号状态。
                raise AuthenticationError("invalid_pin", "PIN 码无效或已失效。")

            _, employee = matched
            await self._settle_success(keys, args)
            settled = True
            return AuthLoginResult(provider=self.name, employee=employee)
        finally:
            if not settled:
                try:
                    await asyncio.shield(asyncio.wait_for(self._settle_abort(keys, args), timeout=2.0))
                except BaseException:
                    pass
