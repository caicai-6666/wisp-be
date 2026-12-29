"""T-020 Temporal 接入底座测试：配置加载、禁用态零依赖放行、WorkflowEnvironment 离线回放冒烟。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker


@activity.defn(name="t020_smoke_echo")
async def _smoke_echo(text: str) -> str:
    return f"echo:{text}"


@workflow.defn(name="T020SmokeWorkflow")
class _SmokeWorkflow:
    @workflow.run
    async def run(self, text: str) -> str:
        return await workflow.execute_activity(
            _smoke_echo,
            text,
            start_to_close_timeout=timedelta(seconds=10),
        )


@workflow.defn(name="T020SmokeWorkflow")
class _IncompatibleSmokeWorkflow:
    """与 _SmokeWorkflow 同名但命令序列不兼容，用于确认 Replayer 回放失配时会报错。"""

    @workflow.run
    async def run(self, text: str) -> str:
        await workflow.sleep(timedelta(seconds=1))
        return f"broken:{text}"


def test_temporal_settings_defaults_and_env_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证默认值、.env 文件覆盖、进程环境变量覆盖及非法值校验。"""
    from app.config import TemporalSettings, load_settings, load_temporal_settings

    for key in ("TEMPORAL_ENABLED", "TEMPORAL_ADDRESS", "TEMPORAL_NAMESPACE", "TEMPORAL_TASK_QUEUE"):
        monkeypatch.delenv(key, raising=False)

    empty_env = tmp_path / ".env"
    empty_env.write_text("", encoding="utf-8")
    defaults = load_temporal_settings(empty_env)
    assert defaults.enabled is False
    assert defaults.address == "127.0.0.1:10723"
    assert defaults.namespace == "wisp"
    assert defaults.task_queue == "wisp-relay-miner"

    custom_env = tmp_path / "custom.env"
    custom_env.write_text(
        "\n".join(
            [
                "TEMPORAL_ENABLED=true",
                "TEMPORAL_ADDRESS=temporal.internal:7233",
                "TEMPORAL_NAMESPACE=wisp-stage",
                "TEMPORAL_TASK_QUEUE=wisp-custom-queue",
            ]
        ),
        encoding="utf-8",
    )
    loaded = load_temporal_settings(custom_env)
    assert loaded.enabled is True
    assert loaded.address == "temporal.internal:7233"
    assert loaded.namespace == "wisp-stage"
    assert loaded.task_queue == "wisp-custom-queue"

    monkeypatch.setenv("TEMPORAL_NAMESPACE", "wisp-override")
    full = load_settings(custom_env)
    assert full.temporal.namespace == "wisp-override"
    assert full.temporal.enabled is True

    bad_bool_env = tmp_path / "bad.env"
    bad_bool_env.write_text("TEMPORAL_ENABLED=maybe\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_temporal_settings(bad_bool_env)

    with pytest.raises(ValueError):
        TemporalSettings(address="   ")
    with pytest.raises(ValueError):
        TemporalSettings(namespace="")
    with pytest.raises(ValueError):
        TemporalSettings(task_queue="  ")


@pytest.mark.asyncio
async def test_temporal_disabled_zero_dependency_and_health_nonblocking(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TEMPORAL_ENABLED=false 时零 Client.connect 调用、拒绝主动连接且不阻断 FastAPI /health。"""
    from fastapi.testclient import TestClient
    from temporalio.client import Client

    from app.config import TemporalSettings, load_settings
    from app.infrastructure import TemporalDisabledError, connect_temporal_client, ping_temporal
    from app.main import create_app

    connect_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    async def _forbid_connect(*args: object, **kwargs: object) -> object:
        connect_calls.append((args, kwargs))
        raise AssertionError("Client.connect must not be called when TEMPORAL_ENABLED=false")

    monkeypatch.setattr(Client, "connect", _forbid_connect)

    cfg = TemporalSettings(
        enabled=False,
        address="127.0.0.1:1",
        namespace="wisp",
        task_queue="wisp-relay-miner",
    )
    status = await ping_temporal(cfg)
    assert status.enabled is False
    assert status.ok is True
    assert status.detail == "disabled"
    assert status.address == "127.0.0.1:1"

    with pytest.raises(TemporalDisabledError):
        await connect_temporal_client(cfg)

    env_file = tmp_path / ".env"
    env_file.write_text(
        "TEMPORAL_ENABLED=false\nTEMPORAL_ADDRESS=127.0.0.1:1\n",
        encoding="utf-8",
    )
    app = create_app(settings=load_settings(env_file), manage_db_lifespan=False)
    with TestClient(app) as client:
        root_resp = client.get("/health")
        api_resp = client.get("/artisan-engine/wisp/api/health")
    assert root_resp.status_code == 200
    assert api_resp.status_code == 200
    assert connect_calls == []


@pytest.mark.asyncio
async def test_temporal_ping_enabled_failure_and_timeout_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TEMPORAL_ENABLED=true 时建连失败、健康返回值与超时均按异常类名脱敏收敛。"""
    from temporalio.client import Client

    from app.config import TemporalSettings
    from app.infrastructure import ping_temporal

    cfg = TemporalSettings(
        enabled=True,
        address="127.0.0.1:10723",
        namespace="wisp",
        task_queue="wisp-relay-miner",
    )

    async def _raise_secret(*args: object, **kwargs: object) -> object:
        raise RuntimeError("secret=should-not-leak")

    monkeypatch.setattr(Client, "connect", _raise_secret)
    err_status = await ping_temporal(cfg)
    assert err_status.enabled is True
    assert err_status.ok is False
    assert err_status.detail == "RuntimeError"
    assert "should-not-leak" not in err_status.detail

    async def _hang_connect(*args: object, **kwargs: object) -> object:
        await asyncio.sleep(1.0)
        raise AssertionError("unreachable")

    monkeypatch.setattr(Client, "connect", _hang_connect)
    connect_timeout = await ping_temporal(cfg, timeout_seconds=0.05)
    assert connect_timeout.enabled is True
    assert connect_timeout.ok is False
    assert connect_timeout.detail == "TimeoutError"

    def _make_fake_client(check_health):
        async def _fake_connect(*args: object, **kwargs: object) -> object:
            return SimpleNamespace(service_client=SimpleNamespace(check_health=check_health))

        return _fake_connect

    async def _healthy() -> bool:
        return True

    monkeypatch.setattr(Client, "connect", _make_fake_client(_healthy))
    serving = await ping_temporal(cfg)
    assert serving.enabled is True
    assert serving.ok is True
    assert serving.detail == "serving"

    async def _unhealthy() -> bool:
        return False

    monkeypatch.setattr(Client, "connect", _make_fake_client(_unhealthy))
    not_serving = await ping_temporal(cfg)
    assert not_serving.enabled is True
    assert not_serving.ok is False
    assert not_serving.detail == "not_serving"

    async def _hang_health() -> bool:
        await asyncio.sleep(1.0)
        return True

    monkeypatch.setattr(Client, "connect", _make_fake_client(_hang_health))
    health_timeout = await ping_temporal(cfg, timeout_seconds=0.05)
    assert health_timeout.enabled is True
    assert health_timeout.ok is False
    assert health_timeout.detail == "TimeoutError"


@pytest.mark.asyncio
async def test_temporal_workflow_environment_time_skipping_smoke() -> None:
    """拉取已完成工作流历史后退出测试环境，用 SDK Replayer 做纯离线回放与失配报错校验。

    前提说明：WorkflowEnvironment.start_time_skipping() 首次运行需联网自动下载或预先预置
    Temporal SDK 测试服务器二进制；缓存后可离线复跑，Replayer 阶段始终纯离线执行。
    """
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="wisp-t020-unit-queue",
            workflows=[_SmokeWorkflow],
            activities=[_smoke_echo],
        ):
            handle = await env.client.start_workflow(
                _SmokeWorkflow.run,
                "t020-ok",
                id="wisp-t020-unit-smoke",
                task_queue="wisp-t020-unit-queue",
            )
            result = await handle.result()
            assert result == "echo:t020-ok"
            history = await handle.fetch_history()

    assert history.workflow_id == "wisp-t020-unit-smoke"
    assert len(history.events) > 0

    replayer = Replayer(workflows=[_SmokeWorkflow])
    replay_result = await replayer.replay_workflow(history, raise_on_replay_failure=True)
    assert replay_result.replay_failure is None

    broken_replayer = Replayer(workflows=[_IncompatibleSmokeWorkflow])
    with pytest.raises(workflow.NondeterminismError):
        await broken_replayer.replay_workflow(history, raise_on_replay_failure=True)
