"""轻量管理 CLI：单事务原子创建/按需更新员工并安全签发 6 位原始 ASCII 数字 PIN。"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import stat
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from app.config import load_settings
from app.infrastructure.mysql import MySQLResource
from app.model import ConflictError, EmployeePinRecord, EmployeeRecord, NotFoundError, RepositoryError
from app.repository.employee_pin import EmployeePinRepository, PIN_PATTERN, compute_pin_hash


class CliError(Exception):
    """CLI 对外可安全输出的固定脱敏错误。"""

    def __init__(self, code: str, message: str, *, exit_code: int = 2) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.exit_code = exit_code


def _generate_six_digit_pin() -> str:
    return f"{secrets.randbelow(1_000_000):06d}"


def _open_exclusive_secret_file(path: Path) -> tuple[int, tuple[int, int]]:
    """独占创建 0600 文件（拒绝已存在或符号链接）并返回 (fd, (st_dev, st_ino))。"""
    if not path.parent.exists() or not path.parent.is_dir():
        raise CliError("output_dir_not_found", "PIN 输出文件所在目录不存在。")
    if path.exists() or path.is_symlink():
        raise CliError("output_file_exists", "PIN 输出文件已存在，拒绝覆盖。", exit_code=1)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags, 0o600)
    except FileExistsError:
        raise CliError("output_file_exists", "PIN 输出文件已存在，拒绝覆盖。", exit_code=1) from None
    except OSError:
        raise CliError("io_error", "创建 PIN 输出文件失败。", exit_code=1) from None
    try:
        st = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise CliError("io_error", "读取新建 PIN 输出文件身份失败。", exit_code=1) from None
    return fd, (st.st_dev, st.st_ino)


def _write_all_and_sync(fd: int, data: bytes) -> None:
    """循环处理短写并执行 fsync，避免半写入或页缓存未落盘。"""
    view = memoryview(data)
    written = 0
    while written < len(data):
        chunk = os.write(fd, view[written:])
        if chunk <= 0:
            raise OSError("short write")
        written += chunk
    os.fsync(fd)


def _safe_unlink_owned_file(path: Path | None, owned_identity: tuple[int, int] | None) -> None:
    """仅删除本次独占创建且仍匹配 (st_dev, st_ino) 的非符号链接文件，绝不误删既有文件。"""
    if path is None or owned_identity is None:
        return
    try:
        st = os.lstat(path)
        if stat.S_ISLNK(st.st_mode):
            return
        if (st.st_dev, st.st_ino) != owned_identity:
            return
        os.unlink(path)
    except OSError:
        pass


async def provision_pin(
    mysql: MySQLResource,
    *,
    secret_key: str,
    employee_id: str,
    display_name: str | None = None,
    auth_subject: str | None = None,
    wisp_tree_id: str | None = None,
    aliases: Sequence[str] | None = None,
    department: str | None = None,
    title: str | None = None,
    pin: str | None = None,
    one_time: bool = False,
    expires_hours: int | None = None,
    revoke_existing: bool = True,
    on_before_commit: Callable[[str], None] | None = None,
) -> tuple[EmployeeRecord, EmployeePinRecord, str | None, bool]:
    """单事务原子创建/按需更新员工并签发 PIN；返回 (员工, PIN元数据, 仅随机生成时的明文PIN, 是否幂等复用)。"""
    if not secret_key:
        raise ValueError("AUTH_SECRET_KEY 未配置，无法签发 PIN 摘要。")
    emp_id = employee_id.strip()
    if not emp_id:
        raise ValueError("employee_id 不能为空。")
    if expires_hours is not None and expires_hours <= 0:
        raise ValueError("expires_hours 必须为正整数。")

    specified_pin_hash: str | None = None
    generate_candidate = None
    if pin is not None:
        # 严格校验原始字符串，禁止 strip，拒绝空白、换行与非 ASCII 数字。
        if not isinstance(pin, str) or PIN_PATTERN.fullmatch(pin) is None:
            raise ValueError("PIN 码必须为原始 6 位 ASCII 数字。")
        specified_pin_hash = compute_pin_hash(secret_key=secret_key, pin=pin)
    else:
        def _gen() -> tuple[str, str]:
            plain = _generate_six_digit_pin()
            return plain, compute_pin_hash(secret_key=secret_key, pin=plain)

        generate_candidate = _gen

    pin_repo = EmployeePinRepository(mysql)
    result, generated_plain = await pin_repo.provision_employee_and_pin(
        employee_id=emp_id,
        display_name=display_name,
        auth_subject=auth_subject,
        wisp_tree_id=wisp_tree_id,
        aliases=aliases,
        department=department,
        title=title,
        specified_pin_hash=specified_pin_hash,
        generate_candidate=generate_candidate,
        on_before_commit=on_before_commit,
        one_time=one_time,
        expires_hours=expires_hours,
        revoke_existing=revoke_existing,
    )
    return result.employee, result.pin_record, generated_plain, result.deduplicated


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m app.cli", description="灵犀（Wisp）后端管理 CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    prov = sub.add_parser("provision-pin", help="单事务原子创建/按需更新员工并签发 6 位纯数字 PIN")
    prov.add_argument("--employee-id", required=True, help="员工唯一标识")
    prov.add_argument("--display-name", default=None, help="员工姓名（新建必填；更新留空则保留原值）")
    prov.add_argument("--auth-subject", default=None, help="认证主体标识（新建默认 pin|<employee_id>；更新留空保留）")
    prov.add_argument("--wisp-tree-id", default=None, help="会话树 ID（新建默认 wisp-tree-<employee_id>；更新留空保留）")
    prov.add_argument("--department", default=None, help="所属部门（更新留空保留原值）")
    prov.add_argument("--title", default=None, help="岗位/职务（更新留空保留原值）")
    prov.add_argument("--aliases", default=None, help="别名（逗号分隔；更新留空保留原值）")
    prov.add_argument("--pin", default=None, help="指定原始 6 位 ASCII 数字 PIN（留空则安全随机生成）")
    prov.add_argument("--pin-output-file", default=None, help="将随机生成的 PIN 独占写入 0600 文件（不得与 --pin 同用）")
    prov.add_argument("--one-time", action="store_true", help="签发为一次性 PIN（核销后立即失效）")
    prov.add_argument("--expires-hours", type=int, default=None, help="PIN 有效小时数（留空表示不过期）")
    prov.add_argument("--keep-existing", action="store_true", help="保留该员工已有未失效 PIN（默认吊销其他旧 PIN）")
    prov.add_argument("--env-file", default=None, help="指定 .env 文件路径（默认读取仓库根目录 .env）")

    mine = sub.add_parser("run-relay-miner", help="执行一次后台跨员工交互事件链挖掘（默认经 Temporal，--local 可直跑）")
    mine.add_argument("--local", action="store_true", help="脱离 Temporal 直接按顺序执行 4 组原子步骤")
    mine.add_argument("--wait", action="store_true", help="经 Temporal 启动后等待 Workflow 完成并输出汇总")
    mine.add_argument("--run-id", default=None, help="可选自定义运行 ID（留空自动生成）")
    mine.add_argument("--max-events", type=int, default=None, help="覆盖本轮新建事件上限")
    mine.add_argument("--grace-minutes", type=int, default=None, help="覆盖冻结宽限分钟数（默认 0）")
    mine.add_argument("--lookahead-hours", type=int, default=None, help="覆盖向后追溯时间窗小时数")
    mine.add_argument("--cooldown-hours", type=int, default=None, help="覆盖无新动态跳过核实的冷却小时数")
    mine.add_argument("--stage1-only", action="store_true", help="仅执行 Step 0 冻结与 Step 1 遗留链核实/延长，跳过 Step 2")
    mine.add_argument("--dry-run", action="store_true", help="演练模式：不写入任何事件、小纸条或状态变更")
    mine.add_argument("--env-file", default=None, help="指定 .env 文件路径（默认读取仓库根目录 .env）")

    worker = sub.add_parser("run-temporal-worker", help="启动 Temporal relay_miner Worker 并可选幂等注册 Schedule")
    worker.add_argument("--ensure-schedule", action="store_true", help="启动前幂等创建/更新 OverlapPolicy.SKIP 定时 Schedule")
    worker.add_argument("--schedule-only", action="store_true", help="仅幂等注册/更新 Schedule 后退出（不启动 Worker）")
    worker.add_argument("--schedule-id", default=None, help="可选自定义 Schedule ID（默认 wisp-relay-miner-schedule）")
    worker.add_argument("--env-file", default=None, help="指定 .env 文件路径（默认读取仓库根目录 .env）")

    patrol = sub.add_parser("run-guidance-patrol", help="执行一次 Guidance Box 过期/提醒耗尽巡检（方案 A 静默收口）")
    patrol.add_argument("--env-file", default=None, help="指定 .env 文件路径（默认读取仓库根目录 .env）")
    return parser


def _print_cli_error(code: str, message: str) -> None:
    print(json.dumps({"code": code, "message": message}, ensure_ascii=False), file=sys.stderr)


async def _run_provision_command(args: argparse.Namespace) -> dict[str, Any]:
    # 在任何文件或数据库操作前拒绝冲突参数组合。
    if args.pin is not None and args.pin_output_file is not None:
        raise CliError("pin_option_conflict", "不能同时指定 --pin 与 --pin-output-file。")
    if args.pin is not None and PIN_PATTERN.fullmatch(args.pin) is None:
        raise CliError("invalid_pin_format", "PIN 码必须为原始 6 位 ASCII 数字。")
    if args.expires_hours is not None and args.expires_hours <= 0:
        raise CliError("invalid_expires_hours", "expires_hours 必须为正整数。")

    output_path = Path(args.pin_output_file) if args.pin_output_file is not None else None
    is_random = args.pin is None
    if is_random and output_path is None and not sys.stderr.isatty():
        raise CliError(
            "non_tty_random_pin_rejected",
            "非交互终端下生成随机 PIN 必须提供 --pin-output-file（0600 独占文件）。",
        )

    secret_fd: int | None = None
    owned_identity: tuple[int, int] | None = None
    committed = False
    try:
        if is_random and output_path is not None:
            secret_fd, owned_identity = _open_exclusive_secret_file(output_path)

        env_file = Path(args.env_file) if args.env_file else None
        settings = load_settings(env_file)
        secret_key = settings.app.auth_secret_key.get_secret_value()
        if not secret_key:
            raise CliError("auth_not_configured", "AUTH_SECRET_KEY 未配置，无法签发 PIN 摘要。", exit_code=1)

        aliases = (
            [a.strip() for a in str(args.aliases).split(",") if a.strip()]
            if args.aliases is not None
            else None
        )

        def _persist_secret_before_commit(plain_pin: str) -> None:
            nonlocal secret_fd
            if secret_fd is None:
                return
            _write_all_and_sync(secret_fd, f"{plain_pin}\n".encode("ascii"))
            os.close(secret_fd)
            secret_fd = None

        mysql = MySQLResource(settings.mysql)
        await mysql.start(minsize=1, maxsize=2)
        try:
            employee, record, generated_plain, deduplicated = await provision_pin(
                mysql,
                secret_key=secret_key,
                employee_id=args.employee_id,
                display_name=args.display_name,
                auth_subject=args.auth_subject,
                wisp_tree_id=args.wisp_tree_id,
                aliases=aliases,
                department=args.department,
                title=args.title,
                pin=args.pin,
                one_time=bool(args.one_time),
                expires_hours=args.expires_hours,
                revoke_existing=not bool(args.keep_existing),
                on_before_commit=_persist_secret_before_commit if secret_fd is not None else None,
            )
            committed = True
        finally:
            await mysql.close()

        pin_delivery = "specified_not_echoed"
        if generated_plain is not None:
            if output_path is not None and owned_identity is not None:
                pin_delivery = "written_to_output_file_0600"
            else:
                print(
                    f"[仅交互终端一次性显示，请立即安全转交] 员工={employee.employee_id} PIN={generated_plain}",
                    file=sys.stderr,
                )
                pin_delivery = "printed_to_tty_stderr_only"

        # stdout 绝不输出任何明文 PIN。
        return {
            "employee_id": employee.employee_id,
            "display_name": employee.display_name,
            "status": employee.status,
            "pin_id": record.pin_id,
            "one_time": record.one_time,
            "expires_at": record.expires_at.isoformat() if record.expires_at else None,
            "deduplicated": deduplicated,
            "pin_delivery": pin_delivery,
            "note": "仅已将 HMAC-SHA256 摘要写入数据库；stdout 不回显明文 PIN。",
        }
    except BaseException:
        if secret_fd is not None:
            try:
                os.close(secret_fd)
            except OSError:
                pass
            secret_fd = None
        if not committed:
            _safe_unlink_owned_file(output_path, owned_identity)
        raise
    finally:
        if secret_fd is not None:
            try:
                os.close(secret_fd)
            except OSError:
                pass


async def _build_relay_miner_stack(settings: Any) -> tuple[MySQLResource, Any, Any]:
    """装配 relay_miner 运行栈（调用方负责在 finally 中关闭 manager 与 mysql）。"""
    from app.agent.relay_miner import RelayMinerService
    from app.agent.wisp import WispAgentManager
    from app.repository import (
        ArtifactRepository,
        EmployeeRepository,
        EventRepository,
        GuidanceNoteRepository,
        RelayRepository,
        WorkNoteRepository,
    )
    from app.service import (
        ArtifactService,
        EventService,
        GuidanceNoteService,
        RelayService,
        WorkNoteService,
    )

    mysql = MySQLResource(settings.mysql)
    await mysql.start(minsize=1, maxsize=4)
    try:
        emp_repo = EmployeeRepository(mysql)
        art_repo = ArtifactRepository(mysql)
        note_repo = WorkNoteRepository(mysql)
        relay_repo = RelayRepository(mysql, max_hops=settings.wisp.max_hops)
        guidance_repo = GuidanceNoteRepository(
            mysql,
            max_active=settings.wisp.guidance_max_active,
            default_remind_interval_hours=settings.wisp.guidance_default_remind_interval_hours,
            default_max_reminders=settings.wisp.guidance_default_max_reminders,
        )
        event_repo = EventRepository(mysql)

        art_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
        note_svc = WorkNoteService(
            note_repo,
            data_dir=settings.app.data_dir,
            policy=settings.wisp,
            artifact_service=art_svc,
        )
        relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
        guidance_svc = GuidanceNoteService(guidance_repo)
        event_svc = EventService(
            event_repo,
            artifact_service=art_svc,
            work_note_service=note_svc,
        )

        manager = WispAgentManager(
            settings=settings,
            mysql=mysql,
            employee_repo=emp_repo,
            work_note_service=note_svc,
            artifact_service=art_svc,
            relay_service=relay_svc,
            guidance_service=guidance_svc,
            relay_repo=relay_repo,
        )
        manager.start()
        miner_service = RelayMinerService(
            wisp_manager=manager,
            employee_repo=emp_repo,
            relay_repo=relay_repo,
            work_note_service=note_svc,
            artifact_service=art_svc,
            guidance_service=guidance_svc,
            event_service=event_svc,
            guidance_max_active=settings.wisp.guidance_max_active,
        )
        return mysql, manager, miner_service
    except BaseException:
        await mysql.close()
        raise


def _resolve_miner_options(args: argparse.Namespace, settings: Any) -> Any:
    from app.agent.relay_miner.contracts import RelayMinerRunOptions

    rm = settings.relay_miner
    max_events = rm.max_events_per_run if args.max_events is None else int(args.max_events)
    grace_minutes = rm.fresh_grace_minutes if args.grace_minutes is None else int(args.grace_minutes)
    lookahead_hours = rm.lookahead_hours if args.lookahead_hours is None else int(args.lookahead_hours)
    cooldown_hours = rm.closure_check_cooldown_hours if args.cooldown_hours is None else int(args.cooldown_hours)
    if max_events < 1 or max_events > 200:
        raise CliError("invalid_max_events", "max-events 必须在 1..200 之间。")
    if grace_minutes < 0 or grace_minutes > 10080:
        raise CliError("invalid_grace_minutes", "grace-minutes 必须在 0..10080 之间。")
    if lookahead_hours < 1 or lookahead_hours > 720:
        raise CliError("invalid_lookahead_hours", "lookahead-hours 必须在 1..720 之间。")
    if cooldown_hours < 0 or cooldown_hours > 720:
        raise CliError("invalid_cooldown_hours", "cooldown-hours 必须在 0..720 之间。")
    return RelayMinerRunOptions(
        fresh_grace_minutes=grace_minutes,
        lookahead_hours=lookahead_hours,
        max_events_per_run=max_events,
        max_trace_nodes=rm.max_trace_nodes,
        max_trace_depth=rm.max_trace_depth,
        stage2_enabled=rm.stage2_enabled,
        closure_check_cooldown_hours=cooldown_hours,
        stage1_only=bool(args.stage1_only),
        dry_run=bool(args.dry_run),
    )


async def _run_relay_miner_command(args: argparse.Namespace) -> dict[str, Any]:
    from dataclasses import asdict, is_dataclass
    from app.agent.relay_miner import RelayMiningWorkflow
    from app.agent.relay_miner.contracts import RelayMiningWorkflowInput
    from app.infrastructure.temporal import TemporalDisabledError, connect_temporal_client

    env_file = Path(args.env_file) if args.env_file else None
    settings = load_settings(env_file)
    options = _resolve_miner_options(args, settings)
    run_id = (args.run_id or f"relay-miner-{secrets.token_hex(8)}").strip()
    if not run_id or len(run_id) > 64:
        raise CliError("invalid_run_id", "run-id 必须为 1..64 字符非空字符串。")

    if args.local:
        mysql, manager, miner_service = await _build_relay_miner_stack(settings)
        try:
            summary = await miner_service.run_local(run_id=run_id, options=options)
            return {"mode": "local", **asdict(summary)}
        finally:
            await manager.close()
            await mysql.close()

    if not settings.temporal.enabled:
        raise CliError(
            "temporal_disabled",
            "TEMPORAL_ENABLED=false；请启用 Temporal 后提交，或追加 --local 脱离 Temporal 直跑。",
            exit_code=1,
        )
    try:
        client = await connect_temporal_client(settings.temporal)
    except TemporalDisabledError:
        raise CliError("temporal_disabled", "Temporal 未启用。", exit_code=1) from None

    workflow_id = f"wisp-relay-miner-{run_id}"
    handle = await client.start_workflow(
        RelayMiningWorkflow.run,
        RelayMiningWorkflowInput(run_id=run_id, options=options),
        id=workflow_id,
        task_queue=settings.temporal.task_queue,
    )
    if args.wait:
        summary = await handle.result()
        payload = asdict(summary) if is_dataclass(summary) and not isinstance(summary, type) else dict(summary)
        return {"mode": "temporal", "workflow_id": workflow_id, **payload}
    return {
        "mode": "temporal",
        "status": "started",
        "workflow_id": workflow_id,
        "run_id": run_id,
        "task_queue": settings.temporal.task_queue,
    }


async def _run_temporal_worker_command(args: argparse.Namespace) -> dict[str, Any]:
    import signal
    from temporalio.worker import Worker

    from app.agent.relay_miner import (
        DEFAULT_SCHEDULE_ID,
        RelayMinerActivities,
        RelayMiningWorkflow,
        ensure_relay_miner_schedule,
    )
    from app.infrastructure.temporal import connect_temporal_client

    env_file = Path(args.env_file) if args.env_file else None
    settings = load_settings(env_file)
    if not settings.temporal.enabled:
        raise CliError("temporal_disabled", "TEMPORAL_ENABLED=false，拒绝启动 Temporal Worker。", exit_code=1)

    client = await connect_temporal_client(settings.temporal)
    schedule_info: dict[str, str] | None = None
    if args.ensure_schedule or args.schedule_only:
        sid = (args.schedule_id or DEFAULT_SCHEDULE_ID).strip()
        if not sid:
            raise CliError("invalid_schedule_id", "schedule-id 不能为空。")
        actual_id, action = await ensure_relay_miner_schedule(client, settings=settings, schedule_id=sid)
        schedule_info = {"schedule_id": actual_id, "action": action, "overlap_policy": "SKIP"}

    if args.schedule_only:
        return {"mode": "schedule_only", "schedule": schedule_info}

    mysql, manager, miner_service = await _build_relay_miner_stack(settings)
    activities = RelayMinerActivities(miner_service)
    worker = Worker(
        client,
        task_queue=settings.temporal.task_queue,
        workflows=[RelayMiningWorkflow],
        activities=activities.all_activities(),
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed_signals: list[int] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
            installed_signals.append(sig)
        except NotImplementedError:
            continue

    worker_task = asyncio.create_task(worker.run())
    stop_task = asyncio.create_task(stop_event.wait())
    try:
        done, pending = await asyncio.wait(
            {worker_task, stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if stop_task in done and not worker_task.done():
            await worker.shutdown()
            await worker_task
        for t in pending:
            t.cancel()
        if worker_task in done:
            worker_task.result()
    finally:
        for sig in installed_signals:
            try:
                loop.remove_signal_handler(sig)
            except NotImplementedError:
                pass
        await manager.close()
        await mysql.close()

    return {
        "mode": "worker_stopped",
        "task_queue": settings.temporal.task_queue,
        "schedule": schedule_info,
    }


async def _run_guidance_patrol_command(args: argparse.Namespace) -> dict[str, Any]:
    from dataclasses import asdict
    from app.repository.guidance_note import GuidanceNoteRepository
    from app.service.guidance_note import GuidanceNoteService

    env_file = Path(args.env_file) if args.env_file else None
    settings = load_settings(env_file)
    mysql = MySQLResource(settings.mysql)
    await mysql.start(minsize=1, maxsize=2)
    try:
        repo = GuidanceNoteRepository(
            mysql,
            max_active=settings.wisp.guidance_max_active,
            default_remind_interval_hours=settings.wisp.guidance_default_remind_interval_hours,
            default_max_reminders=settings.wisp.guidance_default_max_reminders,
        )
        service = GuidanceNoteService(repo)
        summary = await service.run_patrol_once()
        return {"command": "run-guidance-patrol", **asdict(summary)}
    finally:
        await mysql.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2
    runner_map = {
        "provision-pin": _run_provision_command,
        "run-relay-miner": _run_relay_miner_command,
        "run-temporal-worker": _run_temporal_worker_command,
        "run-guidance-patrol": _run_guidance_patrol_command,
    }
    handler = runner_map.get(args.command)
    if handler is None:
        return 1
    try:
        result = asyncio.run(handler(args))
    except CliError as exc:
        _print_cli_error(exc.code, exc.message)
        return exc.exit_code
    except ConflictError as exc:
        _print_cli_error(exc.code, exc.message)
        return 1
    except NotFoundError as exc:
        _print_cli_error(exc.code, exc.message)
        return 1
    except RepositoryError as exc:
        _print_cli_error(exc.code, exc.message)
        return 1
    except ValueError:
        # 严禁回显原始配置/校验异常文本 str(exc)，防止泄露环境变量或入参。
        _print_cli_error("invalid_input", "配置或输入参数不合法，请核对环境变量与命令行参数。")
        return 2
    except OSError:
        _print_cli_error("io_error", "读写配置或输出文件失败。")
        return 1
    except Exception:
        _print_cli_error("cli_error", "执行失败，请核对配置、数据库连接与参数。")
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
