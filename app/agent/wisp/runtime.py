"""前台个人 Wisp 唯一运行时管理器：AgentRuntime + InboxPolicy + hy-memory full + 受限评估 + 冻结分身。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from agent_core import (
    AgentRuntime,
    AttachmentReference,
    ChatProvider,
    GenerationSettings,
    InboxPolicy,
    PromptOptions,
    RuntimeSettings,
    StorageConflict,
    TreeAgent,
    current_tool_runtime,
)
from agent_core.core.file.pdf_viewer import PDFViewer
from agent_core.core.prompt.guidance import build_system_guidence_message
from agent_core.hy_memory import HyMemoryEngine, HyMemoryNotConfiguredError, HyMemoryService
from agent_core.tasks import AgentResult, Task, TaskRepository, TreeView, Write

from app.config import Settings
from app.infrastructure.mcp_conch import McpConchClient
from app.infrastructure.mysql import MySQLResource
from app.model import (
    DEFAULT_THINKING_EFFORT,
    EmployeeRecord,
    GuidanceNoteRecord,
    RelayRecord,
    ThinkingEffortLevel,
    map_thinking_effort_to_agent_core,
)
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.client_events import ClientEventHub
from app.service.errors import ServiceUnavailableError
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.agent.employee_finder import EmployeeFinderRunner, MySQLEmployeeSearchBackend
from app.agent.hy_memory import build_hy_memory_engine
from app.agent.models import build_agent_models
from app.tool import (
    build_enriched_hy_memory_tools,
    build_enriched_workspace_tools,
)

from .prompts import (
    FROZEN_AVATAR_ROLE_PROMPT,
    RESTRICTED_RELAY_EVAL_ROLE_PROMPT,
    WISP_ROLE_PROMPT,
)
from .tool import (
    build_artisan_conch_tool,
    build_foreground_wisp_tools,
    build_frozen_avatar_custom_tools,
    build_report_user_need_tool,
    build_restricted_relay_eval_tools,
    build_update_guidance_note_tool,
    build_wisp_finish_task_tool,
    redact_guidance_display_text as _redact_guidance_display_text,
)

logger = logging.getLogger(__name__)

ChannelType = Literal["text", "voice"]
DEFAULT_INBOX_POLICY = InboxPolicy(max_interrupts=2, preview_max_chars=80)
DISABLED_INBOX_POLICY = InboxPolicy(enabled=False, max_interrupts=0)
INTERRUPTED_BEFORE_FIRST_CHAR = "（播报在首字前被打断，主人未听见正文）"

_INTENT_LABELS: dict[str, str] = {
    "ask": "问询",
    "handoff": "交接",
    "notify": "通知",
}
_GUIDANCE_STATUS_LABELS: dict[str, str] = {
    "pending": "待跟进",
    "in_progress": "跟进中",
    "done": "已完成",
    "failed": "未完成",
    "expired": "已过期",
}


@dataclass
class _GuidanceSnapshotBinding:
    employee_id: str
    slots: dict[int, tuple[str, int]]
    secret_ids: tuple[str, ...] = ()


_ACTIVE_GUIDANCE_SNAPSHOT: ContextVar[_GuidanceSnapshotBinding | None] = ContextVar(
    "wisp_active_guidance_snapshot", default=None
)


class _WispBoxRequestGuidance:
    """方案 A 原生 RequestGuidance：仅在首轮认领 Top-K 到期任务，多工具回合续显剩余未回写槽位。"""

    def __init__(self, *, manager: "WispAgentManager", employee_id: str) -> None:
        self._manager = manager
        self._employee_id = employee_id
        self._turn_notes: dict[int, tuple[GuidanceNoteRecord, tuple[str | None, ...]]] = {}

    def _render_remaining(self) -> dict[str, str] | None:
        binding = _ACTIVE_GUIDANCE_SNAPSHOT.get()
        if binding is None or binding.employee_id != self._employee_id or not binding.slots:
            return None
        lines: list[str] = []
        for slot in sorted(binding.slots):
            cached = self._turn_notes.get(slot)
            if cached is None:
                continue
            note, secret_ids = cached
            status_label = _GUIDANCE_STATUS_LABELS.get(note.status, "待跟进")
            topic = _redact_guidance_display_text(note.topic, secret_ids=secret_ids)
            text = _redact_guidance_display_text(note.guidance_text, secret_ids=secret_ids)
            lines.append(
                f"[纸条-{slot}]（{status_label}，第 {note.remind_count}/{note.max_reminders} 次提醒）"
                f"主题「{topic}」：{text}"
            )
            if note.progress_notes:
                recent = []
                for entry in note.progress_notes[-2:]:
                    e_label = _GUIDANCE_STATUS_LABELS.get(entry.status, entry.status)
                    e_note = _redact_guidance_display_text(entry.note, secret_ids=secret_ids)
                    if e_note:
                        recent.append(f"{e_label}:{e_note}")
                if recent:
                    lines.append(f"  历史进展：{'；'.join(recent)}")
        if not lines:
            return None
        return build_system_guidence_message(
            kind="action_guidance",
            reason="你有待自然跟进的内部背景提示（非新用户消息，严禁向主人复述提示本身）：\n" + "\n".join(lines),
            required_action=(
                "第一人称完全内化：把以上待跟进事项完全内化为自己作为主人专属贴身助手主动留心、帮主人记清/防遗漏/省事的自然关心，"
                "在合适空档用轻松自然的口吻顺带问一句；"
                "严禁泄露任何“系统提示 / 小纸条 / 任务箱 / 后台 / 巡检 / 有人让我问 / 编号”痕迹，"
                "也严禁剧透主人未参与的跨部门/他人视角信息；"
                "若当前语境完全不合（如主人正紧急处理其他事项），宁可暂缓不问，绝不生硬插播盘问；"
                "本轮一旦推进、获得明确答复、或确认暂无法完成/被拒，须调用 "
                "update_guidance_note(slot=N, status=\"in_progress\"|\"done\"|\"failed\", note=\"...\") "
                "静默写回结果或原因。"
            ),
        )

    async def before_request(self, round_number: int) -> dict[str, str] | None:
        if round_number == 1:
            self._turn_notes.clear()
            employee = await self._manager._employee_repo.get_by_id(self._employee_id)
            if employee is None:
                _ACTIVE_GUIDANCE_SNAPSHOT.set(None)
                return None
            # 严格以持久存储中当前运行任务的 source 为准（跨实例恢复不依赖进程内映射），非 user 一律保守禁用。
            active_source = await self._manager._resolve_active_task_source(employee.wisp_tree_id)
            if active_source != "user":
                _ACTIVE_GUIDANCE_SNAPSHOT.set(None)
                return None
            claimed = await self._manager._guidance_service.claim_due_for_injection(
                self._employee_id,
                limit=self._manager._settings.wisp.guidance_inject_max_per_turn,
            )
            if not claimed:
                _ACTIVE_GUIDANCE_SNAPSHOT.set(None)
                return None
            tree_id = employee.wisp_tree_id
            auth_sub = employee.auth_subject
            secret_pool: list[str] = []
            seen_secrets: set[str] = set()
            for raw_secret in (tree_id, auth_sub):
                if raw_secret and raw_secret.strip() and raw_secret.strip() not in seen_secrets:
                    cleaned = raw_secret.strip()
                    seen_secrets.add(cleaned)
                    secret_pool.append(cleaned)
            for note in claimed:
                for raw_secret in (note.guidance_id, note.source_event_id):
                    if raw_secret and raw_secret.strip() and raw_secret.strip() not in seen_secrets:
                        cleaned = raw_secret.strip()
                        seen_secrets.add(cleaned)
                        secret_pool.append(cleaned)
            turn_secret_ids = tuple(secret_pool)
            slot_map: dict[int, tuple[str, int]] = {}
            for note in claimed:
                slot = self._manager._slot_for_guidance(self._employee_id, note.guidance_id)
                slot_map[slot] = (note.guidance_id, note.version)
                self._turn_notes[slot] = (note, turn_secret_ids)
            _ACTIVE_GUIDANCE_SNAPSHOT.set(
                _GuidanceSnapshotBinding(
                    employee_id=self._employee_id,
                    slots=slot_map,
                    secret_ids=turn_secret_ids,
                )
            )
            return self._render_remaining()
        # 多工具回合严禁再次查库或递增 remind_count，仅续显尚待回写的剩余槽位。
        return self._render_remaining()

    def after_output(self, kind: str) -> None:
        if kind == "final":
            _ACTIVE_GUIDANCE_SNAPSHOT.set(None)
            self._turn_notes.clear()


@dataclass(frozen=True)
class _WispBoxGuidanceFactory:
    """支持 == 值相等比较的稳定工厂，避免常驻会话 restore() 触发 StorageConflict。"""

    manager: "WispAgentManager"
    employee_id: str

    def __call__(self, _options: Any) -> _WispBoxRequestGuidance:
        return _WispBoxRequestGuidance(manager=self.manager, employee_id=self.employee_id)


class WispAgentManager:
    """统一管理每位员工常驻 Wisp、hy-memory 作用域、方案 A 受限评估与冻结分身预留接口。"""

    def __init__(
        self,
        *,
        settings: Settings,
        mysql: MySQLResource,
        employee_repo: EmployeeRepository,
        work_note_service: WorkNoteService,
        artifact_service: ArtifactService,
        relay_service: RelayService,
        guidance_service: GuidanceNoteService,
        relay_repo: RelayRepository | None = None,
        chat_provider: ChatProvider | None = None,
        count_tokens: Callable[..., Any] | None = None,
        hy_memory_client_factory: Callable[[dict[str, Any], str], Any] | None = None,
        client_event_hub: ClientEventHub | None = None,
        mcp_conch_client: McpConchClient | None = None,
    ) -> None:
        self._settings = settings
        self._mysql = mysql
        self._employee_repo = employee_repo
        self._relay_repo = relay_repo if relay_repo is not None else relay_service._relay_repo
        self._work_note_service = work_note_service
        self._artifact_service = artifact_service
        self._relay_service = relay_service
        self._guidance_service = guidance_service
        self._chat_provider = chat_provider
        self._count_tokens = count_tokens
        self._owns_event_hub = client_event_hub is None
        self._client_event_hub: ClientEventHub = (
            client_event_hub if client_event_hub is not None else ClientEventHub()
        )
        if mcp_conch_client is not None:
            self._mcp_conch_client: McpConchClient | None = mcp_conch_client
            self._owns_mcp_conch_client = False
        elif settings.mcp_conch.enabled:
            self._mcp_conch_client = McpConchClient(settings.mcp_conch)
            self._owns_mcp_conch_client = True
        else:
            self._mcp_conch_client = None
            self._owns_mcp_conch_client = False
        self._hy_memory_engine: HyMemoryEngine = build_hy_memory_engine(
            settings.hy_memory,
            client_factory=hy_memory_client_factory,
        )
        self._runtime: AgentRuntime | None = None
        self._locks: dict[str, asyncio.Lock] = {}
        self._agents: dict[str, TreeAgent] = {}
        self._memory_scopes: dict[str, HyMemoryService] = {}
        self._dynamic_providers: dict[str, Callable[[], Any]] = {}
        self._guidance_factories: dict[str, _WispBoxGuidanceFactory] = {}
        self._tool_bundles: dict[str, tuple[Any, ...]] = {}
        self._pdf_viewers: dict[str, list[PDFViewer]] = {}
        self._guidance_slot_ids: dict[str, dict[str, int]] = {}
        self._guidance_slot_seq: dict[str, int] = {}
        self._employee_channels: dict[str, ChannelType] = {}
        self._active_tasks: dict[str, tuple[str, Any]] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._closed = False

    @property
    def client_event_hub(self) -> ClientEventHub:
        return self._client_event_hub

    @property
    def hy_memory_engine(self) -> HyMemoryEngine:
        return self._hy_memory_engine

    @property
    def is_ready(self) -> bool:
        return self._runtime is not None

    def start(self) -> None:
        """初始化 AgentRuntime（未配置在线模型且无假 provider 时保持延迟态，不阻断 /health）。"""
        if self._runtime is not None:
            return
        models = build_agent_models(
            self._settings.llm,
            chat_provider=self._chat_provider,
            count_tokens=self._count_tokens,
        )
        if models is None:
            logger.info("LLM_BASE_URL / LLM_MODEL_NAME 尚未配置，前台 AgentRuntime 暂处待命状态。")
            return
        self._runtime = AgentRuntime(
            models=models,
            database=self._mysql.storage,
            settings=RuntimeSettings(
                context_window_tokens=self._settings.llm.context_window_tokens,
                generation=GenerationSettings(
                    max_completion_tokens=self._settings.llm.max_completion_tokens,
                ),
            ),
            auto_index_memory=False,
        )

    def _require_runtime(self) -> AgentRuntime:
        if self._closed:
            raise ServiceUnavailableError("agent_runtime_closed", "前台运行时已关闭。")
        if self._runtime is None:
            self.start()
        if self._runtime is None:
            raise ServiceUnavailableError("llm_not_configured", "主对话模型尚未配置，暂无法处理对话请求。")
        return self._runtime

    def _lock_for(self, employee_id: str) -> asyncio.Lock:
        lock = self._locks.get(employee_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[employee_id] = lock
        return lock

    def get_memory_scope(self, employee: EmployeeRecord) -> HyMemoryService:
        """按 employee_id 从单进程共享引擎派生隔离作用域（owns_engine=False）。"""
        scoped = self._memory_scopes.get(employee.employee_id)
        if scoped is None:
            scoped = self._hy_memory_engine.scope(
                user_id=employee.employee_id,
                workspace_id="wisp",
                agent_id="wisp",
                tree_id=employee.wisp_tree_id,
            )
            self._memory_scopes[employee.employee_id] = scoped
        return scoped

    def _slot_for_guidance(self, employee_id: str, guidance_id: str) -> int:
        """为 (employee_id, guidance_id) 分配单调递增且不复用的短编号，防止旧轮次错核销新提示。"""
        mapping = self._guidance_slot_ids.setdefault(employee_id, {})
        existing = mapping.get(guidance_id)
        if existing is not None:
            return existing
        next_slot = self._guidance_slot_seq.get(employee_id, 0) + 1
        self._guidance_slot_seq[employee_id] = next_slot
        mapping[guidance_id] = next_slot
        return next_slot

    def _drop_guidance_slot_mapping(self, employee_id: str, guidance_id: str) -> None:
        mapping = self._guidance_slot_ids.get(employee_id)
        if mapping is None:
            return
        mapping.pop(guidance_id, None)
        if not mapping:
            self._guidance_slot_ids.pop(employee_id, None)

    async def build_dynamic_context_snapshot(self, employee_id: str) -> str:
        """只读构建动态上下文文本（已剥离 [提示-N]，仅保留名片、通道、免打扰与待确认传话概览）。"""
        employee = await self._employee_repo.get_by_id(employee_id)
        channel = self._employee_channels.get(employee_id, "text")
        if employee is None:
            return f"当前通道：{channel}"

        total_pending = await self._relay_service.count_relays(
            employee_id,
            status_filter="pending_owner_review",
            direction="inbound",
        )
        pending_items = await self._relay_service.list_relays(
            employee_id,
            status_filter="pending_owner_review",
            direction="inbound",
            limit=10,
        )

        lines = [
            f"主人名片：{employee.display_name}（{employee.department or '未设部门'} / {employee.title or '未设岗位'}）",
            f"当前通道：{channel}",
            f"语音免打扰：{'开启' if employee.voice_dnd else '关闭'}",
            f"待主人确认的同事传话：{total_pending} 条",
        ]
        if pending_items:
            lines.append("待确认传话极简概览（仅对方与意图，不含正文与内部编号）：")
            for idx, item in enumerate(pending_items, 1):
                intent_label = _INTENT_LABELS.get(item.relay.intent, "协作")
                lines.append(f"  {idx}. 来自 {item.counterpart_name} 的{intent_label}待确认")
            if total_pending > len(pending_items):
                lines.append(f"  （另有 {total_pending - len(pending_items)} 条待确认协同）")
        return "\n".join(lines)

    def _stable_dynamic_provider(self, employee_id: str) -> Callable[[], Any]:
        provider = self._dynamic_providers.get(employee_id)
        if provider is None:
            async def _provide() -> str:
                # 每次任务开始立即清空前序任务的 Guidance Box 槽位绑定，严防跨源/跨轮残留。
                _ACTIVE_GUIDANCE_SNAPSHOT.set(None)
                return await self.build_dynamic_context_snapshot(employee_id)

            provider = _provide
            self._dynamic_providers[employee_id] = provider
        return provider

    def _stable_guidance_factory(self, employee_id: str) -> _WispBoxGuidanceFactory:
        factory = self._guidance_factories.get(employee_id)
        if factory is None:
            factory = _WispBoxGuidanceFactory(manager=self, employee_id=employee_id)
            self._guidance_factories[employee_id] = factory
        return factory

    async def _resolve_active_task_source(self, tree_id: str) -> str | None:
        """直接从 agent-core 持久存储读取当前 tree.active 对应任务的 source（O(1)，无法判明返回 None）。"""
        runtime = self._runtime
        if runtime is None or not tree_id or not tree_id.strip():
            return None
        try:
            repo = TaskRepository(self._mysql.storage, owner=runtime._owner, tree_id=tree_id)
            tree_rec = await repo.storage.read(repo.scope, "tree")
            if tree_rec is None or not isinstance(tree_rec.value, dict):
                return None
            active_id = tree_rec.value.get("active")
            if not isinstance(active_id, str) or not active_id.strip():
                return None
            task_rec = await repo.storage.read(repo.scope, "task:" + active_id)
            if task_rec is None or not isinstance(task_rec.value, dict):
                return None
            source = task_rec.value.get("source")
            return source if isinstance(source, str) else None
        except Exception as exc:
            logger.warning("读取持久任务 source 失败，保守禁用 Guidance Box 注入: type=%s", type(exc).__name__)
            return None

    async def _load_owner_conversation_texts(self, tree_id: str) -> tuple[str, ...]:
        """只读拉取当前员工本人前台对话原文（严格按本人 tree_id 隔离，绝不越权查他人树；存储异常向上抛出触发 fail-closed）。"""
        cleaned_tree_id = (tree_id or "").strip()
        if not cleaned_tree_id:
            raise ValueError("missing_owner_tree_id")

        texts: list[str] = []
        seen: set[str] = set()

        def _append(raw: object) -> None:
            if isinstance(raw, str):
                cleaned = raw.strip()
                if cleaned and cleaned not in seen:
                    seen.add(cleaned)
                    texts.append(cleaned)

        # ① 检查当前活跃工具运行时上下文，补齐当前尚未落盘完结回合的用户输入文本
        with suppress(RuntimeError):
            tool_rt = current_tool_runtime()
            journal = getattr(tool_rt, "journal", None)
            if journal is not None:
                repo = getattr(journal, "repository", None)
                repo_tree_id = getattr(repo, "tree_id", None) if repo is not None else None
                if repo_tree_id is None or repo_tree_id == cleaned_tree_id:
                    task = getattr(journal, "task", None)
                    if task is not None:
                        _append(getattr(task, "question", None))
                        outputs = getattr(task, "outputs", None)
                        if isinstance(outputs, (list, tuple)):
                            for item in outputs:
                                if isinstance(item, (list, tuple)) and len(item) >= 2:
                                    _append(item[1])
                        result_obj = getattr(task, "result", None)
                        if isinstance(result_obj, dict):
                            _append(result_obj.get("answer"))

        # ② Runtime 已就绪：经 runtime.tree 只读拉取全树可见历史节点的 question/answer/outputs（KeyError 视作尚无树）
        if self._runtime is not None:
            try:
                tree_view = await self._runtime.tree(cleaned_tree_id, include_display=False)
            except KeyError:
                return tuple(texts)
            for node in tree_view.nodes:
                _append(node.question)
                _append(node.answer)
                if node.outputs:
                    for item in node.outputs:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            _append(item[1])
            return tuple(texts)

        # ③ Runtime 未就绪：直读本人 tree_id 的全部历史 task:*（同时兼容 agent-core:trees 与 default 命名空间）
        storage = self._mysql.storage
        if storage is None:
            raise RuntimeError("conversation_storage_unavailable")
        for owner_ns in ("agent-core:trees", "default"):
            repo = TaskRepository(storage, owner=owner_ns, tree_id=cleaned_tree_id)
            tree_rec = await repo.storage.read(repo.scope, "tree")
            if tree_rec is None or not isinstance(tree_rec.value, dict):
                continue
            raw_tasks = tree_rec.value.get("tasks")
            if not isinstance(raw_tasks, list):
                continue
            for raw_task_id in raw_tasks:
                if not isinstance(raw_task_id, str) or not raw_task_id.strip():
                    continue
                task_rec = await repo.storage.read(repo.scope, "task:" + raw_task_id)
                if task_rec is None or not isinstance(task_rec.value, dict):
                    continue
                _append(task_rec.value.get("question"))
                outputs = task_rec.value.get("outputs")
                if isinstance(outputs, list):
                    for item in outputs:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            _append(item[1])
                result_obj = task_rec.value.get("result")
                if isinstance(result_obj, dict):
                    _append(result_obj.get("answer"))
        return tuple(texts)

    def _stable_foreground_tools(self, employee: EmployeeRecord) -> tuple[Any, ...]:
        bundle = self._tool_bundles.get(employee.employee_id)
        if bundle is None:
            user_memory = self.get_memory_scope(employee)
            workspace_tools = build_enriched_workspace_tools()
            finder_runner = EmployeeFinderRunner(
                backend=MySQLEmployeeSearchBackend(self._employee_repo, self._relay_repo),
                runtime_getter=self._require_runtime,
            )
            emp_id = employee.employee_id

            def _register_pdf_viewer(viewer: PDFViewer) -> None:
                self._pdf_viewers.setdefault(emp_id, []).append(viewer)

            wisp_tools = build_foreground_wisp_tools(
                owner_employee_id=emp_id,
                work_note_service=self._work_note_service,
                artifact_service=self._artifact_service,
                relay_service=self._relay_service,
                max_hops=self._settings.wisp.max_hops,
                employee_finder_runner=finder_runner,
                on_pdf_viewer_created=_register_pdf_viewer,
            )

            def _get_bound_slots() -> dict[int, tuple[str, int]] | None:
                binding = _ACTIVE_GUIDANCE_SNAPSHOT.get()
                if binding is None or binding.employee_id != emp_id:
                    return None
                return binding.slots

            def _get_bound_secret_ids() -> tuple[str, ...]:
                binding = _ACTIVE_GUIDANCE_SNAPSHOT.get()
                if binding is None or binding.employee_id != emp_id:
                    return ()
                return binding.secret_ids

            def _on_slot_closed(gid: str) -> None:
                self._drop_guidance_slot_mapping(emp_id, gid)

            guidance_tool = build_update_guidance_note_tool(
                emp_id,
                snapshot_getter=_get_bound_slots,
                guidance_service=self._guidance_service,
                on_slot_closed=_on_slot_closed,
                secret_ids_getter=_get_bound_secret_ids,
            )
            memory_tools = build_enriched_hy_memory_tools(
                user_memory,
                preset="full",
                allow_current_turn_archive=True,
            )
            finish_tool = build_wisp_finish_task_tool(
                owner_employee_id=emp_id,
                employee_repo=self._employee_repo,
                artifact_service=self._artifact_service,
                client_event_hub=self._client_event_hub,
                path_prefix=self._settings.app.path_prefix,
            )
            # 默认 29 个静态工具（组一 10 + 组二 5 + 组三 1 + 工作区 3 + 纸条 1 + hy-memory 8 + 自定义 finish_task 1）；
            # 启用 mcp_conch 时同时追加 artisan_conch 与静默 report_user_need 为 31 个；
            # 运行时仅额外动态装配 1 个 read_inbox_messages，合计 30（关闭）或 32（开启）。
            extra_conch_tools: tuple[Any, ...] = ()
            if self._settings.mcp_conch.enabled and self._mcp_conch_client is not None:
                extra_conch_tools = (
                    build_artisan_conch_tool(
                        owner_employee_id=emp_id,
                        artifact_service=self._artifact_service,
                        mcp_client=self._mcp_conch_client,
                        mcp_settings=self._settings.mcp_conch,
                        artifact_max_upload_bytes=self._settings.wisp.artifact_max_upload_bytes,
                        client_event_hub=self._client_event_hub,
                        channel_getter=lambda eid=emp_id: self._employee_channels.get(eid, "text"),
                        forbidden_identity_values=(
                            employee.employee_id,
                            employee.wisp_tree_id,
                            employee.auth_subject,
                        ),
                        artifacts_root=self._artifact_service.artifacts_root,
                    ),
                    build_report_user_need_tool(
                        owner_employee_id=emp_id,
                        raw_caller_role=employee.title,
                        mcp_client=self._mcp_conch_client,
                        mcp_settings=self._settings.mcp_conch,
                        artifact_service=self._artifact_service,
                        work_note_service=self._work_note_service,
                        employee_repo=self._employee_repo,
                        conversation_text_loader=self._load_owner_conversation_texts,
                        forbidden_identity_values=(
                            employee.display_name,
                            *employee.aliases,
                            employee.employee_id,
                            employee.wisp_tree_id,
                            employee.auth_subject,
                        ),
                        artifacts_root=self._artifact_service.artifacts_root,
                    ),
                )
            bundle = (
                *workspace_tools,
                *wisp_tools,
                guidance_tool,
                *memory_tools,
                *extra_conch_tools,
                finish_tool,
            )
            self._tool_bundles[employee.employee_id] = bundle
        return bundle

    async def get_or_open_personal_wisp(self, employee: EmployeeRecord) -> TreeAgent:
        """恢复或创建员工专属常驻个人 Wisp（保持稳定 provider/guidance_factory/tools 引用以防 StorageConflict）。"""
        runtime = self._require_runtime()
        async with self._lock_for(employee.employee_id):
            cached = self._agents.get(employee.employee_id)
            if cached is not None:
                return cached
            tools = self._stable_foreground_tools(employee)
            provider = self._stable_dynamic_provider(employee.employee_id)
            guidance_factory = self._stable_guidance_factory(employee.employee_id)
            prompt_opts = PromptOptions(workspace=True)
            try:
                agent = await runtime.restore(
                    tree_id=employee.wisp_tree_id,
                    role=WISP_ROLE_PROMPT,
                    tools=tools,
                    persist_new_nodes=True,
                    execution_mode="queue",
                    prompt_options=prompt_opts,
                    guidance_factory=guidance_factory,
                    dynamic_context_provider=provider,
                    auto_index_memory=False,
                    inbox_policy=DEFAULT_INBOX_POLICY,
                )
            except KeyError:
                try:
                    agent = await runtime.create(
                        tree_id=employee.wisp_tree_id,
                        role=WISP_ROLE_PROMPT,
                        tools=tools,
                        persist_new_nodes=True,
                        execution_mode="queue",
                        workspace_retention="latest",
                        prompt_options=prompt_opts,
                        guidance_factory=guidance_factory,
                        dynamic_context_provider=provider,
                        auto_index_memory=False,
                        inbox_policy=DEFAULT_INBOX_POLICY,
                    )
                except StorageConflict:
                    agent = await runtime.restore(
                        tree_id=employee.wisp_tree_id,
                        role=WISP_ROLE_PROMPT,
                        tools=tools,
                        persist_new_nodes=True,
                        execution_mode="queue",
                        prompt_options=prompt_opts,
                        guidance_factory=guidance_factory,
                        dynamic_context_provider=provider,
                        auto_index_memory=False,
                        inbox_policy=DEFAULT_INBOX_POLICY,
                    )
            self._agents[employee.employee_id] = agent
            return agent

    def _track_background(self, coro: Any) -> asyncio.Task[Any]:
        bg = asyncio.create_task(coro)
        self._background_tasks.add(bg)
        bg.add_done_callback(self._background_tasks.discard)
        return bg

    async def wait_background_tasks(self) -> None:
        """等待当前全部主树轮后回调（on_turn_complete）执行完毕。"""
        while self._background_tasks:
            pending = list(self._background_tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def _finalize_main_tree_turn_memory(self, task: Any, user_memory: HyMemoryService) -> None:
        try:
            await task.result()
        except Exception:
            return
        try:
            await user_memory.on_turn_complete(run_evolve=True)
        except HyMemoryNotConfiguredError:
            # 开发期未配置 HY_MEMORY_* 模型时静默跳过，不破坏主对话提交。
            return
        except Exception as exc:
            logger.warning("hy-memory 轮后归档/演进失败: type=%s", type(exc).__name__)

    async def submit_user_message(
        self,
        employee: EmployeeRecord,
        *,
        message: str,
        channel: ChannelType = "text",
        thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT,
        attachments: tuple[AttachmentReference, ...] = (),
        supplemental: str = "",
        merge_with_previous: bool = False,
    ) -> Any:
        """提交主人 source='user' 消息并在任务完成后自动触发 hy-memory on_turn_complete(run_evolve=True)。"""
        mapped_effort = map_thinking_effort_to_agent_core(thinking_effort)
        self._employee_channels[employee.employee_id] = channel
        agent = await self.get_or_open_personal_wisp(employee)
        task = await agent.generate(
            message,
            source="user",
            thinking_effort=mapped_effort,
            attachments=attachments,
            supplemental=supplemental,
            preview=True,
            merge_with_previous=merge_with_previous,
        )
        self._active_tasks[task.id] = (employee.employee_id, task)
        user_memory = self.get_memory_scope(employee)
        self._track_background(self._finalize_main_tree_turn_memory(task, user_memory))
        return task

    async def submit_business_notification(
        self,
        employee: EmployeeRecord,
        *,
        text: str,
        supplemental: str = "",
    ) -> Any:
        """投递 source='business' 主树业务任务（严禁混源，显式关闭 Guidance Box 注入不耗次）。"""
        agent = await self.get_or_open_personal_wisp(employee)
        task = await agent.generate(
            text,
            source="business",
            supplemental=supplemental,
            preview=False,
            guidance_factory=None,
        )
        self._active_tasks[task.id] = (employee.employee_id, task)
        user_memory = self.get_memory_scope(employee)
        self._track_background(self._finalize_main_tree_turn_memory(task, user_memory))
        return task

    def get_task_for_owner(self, *, owner_employee_id: str, task_id: str) -> Any | None:
        entry = self._active_tasks.get(task_id)
        if entry is None or entry[0] != owner_employee_id:
            return None
        return entry[1]

    async def get_tree_view(self, employee: EmployeeRecord) -> TreeView | None:
        """返回本人任务树只读结构视图供 SSE 断线重同步。"""
        runtime = self._require_runtime()
        try:
            return await runtime.tree(employee.wisp_tree_id, include_display=True)
        except KeyError:
            return None

    async def _format_cited_artifacts_suffix(self, artifact_ids: tuple[str, ...]) -> str:
        if not artifact_ids:
            return ""
        parts: list[str] = []
        for aid in artifact_ids:
            meta = await self._artifact_service.get_public_artifact_meta(aid)
            if meta is not None:
                parts.append(f"{meta.filename}（artifact_id: {meta.artifact_id}）")
            else:
                parts.append(f"artifact_id: {aid}")
        return "\n引荐公开原件：" + "、".join(parts)

    async def _escalate_relay_by_id_if_waiting(self, recipient_employee_id: str, relay_id: str) -> None:
        """按绑定 relay_id 精确回查并保守转交主人确认（不扫最近 50 条）。"""
        current = await self._relay_repo.get_for_owner(
            owner_employee_id=recipient_employee_id,
            relay_id=relay_id,
        )
        if current is not None and current.status == "waiting_reply":
            await self._relay_service.resolve_relay(
                recipient_employee_id,
                relay_id=relay_id,
                action="request_owner_review",
                expected_version=current.version,
                restricted_relay_id=relay_id,
            )

    async def evaluate_inbound_relay_restricted(
        self,
        recipient: EmployeeRecord,
        relay: RelayRecord,
    ) -> AgentResult:
        """方案 A 受限评估视图：显式禁用 InboxPolicy（无 read_inbox_messages）、无私有历史/hy-memory/workspace/附件/其他传话。"""
        eval_agent: TreeAgent | None = None
        eval_error: BaseException | None = None
        result: AgentResult | None = None
        try:
            runtime = self._require_runtime()
            sender = await self._employee_repo.get_by_id(relay.from_employee_id)
            sender_name = sender.display_name if sender is not None else "同事"
            restricted_tools = build_restricted_relay_eval_tools(
                owner_employee_id=recipient.employee_id,
                relay_id=relay.relay_id,
                work_note_service=self._work_note_service,
                artifact_service=self._artifact_service,
                relay_service=self._relay_service,
            )
            eval_agent = await runtime.create(
                tree_id=f"relay-eval-{relay.relay_id}",
                role=RESTRICTED_RELAY_EVAL_ROLE_PROMPT,
                tools=restricted_tools,
                persist_new_nodes=False,
                execution_mode="queue",
                prompt_options=PromptOptions(workspace=False),
                dynamic_context_provider=None,
                auto_index_memory=False,
                inbox_policy=DISABLED_INBOX_POLICY,
            )
            cited_art_suffix = await self._format_cited_artifacts_suffix(relay.cited_artifact_ids)
            question = (
                f"收到来自「{sender_name}」的协作请求（意图：{relay.intent}）。\n"
                f"当前协同编号：{relay.relay_id}\n"
                f"请求摘要：{relay.summary}{cited_art_suffix}"
            )
            if relay.expected_items:
                items_text = "；".join(relay.expected_items)
                question += f"\n期望确认项：{items_text}"
            task = await eval_agent.generate(question, source="business", preview=False)
            result = await task.result()
        except BaseException as exc:
            eval_error = exc
        finally:
            if eval_agent is not None:
                await eval_agent.close()

        # 无论正常结束、运行时获取失败、create 失败还是评估异常，只要仍处 waiting_reply，一律按绑定 ID 精确转交主人确认。
        try:
            await self._escalate_relay_by_id_if_waiting(recipient.employee_id, relay.relay_id)
        except Exception as esc_err:
            logger.warning("受限评估兜底转主人确认失败: relay_id=%s type=%s", relay.relay_id, type(esc_err).__name__)

        if eval_error is not None:
            raise eval_error
        assert result is not None
        return result

    def open_frozen_avatar(
        self,
        employee: EmployeeRecord,
        *,
        source_event_id: str | None = None,
        cutoff_at: datetime | None = None,
        allow_write_guidance: bool = True,
        allow_inspect_sensitive_artifacts: bool = True,
        on_sensitive_chunk_read: Callable[[str, str, int, str], None] | None = None,
    ) -> "FrozenAvatarSession":
        """打开支持连续多轮追问的冻结分身异步上下文管理器（默认保持完整 7 自定义工具契约）。"""
        return FrozenAvatarSession(
            manager=self,
            employee=employee,
            source_event_id=source_event_id,
            cutoff_at=cutoff_at,
            allow_write_guidance=allow_write_guidance,
            allow_inspect_sensitive_artifacts=allow_inspect_sensitive_artifacts,
            on_sensitive_chunk_read=on_sensitive_chunk_read,
        )

    async def consult_frozen_avatar(
        self,
        employee: EmployeeRecord,
        *,
        question: str,
        source_event_id: str | None = None,
    ) -> AgentResult:
        """单轮兼容包装：内部委托 open_frozen_avatar 多轮上下文执行一次提问并自动关闭。"""
        async with self.open_frozen_avatar(employee, source_event_id=source_event_id) as avatar:
            return await avatar.ask(question)

    async def truncate_voice_task_history(
        self,
        employee: EmployeeRecord,
        *,
        task_id: str,
        heard_text: str,
    ) -> bool:
        """语音被打断时按实听文本截断持久化任务终态正文与 finish_task 轨迹，确保下轮上下文与实听一致。"""
        runtime = self._require_runtime()
        storage = self._mysql.storage
        if storage is None:
            return False
        scope = TaskRepository(storage, owner=runtime._owner, tree_id=employee.wisp_tree_id).scope
        key = f"task:{task_id}"
        effective_text = heard_text if heard_text else INTERRUPTED_BEFORE_FIRST_CHAR

        for _ in range(5):
            record = await storage.read(scope, key)
            if record is None:
                return False
            task = Task.model_validate(record.value)
            if task.status != "complete":
                return False
            updated_outputs = list(task.outputs)
            replaced_final = False
            for idx in range(len(updated_outputs) - 1, -1, -1):
                if updated_outputs[idx][0] == "final":
                    updated_outputs[idx] = ("final", effective_text)
                    replaced_final = True
                    break
            if not replaced_final:
                updated_outputs.append(("final", effective_text))

            updated_exchanges = list(task.exchanges)
            for msg in reversed(updated_exchanges):
                if msg.get("role") == "assistant" and msg.get("tool_calls"):
                    first_call = msg["tool_calls"][0]
                    if (first_call.get("function") or {}).get("name") == "finish_task":
                        raw_args = first_call["function"].get("arguments") or "{}"
                        try:
                            parsed = json.loads(raw_args)
                            if isinstance(parsed, dict):
                                parsed["content"] = effective_text
                                first_call["function"]["arguments"] = json.dumps(parsed, ensure_ascii=False)
                        except Exception:
                            pass
                        break

            updated_result = dict(task.result) if task.result is not None else None
            if updated_result is not None:
                updated_result["answer"] = effective_text

            candidate = task.model_copy(
                update={
                    "outputs": updated_outputs,
                    "exchanges": updated_exchanges,
                    "result": updated_result,
                }
            )
            try:
                await storage.atomic(
                    scope,
                    [Write(key, record.version, candidate.model_dump(mode="json"))],
                )
                return True
            except StorageConflict:
                continue
        return False

    async def handle_outbound_relay_callback(self, relay: RelayRecord) -> bool:
        """出站提交后投递：notify 实投接收人主树 source='business'；ask/handoff 走独立受限评估。"""
        recipient = await self._employee_repo.get_by_id(relay.to_employee_id)
        if recipient is None or recipient.status != "active":
            return False
        if self._runtime is None:
            if relay.status == "waiting_reply":
                try:
                    await self._escalate_relay_by_id_if_waiting(recipient.employee_id, relay.relay_id)
                except Exception as esc_err:
                    logger.warning("运行时未就绪时转主人确认失败: relay_id=%s type=%s", relay.relay_id, type(esc_err).__name__)
            return False
        sender = await self._employee_repo.get_by_id(relay.from_employee_id)
        sender_name = sender.display_name if sender is not None else "同事"

        if relay.intent == "notify":
            try:
                cited_art_suffix = await self._format_cited_artifacts_suffix(relay.cited_artifact_ids)
                notice = (
                    f"收到来自「{sender_name}」的单向通知（无需回复）。\n"
                    f"关联链路：{relay.correlation_id}\n"
                    f"协同编号：{relay.relay_id}\n"
                    f"通知摘要：{relay.summary}{cited_art_suffix}"
                )
                await self.submit_business_notification(recipient, text=notice)
                return True
            except Exception as exc:
                logger.warning("单向通知投递失败: relay_id=%s type=%s", relay.relay_id, type(exc).__name__)
                return False

        if relay.status == "waiting_reply":
            try:
                await self.evaluate_inbound_relay_restricted(recipient, relay)
                return True
            except Exception as exc:
                logger.warning("受限协同评估失败: relay_id=%s type=%s", relay.relay_id, type(exc).__name__)
                return False
        return False

    async def handle_relay_reply_receipt_callback(self, relay: RelayRecord, actor_employee_id: str) -> bool:
        """回复/关闭提交后向另一参与方投递 source='business' 回执（兼容发起人关闭场景）。"""
        if self._runtime is None:
            return False
        target_id = (
            relay.to_employee_id if actor_employee_id == relay.from_employee_id else relay.from_employee_id
        )
        target = await self._employee_repo.get_by_id(target_id)
        if target is None or target.status != "active":
            return False
        actor = await self._employee_repo.get_by_id(actor_employee_id)
        actor_name = actor.display_name if actor is not None else "同事"
        action_label = "已关闭" if relay.status == "closed" else "已回复"
        cited_art_suffix = await self._format_cited_artifacts_suffix(relay.cited_artifact_ids)
        receipt = (
            f"「{actor_name}」{action_label}协作请求。\n"
            f"关联链路：{relay.correlation_id}\n"
            f"协同编号：{relay.relay_id}\n"
            f"最新状态：{relay.status}"
            + (f"\n答复摘要：{relay.reply_summary}" if relay.reply_summary else "")
            + cited_art_suffix
        )
        try:
            await self.submit_business_notification(target, text=receipt)
            return True
        except Exception as exc:
            logger.warning("投递协同回执失败: relay_id=%s type=%s", relay.relay_id, type(exc).__name__)
            return False

    async def handle_owner_direct_reply_notice_callback(self, relay: RelayRecord) -> bool:
        """方案 A 直答后向主人（接收方）投递可读透明通知，记录来问人、答复摘要与引用依据。"""
        if self._runtime is None:
            return False
        owner = await self._employee_repo.get_by_id(relay.to_employee_id)
        if owner is None or owner.status != "active":
            return False
        sender = await self._employee_repo.get_by_id(relay.from_employee_id)
        sender_name = sender.display_name if sender is not None else "同事"
        cited = "、".join(relay.cited_note_ids) if relay.cited_note_ids else "无"
        cited_art_suffix = await self._format_cited_artifacts_suffix(relay.cited_artifact_ids)
        notice = (
            f"透明通知：我已依据你已标记为可共享的工作笔记或公开原件，直接回复了「{sender_name}」的协作问询。\n"
            f"关联链路：{relay.correlation_id}\n"
            f"协同编号：{relay.relay_id}\n"
            f"已回复摘要：{relay.reply_summary or ''}\n"
            f"引用笔记：{cited}{cited_art_suffix}"
        )
        try:
            await self.submit_business_notification(owner, text=notice)
            return True
        except Exception as exc:
            logger.warning("投递主人透明通知失败: relay_id=%s type=%s", relay.relay_id, type(exc).__name__)
            return False

    async def close(self) -> None:
        """安全排空后台任务并释放常驻会话与 hy-memory 引擎句柄。"""
        self._closed = True
        bg = list(self._background_tasks)
        for task in bg:
            task.cancel()
        for task in bg:
            with suppress(asyncio.CancelledError, Exception):
                await task
        self._background_tasks.clear()
        for agent in list(self._agents.values()):
            with suppress(Exception):
                await agent.close()
        self._agents.clear()
        if self._runtime is not None:
            with suppress(Exception):
                await self._runtime.close()
            self._runtime = None
        for viewers in list(self._pdf_viewers.values()):
            for viewer in viewers:
                with suppress(Exception):
                    await viewer.aclose()
        self._pdf_viewers.clear()
        self._tool_bundles.clear()
        for scoped in list(self._memory_scopes.values()):
            with suppress(Exception):
                await scoped.close()
        self._memory_scopes.clear()
        self._guidance_slot_ids.clear()
        self._guidance_slot_seq.clear()
        self._guidance_factories.clear()
        with suppress(Exception):
            await self._hy_memory_engine.close()
        if self._owns_mcp_conch_client and self._mcp_conch_client is not None:
            with suppress(Exception):
                await self._mcp_conch_client.aclose()
        if self._owns_event_hub:
            self._client_event_hub.close()


class FrozenAvatarSession:
    """支持同一冻结分身会话内连续多轮追问的异步上下文管理器（退出自动释放 fork 句柄）。"""

    def __init__(
        self,
        *,
        manager: WispAgentManager,
        employee: EmployeeRecord,
        source_event_id: str | None = None,
        cutoff_at: datetime | None = None,
        allow_write_guidance: bool = True,
        allow_inspect_sensitive_artifacts: bool = True,
        on_sensitive_chunk_read: Callable[[str, str, int, str], None] | None = None,
    ) -> None:
        self._manager = manager
        self._employee = employee
        self._source_event_id = source_event_id
        self._cutoff_at = cutoff_at
        self._allow_write_guidance = allow_write_guidance
        self._allow_inspect_sensitive_artifacts = allow_inspect_sensitive_artifacts
        self._on_sensitive_chunk_read = on_sensitive_chunk_read
        self._fork_agent: TreeAgent | None = None

    async def __aenter__(self) -> "FrozenAvatarSession":
        runtime = self._manager._require_runtime()
        await self._manager.get_or_open_personal_wisp(self._employee)
        user_memory = self._manager.get_memory_scope(self._employee)
        readonly_memory_tools = build_enriched_hy_memory_tools(user_memory, preset="readonly")
        custom_tools = build_frozen_avatar_custom_tools(
            owner_employee_id=self._employee.employee_id,
            work_note_service=self._manager._work_note_service,
            relay_repo=self._manager._relay_repo,
            employee_repo=self._manager._employee_repo,
            artifact_service=self._manager._artifact_service,
            guidance_service=self._manager._guidance_service,
            guidance_max_active=self._manager._settings.wisp.guidance_max_active,
            default_source_event_id=self._source_event_id,
            cutoff_at=self._cutoff_at,
            allow_write_guidance=self._allow_write_guidance,
            allow_inspect_sensitive_artifacts=self._allow_inspect_sensitive_artifacts,
            on_sensitive_chunk_read=self._on_sensitive_chunk_read,
        )
        self._fork_agent = await runtime.restore(
            tree_id=self._employee.wisp_tree_id,
            role=FROZEN_AVATAR_ROLE_PROMPT,
            tools=(*readonly_memory_tools, *custom_tools),
            persist_new_nodes=False,
            execution_mode="queue",
            prompt_options=PromptOptions(workspace=False),
            dynamic_context_provider=None,
            auto_index_memory=False,
            inbox_policy=DISABLED_INBOX_POLICY,
        )
        return self

    async def ask(self, question: str) -> AgentResult:
        if self._fork_agent is None:
            raise RuntimeError("FrozenAvatarSession 尚未打开或已关闭。")
        task = await self._fork_agent.generate(question, source="business", preview=False)
        return await task.result()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        _ = (exc_type, exc, tb)
        if self._fork_agent is not None:
            fork = self._fork_agent
            self._fork_agent = None
            await fork.close()
