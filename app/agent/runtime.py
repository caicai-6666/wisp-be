"""前台个人 Wisp 唯一运行时管理器：AgentRuntime + InboxPolicy + hy-memory full + 受限评估 + 冻结分身。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from contextlib import suppress
from typing import Any, Literal

from agent_core import (
    AgentRuntime,
    AttachmentReference,
    ChatProvider,
    InboxPolicy,
    PromptOptions,
    StorageConflict,
    TreeAgent,
)
from agent_core.agent import build_builtin_registrations
from agent_core.hy_memory import HyMemoryEngine, HyMemoryNotConfiguredError, HyMemoryService, build_hy_memory_tools
from agent_core.tasks import AgentResult, Task, TaskRepository, TreeView, Write

from app.config import Settings
from app.infrastructure.mysql import MySQLResource
from app.model import EmployeeRecord, RelayRecord
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.errors import ServiceUnavailableError
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.tool import (
    build_foreground_wisp_tools,
    build_leave_guidance_note_tool,
    build_restricted_relay_eval_tools,
    enrich_registered_tool,
)

from .hy_memory import build_hy_memory_engine
from .models import build_agent_models
from .prompts import (
    FROZEN_AVATAR_ROLE_PROMPT,
    RESTRICTED_RELAY_EVAL_ROLE_PROMPT,
    WISP_ROLE_PROMPT,
)

logger = logging.getLogger(__name__)

ChannelType = Literal["text", "voice"]
WORKSPACE_TOOL_NAMES: frozenset[str] = frozenset({"workspace_add", "workspace_replace", "workspace_delete"})
DEFAULT_INBOX_POLICY = InboxPolicy(max_interrupts=2, preview_max_chars=80)
DISABLED_INBOX_POLICY = InboxPolicy(enabled=False, max_interrupts=0)
INTERRUPTED_BEFORE_FIRST_CHAR = "（播报在首字前被打断，主人未听见正文）"

_INTENT_LABELS: dict[str, str] = {
    "ask": "问询",
    "handoff": "交接",
    "notify": "通知",
}

_WORKSPACE_ITEM_DESCRIPTIONS: dict[str, str] = {
    "$defs.ExplorationResult.information_ids": "结论引用的单个已有已知信息 ID。",
    "$defs.WorkspaceExploredDirection.information_ids": "结论引用的单个已有已知信息 ID。",
    "value.anyOf[1]": "替换目标列表时的单个已有已知信息 ID。",
}

_HY_MEMORY_ITEM_DESCRIPTIONS: dict[str, str] = {
    "tags": "单条简短关键词标签文本。",
    "run_ids": "单条已完成工作轮次句柄 run_id。",
}


def _build_enriched_workspace_tools() -> tuple[Any, ...]:
    """以宿主侧公开扩展包装内置 workspace_* 工具，补全数组 items 描述。"""
    return tuple(
        enrich_registered_tool(tool, _WORKSPACE_ITEM_DESCRIPTIONS)
        for tool in build_builtin_registrations()
        if tool.name in WORKSPACE_TOOL_NAMES
    )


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
        self._hy_memory_engine: HyMemoryEngine = build_hy_memory_engine(
            settings.hy_memory,
            client_factory=hy_memory_client_factory,
        )
        self._runtime: AgentRuntime | None = None
        self._locks: dict[str, asyncio.Lock] = {}
        self._agents: dict[str, TreeAgent] = {}
        self._memory_scopes: dict[str, HyMemoryService] = {}
        self._dynamic_providers: dict[str, Callable[[], Any]] = {}
        self._tool_bundles: dict[str, tuple[Any, ...]] = {}
        self._employee_channels: dict[str, ChannelType] = {}
        self._active_tasks: dict[str, tuple[str, Any]] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._closed = False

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

    async def build_dynamic_context_snapshot(self, employee_id: str) -> str:
        """生成每任务一次只读动态快照：精确总数 + 安全极简标题（对方+意图），严禁传话正文或内部 ID。"""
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
        guidance_items = await self._guidance_service.list_active(
            employee_id,
            limit=self._settings.wisp.guidance_max_active,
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
        if guidance_items:
            lines.append("温和跟进小纸条提示（请在合适时机自然带出）：")
            for idx, note in enumerate(guidance_items, 1):
                topic = note.topic.replace("\r", " ").replace("\n", " ").strip()
                text = note.guidance_text.replace("\r", " ").replace("\n", " ").strip()
                lines.append(f"  {idx}. 主题「{topic}」：{text}")
        return "\n".join(lines)

    def _stable_dynamic_provider(self, employee_id: str) -> Callable[[], Any]:
        provider = self._dynamic_providers.get(employee_id)
        if provider is None:
            async def _provide() -> str:
                return await self.build_dynamic_context_snapshot(employee_id)

            provider = _provide
            self._dynamic_providers[employee_id] = provider
        return provider

    def _stable_foreground_tools(self, employee: EmployeeRecord) -> tuple[Any, ...]:
        bundle = self._tool_bundles.get(employee.employee_id)
        if bundle is None:
            user_memory = self.get_memory_scope(employee)
            workspace_tools = _build_enriched_workspace_tools()
            wisp_tools = tuple(
                enrich_registered_tool(t)
                for t in build_foreground_wisp_tools(
                    owner_employee_id=employee.employee_id,
                    work_note_service=self._work_note_service,
                    artifact_service=self._artifact_service,
                    relay_service=self._relay_service,
                    max_hops=self._settings.wisp.max_hops,
                )
            )
            memory_tools = tuple(
                enrich_registered_tool(t, _HY_MEMORY_ITEM_DESCRIPTIONS)
                for t in build_hy_memory_tools(
                    user_memory,
                    preset="full",
                    allow_current_turn_archive=True,
                )
            )
            bundle = (*workspace_tools, *wisp_tools, *memory_tools)
            self._tool_bundles[employee.employee_id] = bundle
        return bundle

    async def get_or_open_personal_wisp(self, employee: EmployeeRecord) -> TreeAgent:
        """恢复或创建员工专属常驻个人 Wisp（保持稳定 provider/tools 引用以防 SessionRuntime 冲突）。"""
        runtime = self._require_runtime()
        async with self._lock_for(employee.employee_id):
            cached = self._agents.get(employee.employee_id)
            if cached is not None:
                return cached
            tools = self._stable_foreground_tools(employee)
            provider = self._stable_dynamic_provider(employee.employee_id)
            prompt_opts = PromptOptions(workspace=True)
            try:
                agent = await runtime.restore(
                    tree_id=employee.wisp_tree_id,
                    role=WISP_ROLE_PROMPT,
                    tools=tools,
                    persist_new_nodes=True,
                    execution_mode="queue",
                    prompt_options=prompt_opts,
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
        attachments: tuple[AttachmentReference, ...] = (),
        supplemental: str = "",
        merge_with_previous: bool = False,
    ) -> Any:
        """提交主人 source='user' 消息并在任务完成后自动触发 hy-memory on_turn_complete(run_evolve=True)。"""
        self._employee_channels[employee.employee_id] = channel
        agent = await self.get_or_open_personal_wisp(employee)
        task = await agent.generate(
            message,
            source="user",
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
        """投递 source='business' 主树业务任务（严禁混源），完成后同样触发 on_turn_complete(run_evolve=True)。"""
        agent = await self.get_or_open_personal_wisp(employee)
        task = await agent.generate(
            text,
            source="business",
            supplemental=supplemental,
            preview=False,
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
            restricted_tools = tuple(
                enrich_registered_tool(t)
                for t in build_restricted_relay_eval_tools(
                    owner_employee_id=recipient.employee_id,
                    relay_id=relay.relay_id,
                    work_note_service=self._work_note_service,
                    artifact_service=self._artifact_service,
                    relay_service=self._relay_service,
                )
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
            question = (
                f"收到来自「{sender_name}」的协作请求（意图：{relay.intent}）。\n"
                f"当前协同编号：{relay.relay_id}\n"
                f"请求摘要：{relay.summary}"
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

    async def consult_frozen_avatar(
        self,
        employee: EmployeeRecord,
        *,
        question: str,
    ) -> AgentResult:
        """预留冻结分身咨询接口：显式禁用 InboxPolicy、persist_new_nodes=False、hy-memory readonly 与 leave_guidance_note。"""
        runtime = self._require_runtime()
        await self.get_or_open_personal_wisp(employee)
        user_memory = self.get_memory_scope(employee)
        readonly_memory_tools = tuple(
            enrich_registered_tool(t, _HY_MEMORY_ITEM_DESCRIPTIONS)
            for t in build_hy_memory_tools(user_memory, preset="readonly")
        )
        guidance_tool = enrich_registered_tool(
            build_leave_guidance_note_tool(
                owner_employee_id=employee.employee_id,
                guidance_service=self._guidance_service,
            )
        )
        fork_agent = await runtime.restore(
            tree_id=employee.wisp_tree_id,
            role=FROZEN_AVATAR_ROLE_PROMPT,
            tools=(*readonly_memory_tools, guidance_tool),
            persist_new_nodes=False,
            execution_mode="queue",
            prompt_options=PromptOptions(workspace=False),
            dynamic_context_provider=None,
            auto_index_memory=False,
            inbox_policy=DISABLED_INBOX_POLICY,
        )
        try:
            task = await fork_agent.generate(question, source="business", preview=False)
            return await task.result()
        finally:
            await fork_agent.close()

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
                notice = (
                    f"收到来自「{sender_name}」的单向通知（无需回复）。\n"
                    f"关联链路：{relay.correlation_id}\n"
                    f"协同编号：{relay.relay_id}\n"
                    f"通知摘要：{relay.summary}"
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
        receipt = (
            f"「{actor_name}」{action_label}协作请求。\n"
            f"关联链路：{relay.correlation_id}\n"
            f"协同编号：{relay.relay_id}\n"
            f"最新状态：{relay.status}"
            + (f"\n答复摘要：{relay.reply_summary}" if relay.reply_summary else "")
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
        notice = (
            f"透明通知：我已依据你已标记为可共享的工作笔记，直接回复了「{sender_name}」的协作问询。\n"
            f"关联链路：{relay.correlation_id}\n"
            f"协同编号：{relay.relay_id}\n"
            f"已回复摘要：{relay.reply_summary or ''}\n"
            f"引用笔记：{cited}"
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
        for scoped in list(self._memory_scopes.values()):
            with suppress(Exception):
                await scoped.close()
        self._memory_scopes.clear()
        with suppress(Exception):
            await self._hy_memory_engine.close()
