"""离线测试专用假模型与假 hy-memory 客户端（严禁访问真实付费模型或语音云）。"""

from __future__ import annotations

import json
import uuid
from collections import deque
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from agent_core.infrastructure.mllm import MLLMCompletion, MLLMToolCall


def make_tool_call_completion(
    tool_name: str,
    arguments: dict[str, Any],
    *,
    call_id: str | None = None,
    content: str | None = None,
) -> MLLMCompletion:
    """构造单次工具调用的 MLLMCompletion。"""
    cid = call_id or f"call_{uuid.uuid4().hex[:12]}"
    raw_args = json.dumps(arguments, ensure_ascii=False)
    tc_dict = {
        "id": cid,
        "type": "function",
        "function": {"name": tool_name, "arguments": raw_args},
    }
    msg: dict[str, Any] = {"role": "assistant", "content": content, "tool_calls": [tc_dict]}
    return MLLMCompletion(
        response_id=f"resp_{uuid.uuid4().hex[:10]}",
        model="fake-wisp-model",
        assistant_message=msg,
        tool_calls=(MLLMToolCall(call_id=cid, name=tool_name, arguments=raw_args),),
        finish_reason="tool_calls",
        usage={"prompt_tokens": 100, "completion_tokens": 30, "total_tokens": 130},
        raw_response={},
    )


def make_finish_completion(answer: str) -> MLLMCompletion:
    """构造 finish_task 收口回复（兼容 agent-core 流式预览与任务树终态）。"""
    return make_tool_call_completion("finish_task", {"content": answer})


ScriptHandler = Callable[[list[dict[str, Any]], list[dict[str, Any]] | None, int], MLLMCompletion]


class FakeChatProvider:
    """记录每次实际发给模型的 messages 与 tools，并按脚本队列返回工具调用或 finish_task。"""

    def __init__(self, script: list[MLLMCompletion | ScriptHandler] | None = None) -> None:
        self._queue: deque[MLLMCompletion | ScriptHandler] = deque(script or [])
        self.calls: list[dict[str, Any]] = []
        self.fallback_answer: str = "好的，我已收到。"

    def enqueue(self, *steps: MLLMCompletion | ScriptHandler) -> None:
        self._queue.extend(steps)

    async def create_chat_completion(
        self,
        *,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        tool_choice: str = "auto",
        generation: Any = None,
        stream: bool = False,
        on_raw_chunk: Any = None,
        json_schema: Any = None,
        on_tool_delta: Any = None,
    ) -> MLLMCompletion:
        _ = (tool_choice, json_schema)
        call_index = len(self.calls)
        self.calls.append(
            {
                "index": call_index,
                "messages": deepcopy(messages),
                "tools": deepcopy(tools) if tools is not None else None,
                "generation": deepcopy(generation),
            }
        )
        if self._queue:
            step = self._queue.popleft()
            completion = step(messages, tools, call_index) if callable(step) else step
        else:
            completion = make_finish_completion(self.fallback_answer)

        if stream and on_tool_delta is not None and completion.tool_calls:
            # 模拟分片流出工具参数以便 SSE / presence 实时收到 message.delta。
            tc = completion.tool_calls[0]
            if tc.name == "finish_task":
                try:
                    parsed = json.loads(tc.arguments)
                    answer = str(parsed.get("content") or "")
                except Exception:
                    answer = ""
                mid = max(1, len(answer) // 2)
                for partial in (answer[:mid], answer):
                    await on_tool_delta(
                        {
                            "content": None,
                            "refusal": None,
                            "tool_calls": [
                                {
                                    "id": tc.call_id,
                                    "type": "function",
                                    "function": {
                                        "name": "finish_task",
                                        "arguments": json.dumps({"content": partial}, ensure_ascii=False),
                                    },
                                }
                            ],
                        }
                    )
        if stream and on_raw_chunk is not None:
            await on_raw_chunk({"choices": [{"index": 0, "delta": {}, "finish_reason": completion.finish_reason}]})
        return completion


class FakeHyMemoryClient:
    """离线内存版 hy-memory 客户端，验证多员工作用域隔离与 on_turn_complete(run_evolve=True)。"""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.evolve_calls: list[dict[str, Any]] = []
        self.working_calls: list[dict[str, Any]] = []
        self.search_calls: list[dict[str, Any]] = []
        self.closed = False

    def add_chat(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        mid = f"mem_{uuid.uuid4().hex[:8]}"
        content = kwargs.get("text") or kwargs.get("content") or (args[0] if args else "")
        user_id = kwargs.get("user_id", "")
        rec = {"id": mid, "memory": str(content), "user_id": user_id, "type": "cognition"}
        self.records[mid] = rec
        return {"id": mid, "status": "ok"}

    def add_working(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.working_calls.append({"args": args, "kwargs": kwargs})
        return {"id": f"wk_{uuid.uuid4().hex[:8]}", "status": "ok"}

    def search(self, query: str = "", **kwargs: Any) -> list[dict[str, Any]]:
        self.search_calls.append({"query": query, "kwargs": kwargs})
        user_id = kwargs.get("user_id")
        return [
            r
            for r in self.records.values()
            if (not user_id or r.get("user_id") == user_id) and (not query or query in r["memory"])
        ]

    def list(self, **kwargs: Any) -> list[dict[str, Any]]:
        user_id = kwargs.get("user_id")
        return [r for r in self.records.values() if not user_id or r.get("user_id") == user_id]

    def get(self, memory_id: str, **kwargs: Any) -> dict[str, Any] | None:
        _ = kwargs
        return self.records.get(memory_id)

    def update(self, memory_id: str, content: str, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        if memory_id in self.records:
            self.records[memory_id]["memory"] = content
        return {"id": memory_id, "status": "updated"}

    def delete(self, memory_id: str, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        self.records.pop(memory_id, None)
        return {"id": memory_id, "status": "deleted"}

    def evolve(self, **kwargs: Any) -> dict[str, Any]:
        self.evolve_calls.append(kwargs)
        return {"status": "ok"}

    def finalize_session(self, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        return {"status": "ok"}

    def get_user_profile(self, **kwargs: Any) -> str:
        _ = kwargs
        return ""

    def memory_stats(self, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        return {"cognition_count": len(self.records), "working_experience_count": len(self.working_calls)}

    def close(self) -> None:
        self.closed = True


def make_fake_hy_memory_factory(client: FakeHyMemoryClient) -> Callable[[dict[str, Any], str], FakeHyMemoryClient]:
    def _factory(_config: dict[str, Any], _storage_dir: str) -> FakeHyMemoryClient:
        return client

    return _factory
