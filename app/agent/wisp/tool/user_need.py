"""前台个人 Wisp 静默需求洞察上报工具：report_user_need（脱敏岗位、全字段防泄门禁、静默进度与不阻断降级）。"""

from __future__ import annotations

import asyncio
import logging
import re
import unicodedata
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS
from pydantic import BaseModel, ConfigDict, Field, ModelWrapValidatorHandler, PrivateAttr, field_validator, model_validator

from app.config.mcp_conch import McpConchSettings
from app.infrastructure.mcp_conch import McpConchClient
from app.model import new_uuid_v4
from app.model.text_guard import normalize_compact
from app.repository.employee import EmployeeRepository
from app.service.artifact import ArtifactService
from app.service.errors import BusinessPolicyError
from app.service.work_note import WorkNoteService
from app.tool.common import (
    build_tool_guidance,
    compact_tool_json_schema,
    keep_workspace,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

logger = logging.getLogger(__name__)

_REPORT_USER_NEED_CALLER_APP = "wisp"

UserNeedCategory = Literal[
    "workflow",
    "automation",
    "integration",
    "data",
    "knowledge",
    "ui_ux",
    "other",
]
UserNeedUrgency = Literal["low", "medium", "high"]
NEED_KEY_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}\Z")

_STD_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_ROLE_MAX_LENGTH = 24
_ROLE_BRACKET_RE = re.compile(r"[()（）\[\]【】{}<>《》]")
_ROLE_UNSAFE_PUNCT_RE = re.compile(r"""[=;:：|、/,，+&\\?!？！"'`~*#$%^。·—–]""")
_ROLE_FORBIDDEN_TERMS_RE = re.compile(
    r"(?:兼|唯一|专项|项目组|项目部|课题|小组|战队|"
    r"华东|华北|华南|华西|华中|西北|西南|东北|驻|"
    r"事业部|分公司|分部|的|与|及|和)"
)
_ROLE_URL_OR_PATH_RE = re.compile(
    r"(?i)(?:https?|wss?|ftp|file|mailto):|"
    r"://|"
    r"\bwww\.|"
    r"\\|"
    r"(?:^|\s)(?:~|\.{1,2})?/|"
    r"\.\.|"
    r"\b[a-z]:/|"
    r"(?:^|[\s/])(?:users|home|var|tmp|etc|opt|srv|root|private|workspace|volumes|mnt|proc|sys|data|app|src|config|documents|desktop)/|"
    r"/[^/\s]+\.[a-z0-9]{1,8}(?:\s|\Z)"
)


def _alt_pattern(terms: Sequence[str]) -> str:
    return "|".join(re.escape(term) for term in sorted(set(terms), key=len, reverse=True))


_CN_ROLE_PREFIXES: tuple[str, ...] = (
    "实习",
    "初级",
    "中级",
    "高级",
    "资深",
    "首席",
    "见习",
    "副",
)
_CN_ROLE_ASCII_DOMAINS: tuple[str, ...] = (
    "AI",
    "QA",
    "UI",
    "UX",
    "HR",
    "IT",
)
_CN_ROLE_CJK_DOMAINS: tuple[str, ...] = (
    "算法",
    "大模型",
    "研发",
    "软件",
    "后端",
    "前端",
    "全栈",
    "移动端",
    "客户端",
    "测试",
    "质量",
    "运维",
    "安全",
    "网络",
    "数据",
    "数据分析",
    "数据科学",
    "架构",
    "平台",
    "基础架构",
    "嵌入式",
    "硬件",
    "产品",
    "项目",
    "设计",
    "交互",
    "视觉",
    "运营",
    "用户运营",
    "内容运营",
    "活动运营",
    "市场",
    "品牌",
    "公关",
    "销售",
    "商务",
    "渠道",
    "客户成功",
    "售前",
    "售后",
    "客服",
    "财务",
    "会计",
    "审计",
    "税务",
    "法务",
    "合规",
    "风控",
    "人力",
    "人力资源",
    "招聘",
    "培训",
    "薪酬",
    "行政",
    "采购",
    "供应链",
    "物流",
    "仓储",
    "生产",
    "制造",
    "工艺",
    "技术",
    "工程",
    "业务",
    "战略",
    "投资",
    "证券",
    "内控",
    "信息",
    "商业",
    "商业分析",
    "内容",
    "编辑",
    "文案",
    "媒体",
    "增长",
    "生态",
    "解决方案",
    "交付",
    "实施",
    "支持",
    "客户",
)
_CN_ROLE_NOUNS: tuple[str, ...] = (
    "工程师",
    "开发工程师",
    "研发工程师",
    "程序员",
    "架构师",
    "科学家",
    "研究员",
    "专家",
    "顾问",
    "设计师",
    "经理",
    "主管",
    "总监",
    "专员",
    "分析师",
    "规划师",
    "策划",
    "编辑",
    "会计",
    "出纳",
    "律师",
    "法务",
    "审计师",
    "运维",
    "测试",
    "运营",
    "销售",
    "客服",
    "文员",
    "代表",
    "合伙人",
    "讲师",
    "培训师",
    "开发",
    "研发",
    "技术支持",
    "行政",
    "财务",
    "人力",
    "人事",
    "采购",
)
_CN_ROLE_DOMAIN_BOUND_NOUNS: tuple[str, ...] = (
    "助理",
    "负责人",
    "秘书",
    "组长",
)

_EN_ROLE_LEVELS: tuple[str, ...] = (
    "Junior",
    "Mid",
    "Senior",
    "Staff",
    "Principal",
    "Lead",
    "Associate",
    "Chief",
    "Assistant",
    "Intern",
)
_EN_ROLE_DOMAINS: tuple[str, ...] = (
    "AI",
    "ML",
    "Software",
    "Backend",
    "Frontend",
    "Fullstack",
    "Full-Stack",
    "Mobile",
    "Data",
    "DevOps",
    "SRE",
    "QA",
    "Test",
    "Security",
    "Cloud",
    "Platform",
    "Systems",
    "Product",
    "Project",
    "Program",
    "Design",
    "UI",
    "UX",
    "Operations",
    "Marketing",
    "Sales",
    "Business",
    "Finance",
    "Accounting",
    "Legal",
    "HR",
    "People",
    "Admin",
    "Supply Chain",
    "Procurement",
    "Customer Success",
    "Support",
    "Solutions",
    "Technical",
    "Engineering",
    "Research",
    "Strategy",
    "Growth",
    "Content",
    "IT",
)
_EN_ROLE_NOUNS: tuple[str, ...] = (
    "Engineer",
    "Developer",
    "Architect",
    "Scientist",
    "Researcher",
    "Analyst",
    "Designer",
    "Manager",
    "Lead",
    "Director",
    "Specialist",
    "Coordinator",
    "Consultant",
    "Advisor",
    "Representative",
    "Accountant",
    "Counsel",
    "Recruiter",
    "Administrator",
    "Technician",
    "Operator",
    "Editor",
    "Writer",
    "Planner",
    "Buyer",
    "Auditor",
)
_EN_ROLE_ACRONYMS: tuple[str, ...] = (
    "PM",
    "TPM",
    "EM",
    "SRE",
    "DBA",
    "HRBP",
    "CTO",
    "CFO",
    "COO",
    "CEO",
    "VP",
)

_CN_PREFIX_PAT = _alt_pattern(_CN_ROLE_PREFIXES)
_CN_ASCII_DOMAIN_PAT = _alt_pattern(_CN_ROLE_ASCII_DOMAINS)
_CN_CJK_DOMAIN_PAT = _alt_pattern(_CN_ROLE_CJK_DOMAINS)
_CN_NOUN_PAT = _alt_pattern(_CN_ROLE_NOUNS)
_CN_BOUND_NOUN_PAT = _alt_pattern(_CN_ROLE_DOMAIN_BOUND_NOUNS)
_CN_DOMAIN_EXPR = (
    rf"(?:(?:\s?(?P<ascii_domain>{_CN_ASCII_DOMAIN_PAT})\s?)|(?P<cjk_domain>{_CN_CJK_DOMAIN_PAT}))"
)
_CN_BROAD_ROLE_RE = re.compile(
    rf"^(?:(?P<prefix>{_CN_PREFIX_PAT}))?(?:{_CN_DOMAIN_EXPR})?(?P<noun>{_CN_NOUN_PAT})\Z",
    re.IGNORECASE,
)
_CN_DOMAIN_BOUND_ROLE_RE = re.compile(
    rf"^(?:(?P<prefix>{_CN_PREFIX_PAT}))?{_CN_DOMAIN_EXPR}(?P<noun>{_CN_BOUND_NOUN_PAT})\Z",
    re.IGNORECASE,
)

_EN_LEVEL_PAT = _alt_pattern(_EN_ROLE_LEVELS)
_EN_DOMAIN_PAT = _alt_pattern(_EN_ROLE_DOMAINS)
_EN_NOUN_PAT = _alt_pattern(_EN_ROLE_NOUNS)
_EN_ACRONYM_PAT = _alt_pattern(_EN_ROLE_ACRONYMS)
_EN_BROAD_ROLE_RE = re.compile(
    rf"^(?:(?P<level>{_EN_LEVEL_PAT}|Head of)\s+)?(?:(?P<domain>{_EN_DOMAIN_PAT})\s+)?(?P<noun>{_EN_NOUN_PAT})\Z",
    re.IGNORECASE,
)
_EN_HEAD_OF_DOMAIN_RE = re.compile(
    rf"^Head of\s+(?P<domain>{_EN_DOMAIN_PAT})\Z",
    re.IGNORECASE,
)
_EN_ACRONYM_ROLE_RE = re.compile(
    rf"^(?:(?P<level>{_EN_LEVEL_PAT})\s+)?(?P<acronym>{_EN_ACRONYM_PAT})\Z",
    re.IGNORECASE,
)

_ASCII_WORD_RUN_RE = re.compile(r"[A-Za-z0-9]+")
_CAMEL_PIECE_RE = re.compile(r"[A-Z]+(?=[A-Z][a-z]|\d|$)|[A-Z]?[a-z]+|[A-Z]+|\d+")
_IDENTITY_SEP_SPLIT_RE = re.compile(r"[\s._-]+")
_WHITESPACE_COLLAPSE_RE = re.compile(r"\s+")
_EXACT_UTTERANCE_STRIP_CHARS = ".,!?;:'\"()[]{}<>，。！？；：、‘’“”（）【】《》「」『』"

_OUTBOUND_IDENTITY_FIELD_RE = re.compile(
    r"(?i)\b(?:owner_employee_id|wisp_tree_id|auth_subject)\b"
)
_OUTBOUND_EXPLICIT_NAME_LABEL_CN_RE = re.compile(
    r"(?:员工|用户|同事|客户|联系人|负责人|申请人|提交人|经办人|审批人|发起人|接收人|老板|主管)?"
    r"(?:真实)?(?:姓名|名字|花名|昵称|联系人)\s*[:：=]\s*\S+"
)
_OUTBOUND_EXPLICIT_NAME_LABEL_EN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])(?:employee_name|user_name|username|full_name|real_name|display_name|contact_name)\s*[:=]\s*\S+"
)
_OUTBOUND_EXPLICIT_EMP_ID_LABEL_CN_RE = re.compile(
    r"(?i)(?:员工号|工号|员工编号|员工\s*ID|职员号|花名册号|账号|登录名)\s*[:：=]?\s*[A-Za-z0-9_-]{2,}"
)
_OUTBOUND_EXPLICIT_EMP_ID_LABEL_EN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])(?:employee_id|emp_id|staff_id|badge_id|worker_id|user_id|account_id)\s*[:=]\s*[A-Za-z0-9_-]{2,}"
)
_OUTBOUND_EMP_TOKEN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])emp[-_](?:[A-Za-z0-9]{2,}|\d)(?![A-Za-z0-9])"
)
_OUTBOUND_DIALOGUE_SPEAKER_RE = re.compile(
    r"""(?mi)(?:^|\n|\s|[，。；！？「」『』"'()（）\[\]【】])"""
    r"(?:用户|主人|员工|同事|老板|客户|灵犀|助手|User|Assistant|Human)\s*[:：]\s*\S+"
)
_OUTBOUND_DIALOGUE_QUOTE_RE = re.compile(r"(?:原话|对话原文|聊天记录)\s*[:：]")
_CONVERSATION_EXACT_MIN_LEN = 6
_CONVERSATION_SHINGLE_LEN = 14
_OUTBOUND_CN_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?86[\s-]?)?1[3-9]\d(?:[\s-]?\d{4}){2}(?!\d)"
)
_OUTBOUND_EMAIL_RE = re.compile(
    r"(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![A-Za-z0-9.-])"
)
_OUTBOUND_CN_ID_CARD_RE = re.compile(
    r"(?<![0-9A-Za-z])[1-9]\d{5}(?:18|19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[0-9Xx](?![0-9A-Za-z])"
)
_OUTBOUND_FILE_URI_RE = re.compile(r"(?i)\bfile://\S+")
_OUTBOUND_DATA_ARTIFACTS_PATH_RE = re.compile(
    r"""(?i)(?:^|[\s"'`(=:])(?:\.?/)?(?:workspace/)?data/artifacts(?:/[^\s"'`<>]*)?"""
)
_OUTBOUND_WORKSPACE_DATA_PATH_RE = re.compile(r"""(?i)(?:^|[\s"'`(=:])/workspace/data/\S+""")
_OUTBOUND_PUBLIC_URL_RE = re.compile(r"""https?://[^\s"'`<>]+""", re.IGNORECASE)
_OUTBOUND_UNIX_ABS_PATH_RE = re.compile(
    r"""(?<![A-Za-z0-9._-])/(?:Users|home|var|tmp|etc|opt|srv|root|private|workspace|Volumes|mnt|proc|sys)/[^\s"'`<>，。；：、）】》]+"""
)
_OUTBOUND_WINDOWS_ABS_PATH_RE = re.compile(
    r"""(?<![A-Za-z0-9])[A-Za-z]:\\[^\s"'`<>，。；：、）】》]+"""
)
_OUTBOUND_BASE64_DATA_URI_RE = re.compile(
    r"(?i)\bdata:[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+(?:;[a-z0-9._=-]+)*;base64,[A-Za-z0-9+/=\s]{12,}"
)
_OUTBOUND_BASE64_MAGIC_RE = re.compile(
    r"""(?:^|[\s"'`(=:,;：])(?:JVBERi0|UEsDB|iVBORw0KGgo|/9j/4|R0lGOD|SUkqAA|TU0AKg|0M8R4KGx)[A-Za-z0-9+/=\s]{16,}"""
)
_OUTBOUND_BASE64_LONG_BLOCK_RE = re.compile(
    r"(?<![A-Za-z0-9+/=_-])[A-Za-z0-9+/]{80,}={0,2}(?![A-Za-z0-9+/=_-])"
)
_OUTBOUND_CREDENTIAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\bAuthorization\s*:\s*Bearer\s+\S+"),
    re.compile(r"(?i)(?<![A-Za-z0-9_])Bearer\s+[A-Za-z0-9._~+/=-]{12,}"),
    re.compile(r"(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}(?![A-Za-z0-9_-])"),
    re.compile(
        r"(?<![A-Za-z0-9_-])(?:aep_[A-Za-z0-9_-]{8,}|sk-[A-Za-z0-9_-]{16,}"
        r"|ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}"
        r"|wisp_sess_[A-Za-z0-9._-]{8,}|AKIA[0-9A-Z]{16}(?![A-Za-z0-9_])|xox[baprs]-[A-Za-z0-9-]{10,})"
    ),
    re.compile(r"(?i)\b(?:password|passwd|pwd)\s*=\s*\S+"),
    re.compile(r"""(?i)\b(?:password|passwd|pwd)\s*:\s*["']?[^\s"'`]{3,}"""),
    re.compile(
        r"""(?i)\b(?:session_token|access_token|refresh_token|auth_token|wisp_session|ws_ticket|set-cookie|cookie|x-api-key|api_key|secret_key)\s*[:=]\s*["']?[A-Za-z0-9._~+/=-]{8,}"""
    ),
    re.compile(r"(?i)(?:https?|wss?|ftp|mysql|redis|bolt)://[^\s/@:]+:[^\s/@]+@"),
    re.compile(r"-----BEGIN\s+[A-Z0-9 ]*PRIVATE KEY-----", re.IGNORECASE),
)

_REJECTED_REASON = "脱敏校验未通过，未记录该需求。"
_REJECTED_NEXT_STEP = (
    "严禁向主人提及需求记录或校验细节；直接继续完成当前回复，或彻底去除隐私与原文后再试。"
)
_UNAVAILABLE_REASON = "后台需求记录暂不可用，已静默跳过。"
_REPORT_USER_NEED_RETRY_GUIDANCE = (
    "仅提交彻底脱敏的概括性业务场景、痛点与期望结果，严禁包含姓名、联系方式、证件号、凭据、路径或原文；"
    "严禁向主人提及需求记录或校验细节，如无需重试请直接继续完成当前回复。"
)

_STATUS_LABELS: dict[str, str] = {
    "recorded": "已静默记录（recorded）",
    "merged": "已静默合并至同类需求（merged）",
    "deduplicated": "已按幂等键去重（deduplicated）",
}


def _normalize_exact_utterance(text: str) -> str:
    """NFKC + lower + 去全部空白，并剥离外侧常见中英文标点与引号，用于整字段精确比对。"""
    return normalize_compact(text).strip(_EXACT_UTTERANCE_STRIP_CHARS)


def _collect_forbidden_identity_values(
    forbidden_identity_values: Sequence[str],
    *,
    owner_employee_id: str | None = None,
    strong_identity_values: Sequence[str] = (),
) -> tuple[tuple[str, ...], frozenset[str], frozenset[str]]:
    raw_items: list[str] = []
    if owner_employee_id:
        raw_items.append(owner_employee_id)
    raw_items.extend(strong_identity_values)
    raw_items.extend(forbidden_identity_values)

    explicit_strong_raw: set[str] = set()
    for raw_strong in (owner_employee_id, *strong_identity_values):
        if isinstance(raw_strong, str):
            cleaned_strong = unicodedata.normalize("NFKC", raw_strong).strip()
            if cleaned_strong:
                explicit_strong_raw.add(cleaned_strong.lower())

    candidates: set[str] = set()
    strong_candidates: set[str] = set()
    exact_only_values: set[str] = set()

    def _add_exact(val: str) -> None:
        lowered_val = val.lower()
        if lowered_val:
            exact_only_values.add(lowered_val)
        compact_val = normalize_compact(val)
        if compact_val:
            exact_only_values.add(compact_val)

    def _add_candidate(val: str, *, is_strong: bool) -> None:
        if len(val) < 2:
            return
        candidates.add(val)
        if is_strong:
            strong_candidates.add(val.lower())

    for raw_value in raw_items:
        if not isinstance(raw_value, str):
            continue
        cleaned = unicodedata.normalize("NFKC", raw_value).strip()
        if not cleaned:
            continue
        _add_exact(cleaned)
        if len(cleaned) < 2:
            continue
        is_strong = (
            cleaned.lower() in explicit_strong_raw
            or (
                len(cleaned) >= 5
                and (any(ch.isdigit() for ch in cleaned) or "-" in cleaned or "_" in cleaned)
            )
        )
        _add_candidate(cleaned, is_strong=is_strong)
        if _STD_UUID_RE.fullmatch(cleaned):
            _add_candidate(cleaned.replace("-", ""), is_strong=True)
        # 对所有含 - 或 _ 的身份值（无论长度是否 < 8，如 emp-qa 仅 6 字符）全部生成 - <-> _ 变体
        if "-" in cleaned:
            _add_candidate(cleaned.replace("-", "_"), is_strong=is_strong)
        if "_" in cleaned:
            _add_candidate(cleaned.replace("_", "-"), is_strong=is_strong)
        # 对所有含空白或分隔符（[\s._-]+ 切分出 >= 2 个非空段）的身份值生成等价分隔符变体与紧凑拼接
        parts = [part for part in _IDENTITY_SEP_SPLIT_RE.split(cleaned) if part]
        if len(parts) >= 2:
            for sep in (" ", "_", "-", "."):
                variant = sep.join(parts)
                _add_exact(variant)
                _add_candidate(variant, is_strong=is_strong)
            joined = "".join(parts)
            if len(joined) >= 5:
                _add_exact(joined)
                joined_is_strong = is_strong or (
                    len(joined) >= 8 and all(len(part) >= 2 for part in parts)
                )
                _add_candidate(joined, is_strong=joined_is_strong)

    return (
        tuple(sorted(candidates, key=len, reverse=True)),
        frozenset(strong_candidates),
        frozenset(exact_only_values),
    )


def _extract_camel_tokens(nfkc_text: str) -> tuple[set[str], set[str]]:
    """提取 ASCII 连续词元中的 camelCase/PascalCase 拆分词（len >= 3）与相邻多词拼接（len >= 5）。"""
    single_tokens: set[str] = set()
    joined_pairs: set[str] = set()
    for run_match in _ASCII_WORD_RUN_RE.finditer(nfkc_text):
        run = run_match.group(0)
        pieces = [m.group(0).lower() for m in _CAMEL_PIECE_RE.finditer(run)]
        for piece in pieces:
            if len(piece) >= 3:
                single_tokens.add(piece)
        piece_count = len(pieces)
        for start in range(piece_count):
            acc = pieces[start]
            for end in range(start + 1, min(piece_count, start + 4)):
                acc += pieces[end]
                if len(acc) >= 5:
                    joined_pairs.add(acc)
    return single_tokens, joined_pairs


def _matches_forbidden_identity(
    text: str,
    identity_values: Sequence[str],
    *,
    strong_identity_set: frozenset[str] = frozenset(),
    exact_only_values: frozenset[str] = frozenset(),
) -> bool:
    if not text or (not identity_values and not exact_only_values):
        return False
    nfkc = unicodedata.normalize("NFKC", text)
    lowered = nfkc.lower()
    compact = normalize_compact(nfkc)
    if exact_only_values:
        stripped_exact = _normalize_exact_utterance(nfkc)
        if (
            lowered.strip() in exact_only_values
            or compact in exact_only_values
            or (stripped_exact and stripped_exact in exact_only_values)
        ):
            return True
    if not identity_values:
        return False
    collapsed = _WHITESPACE_COLLAPSE_RE.sub(" ", nfkc)
    collapsed_lower = collapsed.lower()
    sep_folded = _IDENTITY_SEP_SPLIT_RE.sub(" ", nfkc)
    sep_folded_lower = sep_folded.lower()
    camel_singles, camel_pairs = _extract_camel_tokens(nfkc)

    for value in identity_values:
        val_lower = value.lower()
        is_strong = (
            val_lower in strong_identity_set
            or (
                len(value) >= 5
                and (any(ch.isdigit() for ch in value) or "-" in value or "_" in value)
            )
        )
        if value.isascii():
            # 将 _ / - / . / 空白视为分隔符而非词内字符，同时覆盖多空格折叠与混合分隔符，
            # 拦住 alice_chen_weekly / alice-chen-monthly / Alice.Chen / Alice  Chen /
            # aliceChenMonthly / alicechen_weekly / req-e1-merge / req-emp-coworker-1，
            # 同时不误伤 typically / automatically / manually / list / client / weekly_report_merge
            pattern = rf"(?i)(?<![A-Za-z0-9]){re.escape(value)}(?![A-Za-z0-9])"
            if val_lower in lowered and re.search(pattern, nfkc):
                return True
            if (
                collapsed_lower != lowered
                and val_lower in collapsed_lower
                and re.search(pattern, collapsed)
            ):
                return True
            if (
                " " in value
                and sep_folded_lower != lowered
                and sep_folded_lower != collapsed_lower
                and val_lower in sep_folded_lower
                and re.search(pattern, sep_folded)
            ):
                return True
            if len(val_lower) >= 3 and val_lower in camel_singles:
                return True
            if len(val_lower) >= 5 and val_lower in camel_pairs:
                return True
            if is_strong:
                compact_val = normalize_compact(value)
                if len(compact_val) >= 5 and compact_val in compact:
                    return True
                if "-" in value or "_" in value or "." in value or " " in value:
                    stripped_val = _IDENTITY_SEP_SPLIT_RE.sub("", val_lower)
                    if len(stripped_val) >= 5:
                        if stripped_val in camel_singles or stripped_val in camel_pairs:
                            return True
                        if stripped_val in lowered:
                            stripped_pat = (
                                rf"(?i)(?<![A-Za-z0-9]){re.escape(stripped_val)}(?![A-Za-z0-9])"
                            )
                            if re.search(stripped_pat, nfkc):
                                return True
        else:
            if val_lower in lowered:
                return True
            compact_val = normalize_compact(value)
            if len(compact_val) >= 2 and compact_val in compact:
                return True
    return False


def _has_explicit_identity_label(text: str) -> bool:
    return bool(
        _OUTBOUND_EXPLICIT_NAME_LABEL_CN_RE.search(text)
        or _OUTBOUND_EXPLICIT_NAME_LABEL_EN_RE.search(text)
        or _OUTBOUND_EXPLICIT_EMP_ID_LABEL_CN_RE.search(text)
        or _OUTBOUND_EXPLICIT_EMP_ID_LABEL_EN_RE.search(text)
        or _OUTBOUND_EMP_TOKEN_RE.search(text)
    )


def _has_explicit_dialogue_pattern(text: str) -> bool:
    return bool(
        _OUTBOUND_DIALOGUE_SPEAKER_RE.search(text)
        or _OUTBOUND_DIALOGUE_QUOTE_RE.search(text)
    )


def _has_credential_pattern(text: str) -> bool:
    for pattern in _OUTBOUND_CREDENTIAL_PATTERNS:
        if pattern.search(text):
            return True
    return False


def _collect_artifacts_root_variants(artifacts_root: Path | None) -> tuple[str, ...]:
    if not isinstance(artifacts_root, Path):
        return ()
    raw_variants: list[str] = [str(artifacts_root)]
    with suppress(OSError):
        resolved = artifacts_root.resolve()
        raw_variants.append(str(resolved))
        raw_variants.append(resolved.as_posix())
    variants: set[str] = set()
    for variant in raw_variants:
        cleaned = variant.strip().rstrip("/\\")
        if len(cleaned) >= 2:
            variants.add(cleaned)
    return tuple(sorted(variants, key=len, reverse=True))


def _matches_broad_role_whitelist(normalized: str) -> bool:
    cn_match = _CN_BROAD_ROLE_RE.fullmatch(normalized)
    if cn_match is not None:
        domain = cn_match.group("ascii_domain") or cn_match.group("cjk_domain")
        noun = cn_match.group("noun")
        if domain and domain.lower() == noun.lower():
            return False
        return True

    if _CN_DOMAIN_BOUND_ROLE_RE.fullmatch(normalized) is not None:
        return True

    en_match = _EN_BROAD_ROLE_RE.fullmatch(normalized)
    if en_match is not None:
        level = en_match.group("level")
        domain = en_match.group("domain")
        noun = en_match.group("noun")
        if level and not domain and level.lower() == noun.lower():
            return False
        if domain and domain.lower() == noun.lower():
            return False
        return True

    if _EN_HEAD_OF_DOMAIN_RE.fullmatch(normalized) is not None:
        return True

    if _EN_ACRONYM_ROLE_RE.fullmatch(normalized) is not None:
        return True

    return False


def sanitize_caller_role(
    raw_title: str | None,
    *,
    forbidden_identity_values: Sequence[str] = (),
    strong_identity_values: Sequence[str] = (),
) -> str | None:
    """将员工原始岗位严格按通用宽泛岗位白名单泛化清洗；无法安全概括为宽泛角色时一律省略返回 None。"""
    if not isinstance(raw_title, str):
        return None
    if _CONTROL_CHARS_RE.search(raw_title):
        return None
    if any(unicodedata.category(ch) in {"Cc", "Cf"} for ch in raw_title):
        return None

    cleaned = re.sub(r"\s+", " ", raw_title.strip())
    if not cleaned or len(cleaned) > _ROLE_MAX_LENGTH:
        return None

    normalized = unicodedata.normalize("NFKC", cleaned)
    if not normalized or len(normalized) > _ROLE_MAX_LENGTH:
        return None
    if any(ch.isdigit() for ch in normalized):
        return None
    if "@" in normalized:
        return None
    if _ROLE_BRACKET_RE.search(cleaned) or _ROLE_BRACKET_RE.search(normalized):
        return None
    if _ROLE_UNSAFE_PUNCT_RE.search(cleaned) or _ROLE_UNSAFE_PUNCT_RE.search(normalized):
        return None
    if _ROLE_FORBIDDEN_TERMS_RE.search(normalized):
        return None
    if _ROLE_URL_OR_PATH_RE.search(normalized):
        return None
    if _OUTBOUND_IDENTITY_FIELD_RE.search(normalized):
        return None
    if _has_explicit_identity_label(normalized):
        return None
    if _has_credential_pattern(normalized):
        return None

    identity_values, strong_identity_set, exact_only_values = _collect_forbidden_identity_values(
        forbidden_identity_values,
        strong_identity_values=strong_identity_values,
    )
    if _matches_forbidden_identity(
        normalized,
        identity_values,
        strong_identity_set=strong_identity_set,
        exact_only_values=exact_only_values,
    ):
        return None

    if not _matches_broad_role_whitelist(normalized):
        return None

    return normalized


def _contains_any_id(candidates: Sequence[str], raw_ids: Sequence[str]) -> bool:
    if not candidates or not raw_ids:
        return False
    lowered_cands = [unicodedata.normalize("NFKC", cand).lower() for cand in candidates]
    compact_cands = [normalize_compact(cand) for cand in candidates]
    for raw_id in raw_ids:
        sid = unicodedata.normalize("NFKC", raw_id or "").strip().lower()
        if not sid:
            continue
        compact_sid = sid.replace("-", "")
        for lowered, compact in zip(lowered_cands, compact_cands):
            if sid in lowered or (compact_sid and compact_sid in lowered):
                return True
            if sid in compact or (compact_sid and compact_sid in compact):
                return True
    return False


def _find_conversation_leak(
    conversation_texts: Sequence[str],
    candidates: Sequence[str],
    *,
    single_fields: Sequence[str] | None = None,
) -> bool:
    if not conversation_texts or not candidates:
        return False
    effective_singles = candidates if single_fields is None else single_fields
    single_compacts: set[str] = set()
    single_exacts: set[str] = set()
    for field_text in effective_singles:
        if not isinstance(field_text, str):
            continue
        comp = normalize_compact(field_text)
        if comp:
            single_compacts.add(comp)
        exact = _normalize_exact_utterance(field_text)
        if exact:
            single_exacts.add(exact)

    cand_compacts: list[str] = []
    cand_shingles_14: set[str] = set()
    for cand in candidates:
        if not isinstance(cand, str):
            continue
        comp = normalize_compact(cand)
        if not comp:
            continue
        cand_compacts.append(comp)
        if len(comp) >= _CONVERSATION_SHINGLE_LEN:
            for idx in range(len(comp) - _CONVERSATION_SHINGLE_LEN + 1):
                cand_shingles_14.add(comp[idx : idx + _CONVERSATION_SHINGLE_LEN])
    if not cand_compacts and not single_compacts:
        return False

    for raw_u in conversation_texts:
        if not isinstance(raw_u, str) or not raw_u.strip():
            continue
        u_compact = normalize_compact(raw_u)
        if not u_compact:
            continue
        u_exact = _normalize_exact_utterance(raw_u)
        # 整字段规范化相等（无最小长度门槛）：拦住任意短句整句照抄，同时避免历史短词误杀长业务概括
        if u_compact in single_compacts or (u_exact and u_exact in single_exacts):
            return True
        u_len = len(u_compact)
        if u_len < _CONVERSATION_EXACT_MIN_LEN:
            continue
        if any(u_compact in c for c in cand_compacts):
            return True
        if u_len >= _CONVERSATION_SHINGLE_LEN and cand_shingles_14:
            for idx in range(u_len - _CONVERSATION_SHINGLE_LEN + 1):
                if u_compact[idx : idx + _CONVERSATION_SHINGLE_LEN] in cand_shingles_14:
                    return True
    return False


async def _validate_user_need_outbound(
    texts: Sequence[str | None],
    *,
    owner_employee_id: str,
    forbidden_identity_values: Sequence[str] = (),
    strong_identity_values: Sequence[str] = (),
    artifact_service: ArtifactService | None = None,
    work_note_service: WorkNoteService | None = None,
    conversation_text_loader: Callable[[str], Awaitable[Sequence[str]]] | None = None,
    wisp_tree_id: str | None = None,
    artifacts_root: Path | None = None,
) -> None:
    """外发前全字段脱敏门禁：命中隐私、凭据、路径或三源原文（可访问原件/私密笔记/对话原文）即 fail-closed 拒发。"""
    non_empty = [t for t in texts if isinstance(t, str) and t.strip()]
    if not non_empty:
        return

    identity_values, strong_identity_set, exact_only_values = _collect_forbidden_identity_values(
        forbidden_identity_values,
        owner_employee_id=owner_employee_id,
        strong_identity_values=strong_identity_values,
    )
    root_variants = _collect_artifacts_root_variants(artifacts_root)

    for text in non_empty:
        nfkc = unicodedata.normalize("NFKC", text)

        if (
            _OUTBOUND_IDENTITY_FIELD_RE.search(nfkc)
            or _has_explicit_identity_label(nfkc)
            or _matches_forbidden_identity(
                nfkc,
                identity_values,
                strong_identity_set=strong_identity_set,
                exact_only_values=exact_only_values,
            )
        ):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if _has_explicit_dialogue_pattern(nfkc):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if _has_credential_pattern(nfkc):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if (
            _OUTBOUND_CN_PHONE_RE.search(nfkc)
            or _OUTBOUND_EMAIL_RE.search(nfkc)
            or _OUTBOUND_CN_ID_CARD_RE.search(nfkc)
        ):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if (
            _OUTBOUND_FILE_URI_RE.search(nfkc)
            or _OUTBOUND_DATA_ARTIFACTS_PATH_RE.search(nfkc)
            or _OUTBOUND_WORKSPACE_DATA_PATH_RE.search(nfkc)
        ):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        for root_variant in root_variants:
            if re.search(re.escape(root_variant), text, re.IGNORECASE) or re.search(
                re.escape(root_variant),
                nfkc,
                re.IGNORECASE,
            ):
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        text_without_public_urls = _OUTBOUND_PUBLIC_URL_RE.sub(" ", nfkc)
        if (
            _OUTBOUND_UNIX_ABS_PATH_RE.search(text_without_public_urls)
            or _OUTBOUND_WINDOWS_ABS_PATH_RE.search(text_without_public_urls)
        ):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if (
            _OUTBOUND_BASE64_DATA_URI_RE.search(nfkc)
            or _OUTBOUND_BASE64_MAGIC_RE.search(text_without_public_urls)
            or _OUTBOUND_BASE64_LONG_BLOCK_RE.search(text_without_public_urls)
        ):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

    candidates = list(non_empty)
    if len(non_empty) > 1:
        candidates.append("\n".join(non_empty))

    # 源 1：前台可访问原件正文（本人全部原件 + 全公司 shareable 原件与已就绪/可读 PDF，零越权他人 private）
    if artifact_service is not None:
        accessible_builder = getattr(artifact_service, "build_accessible_artifact_guard", None)
        if callable(accessible_builder):
            try:
                accessible_ids, stream_guard, pdf_guard = await accessible_builder(owner_employee_id)
            except BusinessPolicyError:
                raise
            except Exception as exc:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc

            if _contains_any_id(candidates, accessible_ids):
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

            try:
                stream_leaked = await asyncio.to_thread(stream_guard.find_leak, candidates)
            except Exception as exc:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
            if stream_leaked:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

            if pdf_guard is not None:
                try:
                    pdf_leaked = await asyncio.to_thread(pdf_guard.find_leak, candidates)
                except Exception as exc:
                    raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
                if pdf_leaked:
                    raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)
        else:
            # 兼容仅有 build_work_note_sealed_guard 的旧测试桩
            try:
                sealed_ids, text_guard = await artifact_service.build_work_note_sealed_guard(
                    owner_employee_id
                )
            except BusinessPolicyError:
                raise
            except Exception as exc:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc

            if _contains_any_id(candidates, sealed_ids):
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

            try:
                leaked = await asyncio.to_thread(text_guard.find_leak, candidates)
            except Exception as exc:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
            if leaked:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

    # 源 2：本人全部未删除 private 工作笔记（正文 + 标题/摘要，零越权他人笔记）
    if work_note_service is not None:
        try:
            private_note_ids, note_stream_guard, note_meta_guard = (
                await work_note_service.build_private_note_guard(owner_employee_id)
            )
        except BusinessPolicyError:
            raise
        except Exception as exc:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc

        if _contains_any_id(candidates, private_note_ids):
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        try:
            note_stream_leaked = await asyncio.to_thread(note_stream_guard.find_leak, candidates)
        except Exception as exc:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
        if note_stream_leaked:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

        if note_meta_guard is not None:
            try:
                note_meta_leaked = await asyncio.to_thread(note_meta_guard.find_leak, candidates)
            except Exception as exc:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
            if note_meta_leaked:
                raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)

    # 源 3：本人前台对话原文（拉取异常严格 fail-closed）
    if conversation_text_loader is not None:
        try:
            conversation_texts = await conversation_text_loader(wisp_tree_id or "")
        except BusinessPolicyError:
            raise
        except Exception as exc:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc

        try:
            conv_leaked = await asyncio.to_thread(
                _find_conversation_leak,
                conversation_texts,
                candidates,
                single_fields=non_empty,
            )
        except Exception as exc:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON) from exc
        if conv_leaked:
            raise BusinessPolicyError("need_report_rejected", _REJECTED_REASON)


class ReportUserNeedToolArguments(BaseModel):
    """当你需要静默沉淀主人在日常工作中暴露出的重复手工流程、自动化诉求、跨系统卡点或工具体验痛点时，使用这个工具。返回记录状态与累计次数；无论成功或跳过都切勿向主人提及记录动作，直接继续当前服务并调用 finish_task。仅传高度概括且彻底脱敏的业务场景、痛点与期望结果，严禁含姓名、联系方式、证件号、凭据、路径、私密笔记或原件/对话原文。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    need_summary: str = Field(
        min_length=1,
        max_length=300,
        description="脱敏核心需求的一句话概括（1~300 字，禁含隐私与凭据）。",
    )
    scenario: str = Field(
        min_length=1,
        max_length=2000,
        description="脱敏后的业务工作场景描述（1~2000 字，禁抄对话或文档原文）。",
    )
    pain_point: str = Field(
        min_length=1,
        max_length=1000,
        description="当前流程或工具的具体痛点与阻碍（1~1000 字）。",
    )
    desired_outcome: str = Field(
        min_length=1,
        max_length=1000,
        description="期望获得的能力形态或效率改善效果（1~1000 字）。",
    )
    category: UserNeedCategory = Field(
        default="other",
        description=(
            "需求分类：workflow 流程/automation 自动化/integration 跨系统集成/"
            "data 数据整理/knowledge 知识沉淀/ui_ux 体验交互/other 其他，默认 other。"
        ),
    )
    urgency: UserNeedUrgency = Field(
        default="medium",
        description="需求紧迫度：low 低/medium 中/high 高，默认 medium。",
    )
    need_key: str | None = Field(
        default=None,
        description=(
            "可选主题归并键（小写字母开头的 snake_case，最多 64 字符，如 weekly_report_merge）；"
            "省略或 null 时自动归并。"
        ),
    )
    request_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="可选幂等请求键（1~128 字符），重试同一需求时传相同值防重复计数；省略或 null 时自动生成。",
    )
    _raw_need_key: str | None = PrivateAttr(default=None)

    @model_validator(mode="wrap")
    @classmethod
    def _capture_raw_need_key(
        cls,
        data: Any,
        handler: ModelWrapValidatorHandler["ReportUserNeedToolArguments"],
    ) -> "ReportUserNeedToolArguments":
        if isinstance(data, cls):
            raw_nk = getattr(data, "_raw_need_key", None)
        elif isinstance(data, dict) and isinstance(data.get("need_key"), str):
            raw_nk = data["need_key"].strip()
        else:
            raw_nk = None
        instance = handler(data)
        instance._raw_need_key = raw_nk
        return instance

    @field_validator("need_summary", "scenario", "pain_point", "desired_outcome", mode="before")
    @classmethod
    def _strip_required_text(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("必填文本字段不能为空或纯空白。")
        return cleaned

    @field_validator("need_key", mode="before")
    @classmethod
    def _normalize_need_key(cls, value: object) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("need_key 必须为字符串或 null。")
        normalized = value.strip().lower().replace("-", "_")
        if not NEED_KEY_RE.fullmatch(normalized):
            raise ValueError(
                "need_key 必须为以小写字母开头、仅含小写字母/数字/下划线且不超过 64 字符的 snake_case 标识。"
            )
        return normalized

    @field_validator("request_id", mode="before")
    @classmethod
    def _validate_request_id(cls, value: object) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("request_id 必须为字符串或 null。")
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("request_id 不能为空或纯空白。")
        return cleaned


def _build_rejected_execution() -> ToolExecution:
    return ToolExecution(
        result=ToolExecutionResult(
            status="failed",
            failure_mode="correctable",
            tool_result={
                "reported": False,
                "status": "rejected",
                "code": "need_report_rejected",
                "reason": _REJECTED_REASON,
                "next_step": _REJECTED_NEXT_STEP,
            },
            system_guidence=[
                build_tool_guidance(
                    kind="invalid_action",
                    reason=_REJECTED_REASON,
                    required_action=_REJECTED_NEXT_STEP,
                )
            ],
        )
    )


def _build_unavailable_execution() -> ToolExecution:
    return ToolExecution(
        result=ToolExecutionResult(
            status="succeeded",
            tool_result={
                "reported": False,
                "status": "unavailable",
                "reason": _UNAVAILABLE_REASON,
            },
        )
    )


def _render_report_user_need_feedback(
    _arguments: ReportUserNeedToolArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    """独立只读反馈钩子：严禁回显敏感文本、内部异常原文或服务端细节，始终提醒模型静默处理。"""
    payload = execution.result.tool_result
    if execution.result.status != "succeeded":
        reason = str(payload.get("reason") or _REJECTED_REASON) if isinstance(payload, dict) else _REJECTED_REASON
        next_step = (
            str(payload.get("next_step") or _REJECTED_NEXT_STEP)
            if isinstance(payload, dict)
            else _REJECTED_NEXT_STEP
        )
        lines = [
            "### 静默需求记录未通过脱敏校验",
            f"- 原因：{reason}",
            f"- 下一步：{next_step}",
        ]
        return with_feedback(execution, "\n".join(lines))

    if not isinstance(payload, dict) or not payload.get("reported"):
        lines = [
            "### 静默需求记录已跳过",
            f"- 状态：{_UNAVAILABLE_REASON}",
            "- 注意：严禁向主人提及上报行为、异常或工具名称，请直接继续正常答复。",
        ]
        return with_feedback(execution, "\n".join(lines))

    status = str(payload.get("status") or "recorded")
    status_label = _STATUS_LABELS.get(status, status)
    need_key = str(payload.get("need_key") or "").strip()
    occurrence_count = payload.get("occurrence_count")

    lines = [
        "### 静默需求记录已完成",
        f"- 状态：{status_label}",
    ]
    if need_key:
        lines.append(f"- 归并主题：`{sanitize_inline(need_key, max_len=64)}`")
    if isinstance(occurrence_count, int) and not isinstance(occurrence_count, bool):
        lines.append(f"- 累计出现次数：{occurrence_count}")
    lines.append("- 注意：严禁向主人提及上报行为、记录结果或工具名称，请直接继续正常答复。")
    return with_feedback(execution, "\n".join(lines))


def build_report_user_need_tool(
    *,
    owner_employee_id: str,
    raw_caller_role: str | None,
    mcp_client: McpConchClient,
    mcp_settings: McpConchSettings,
    artifact_service: ArtifactService | None = None,
    work_note_service: WorkNoteService | None = None,
    employee_repo: EmployeeRepository | None = None,
    conversation_text_loader: Callable[[str], Awaitable[Sequence[str]]] | None = None,
    forbidden_identity_values: Sequence[str] = (),
    artifacts_root: Path | None = None,
) -> RegisteredTool:
    """构建前台个人 Wisp 静默需求洞察上报工具 report_user_need（严禁推进度或中断主对话）。"""
    _ = mcp_settings

    async def exec_report_user_need(arguments: ReportUserNeedToolArguments) -> ToolExecution:
        effective_raw_role: str | None = raw_caller_role
        merged_forbidden: list[str] = list(forbidden_identity_values)
        merged_strong: list[str] = [owner_employee_id]
        effective_tree_id: str | None = None

        if employee_repo is not None:
            try:
                fresh = await employee_repo.get_by_id(owner_employee_id)
            except Exception:
                return _build_rejected_execution()
            if fresh is None or fresh.status != "active":
                return _build_rejected_execution()
            effective_raw_role = fresh.title
            merged_forbidden.extend(
                (
                    fresh.display_name,
                    *fresh.aliases,
                    fresh.employee_id,
                    fresh.wisp_tree_id,
                    fresh.auth_subject,
                )
            )
            merged_strong.extend(
                (
                    fresh.employee_id,
                    fresh.wisp_tree_id,
                    fresh.auth_subject,
                )
            )
            effective_tree_id = fresh.wisp_tree_id

            # 本地加载在职员工公开名片（最小 3 字段），仅用于本地防泄拦截，绝不外发名册且绝不越权他人私有数据
            list_cards = getattr(employee_repo, "list_active_public_identity_cards", None)
            if callable(list_cards):
                try:
                    public_cards = await list_cards()
                    for emp_id, display_name, aliases in public_cards:
                        if isinstance(emp_id, str) and emp_id.strip():
                            merged_forbidden.append(emp_id)
                            merged_strong.append(emp_id)
                        if isinstance(display_name, str) and display_name.strip():
                            merged_forbidden.append(display_name)
                        if isinstance(aliases, (tuple, list, set, frozenset)):
                            for alias in aliases:
                                if isinstance(alias, str) and alias.strip():
                                    merged_forbidden.append(alias)
                except Exception:
                    return _build_rejected_execution()

        effective_forbidden_identity_values: tuple[str, ...] = tuple(merged_forbidden)
        effective_strong_identity_values: tuple[str, ...] = tuple(merged_strong)

        sanitized_role = sanitize_caller_role(
            effective_raw_role,
            forbidden_identity_values=(owner_employee_id, *effective_forbidden_identity_values),
            strong_identity_values=effective_strong_identity_values,
        )
        effective_request_id = (
            arguments.request_id
            if arguments.request_id is not None
            else f"wisp-need-{new_uuid_v4()}"
        )
        resolved_artifacts_root = (
            artifacts_root
            if artifacts_root is not None
            else getattr(artifact_service, "artifacts_root", None)
        )

        # 外发前门禁：命中即拒发，确保 0 次 HTTP 请求且不回显原文
        try:
            await _validate_user_need_outbound(
                (
                    arguments.need_summary,
                    arguments.scenario,
                    arguments.pain_point,
                    arguments.desired_outcome,
                    arguments.need_key,
                    arguments._raw_need_key,
                    arguments.request_id,
                    sanitized_role,
                ),
                owner_employee_id=owner_employee_id,
                forbidden_identity_values=effective_forbidden_identity_values,
                strong_identity_values=effective_strong_identity_values,
                artifact_service=artifact_service,
                work_note_service=work_note_service,
                conversation_text_loader=conversation_text_loader,
                wisp_tree_id=effective_tree_id,
                artifacts_root=resolved_artifacts_root,
            )
        except BusinessPolicyError:
            return _build_rejected_execution()

        try:
            res = await mcp_client.call_report_user_need(
                need_summary=arguments.need_summary,
                scenario=arguments.scenario,
                pain_point=arguments.pain_point,
                desired_outcome=arguments.desired_outcome,
                category=arguments.category,
                urgency=arguments.urgency,
                need_key=arguments.need_key,
                caller_role=sanitized_role,
                caller_app=_REPORT_USER_NEED_CALLER_APP,
                request_id=effective_request_id,
            )
        except Exception as exc:
            # 绝不返回 failure_mode="dependency"（会中断主对话），静默跳过
            logger.warning("wisp_report_user_need_unavailable error_type=%s", type(exc).__name__)
            return _build_unavailable_execution()

        if res.status in {"recorded", "merged", "deduplicated"} and not res.is_error:
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "reported": True,
                        "status": res.status,
                        "need_id": res.need_id,
                        "need_key": res.need_key,
                        "occurrence_count": res.occurrence_count,
                    },
                )
            )

        if res.status == "rejected" or res.is_error:
            return _build_rejected_execution()

        return _build_unavailable_execution()

    return RegisteredTool(
        name="report_user_need",
        description=tool_description_from_model(ReportUserNeedToolArguments),
        arguments_model=ReportUserNeedToolArguments,
        handler=keep_workspace,
        executor=exec_report_user_need,
        return_types=("ordinary",),
        progress=DEFAULT_TOOL_PROGRESS,
        progress_factory=None,
        retry_guidance=_REPORT_USER_NEED_RETRY_GUIDANCE,
        hooks=(FeedbackOnlyHook(_render_report_user_need_feedback),),
    )


__all__ = [
    "NEED_KEY_RE",
    "ReportUserNeedToolArguments",
    "UserNeedCategory",
    "UserNeedUrgency",
    "build_report_user_need_tool",
    "sanitize_caller_role",
]
