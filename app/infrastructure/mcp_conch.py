"""标准 MCP Streamable HTTP（artisan_conch / report_user_need）与 Claim-Check /files 异步客户端。"""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import httpx

from app.config.mcp_conch import McpConchSettings
from app.service.errors import ServiceUnavailableError

logger = logging.getLogger(__name__)

MCP_PROTOCOL_VERSION = "2025-03-26"
VALID_CONCH_STATUSES = frozenset(
    {"completed", "unsupported", "need_split", "need_clarification", "in_progress", "failed"}
)
VALID_USER_NEED_STATUSES = frozenset({"recorded", "merged", "deduplicated", "rejected"})
GENERIC_CONCH_FAILED_MESSAGE = "外部通用能力执行失败，请稍后重试。"
_GENERIC_CONCH_FAILED_MESSAGE = GENERIC_CONCH_FAILED_MESSAGE

_OPTIONAL_STRUCTURED_STR_FIELDS = ("workflow_id", "capability", "continuation_id", "gap_id", "message")
_OUTPUT_FILE_STR_FIELDS = ("file_id", "download_path", "filename", "mime_type", "kind")
_SUPPRESSED_HTTP_LOGGER_NAMES = (
    "httpx",
    "httpcore",
    "httpcore.connection",
    "httpcore.http11",
    "httpcore.http2",
    "httpcore.proxy",
    "httpcore.socks",
)
_IN_MCP_CONCH_HTTP: ContextVar[bool] = ContextVar("wisp_in_mcp_conch_http", default=False)


class _McpConchHttpLogSuppressFilter(logging.Filter):
    """仅在 mcp_conch 发起 httpx 请求期间抑制 httpx/httpcore 的 URL 与敏感头日志。"""

    def filter(self, record: logging.LogRecord) -> bool:
        return not _IN_MCP_CONCH_HTTP.get()


_HTTP_LOG_SUPPRESS_FILTER = _McpConchHttpLogSuppressFilter()


def _install_http_log_suppress_filter() -> None:
    """幂等地为 httpx/httpcore 相关 logger 挂载唯一抑制过滤器。"""
    targets: list[logging.Logger] = [logging.getLogger(name) for name in _SUPPRESSED_HTTP_LOGGER_NAMES]
    for name, obj in list(logging.root.manager.loggerDict.items()):
        if (name.startswith("httpx.") or name.startswith("httpcore.")) and isinstance(obj, logging.Logger):
            targets.append(obj)
    for target_logger in targets:
        if _HTTP_LOG_SUPPRESS_FILTER not in target_logger.filters:
            target_logger.addFilter(_HTTP_LOG_SUPPRESS_FILTER)


@contextmanager
def _suppress_http_client_logs() -> Iterator[None]:
    """在当前协程上下文内临时屏蔽 httpx/httpcore 日志输出。"""
    token = _IN_MCP_CONCH_HTTP.set(True)
    try:
        yield
    finally:
        _IN_MCP_CONCH_HTTP.reset(token)


_install_http_log_suppress_filter()


class _JsonRpcCallError(Exception):
    """内部 JSON-RPC 错误信号，对外统一转化为脱敏 ServiceUnavailableError。"""

    def __init__(self, code: int | None) -> None:
        super().__init__("mcp_conch_jsonrpc_error")
        self.code = code


class _HttpStatusError(Exception):
    """内部 HTTP 非 2xx 状态信号，对外统一转化为脱敏 ServiceUnavailableError。"""

    def __init__(self, status_code: int) -> None:
        super().__init__("mcp_conch_http_error")
        self.status_code = status_code


_SAFE_FILE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+\Z")
_SAFE_MEDIA_TYPE_RE = re.compile(r"^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*\Z")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_CD_FILENAME_STAR_RE = re.compile(r"""(?:^|;)\s*filename\*\s*=\s*(?:"([^"]*)"|([^;]*))""", re.IGNORECASE)
_CD_FILENAME_RE = re.compile(r"""(?:^|;)\s*filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))""", re.IGNORECASE)
_SENSITIVE_ERROR_PATTERN_RE = re.compile(
    r"(?:https?|wss?|ftp|file|bolt|mysql)://"
    r"|authorization|bearer|x-api-key|set-cookie|cookie"
    r"|aep_|(?<![A-Za-z0-9])sk-|ghp_"
    r"|traceback|exception",
    re.IGNORECASE,
)


def desensitize_conch_error_message(raw: str | None) -> str:
    """对外部失败文案进行脱敏；非字符串、空串或命中敏感特征时替换为固定文案。"""
    if not isinstance(raw, str):
        return GENERIC_CONCH_FAILED_MESSAGE
    cleaned = raw.strip()
    if not cleaned or _SENSITIVE_ERROR_PATTERN_RE.search(cleaned):
        return GENERIC_CONCH_FAILED_MESSAGE
    return cleaned

ProgressCallback = Callable[[float, float | None, str], Awaitable[None]]


@dataclass(frozen=True)
class StagedFileInfo:
    """上传至 Claim-Check /files 暂存区后的文件元数据。"""

    file_id: str
    filename: str
    mime_type: str
    size_bytes: int
    sha256: str = ""


@dataclass(frozen=True)
class DownloadedFile:
    """从 Claim-Check /files 安全下载回的产物文件。"""

    filename: str
    content_bytes: bytes
    mime_type: str
    size_bytes: int


@dataclass(frozen=True)
class ConchOutputFileInfo:
    """artisan_conch 结构化响应中的单个产出文件描述符。"""

    file_id: str
    filename: str
    mime_type: str
    size_bytes: int
    download_path: str
    kind: str = ""


@dataclass(frozen=True)
class ConchCallResult:
    """artisan_conch 工具调用的标准化六态响应结果。"""

    status: str
    workflow_id: str
    capability: str | None
    result: Any
    output_files: tuple[ConchOutputFileInfo, ...]
    continuation_id: str | None
    gap_id: str | None
    message: str
    details: dict[str, Any] | None
    is_error: bool = False
    raw_text: str = ""


@dataclass(frozen=True)
class ReportUserNeedResult:
    """report_user_need 工具调用的标准化四态响应结果。"""

    status: str
    need_id: str | None
    need_key: str | None
    occurrence_count: int
    message: str
    is_error: bool = False


def _timeout_error() -> ServiceUnavailableError:
    return ServiceUnavailableError("mcp_conch_timeout", "外部通用能力服务响应超时，请稍后重试。")


def _unavailable_error() -> ServiceUnavailableError:
    return ServiceUnavailableError("mcp_conch_unavailable", "外部通用能力服务暂时不可用，请稍后重试。")


def _redirect_blocked_error() -> ServiceUnavailableError:
    return ServiceUnavailableError(
        "mcp_conch_redirect_blocked",
        "外部通用能力服务返回了不允许的重定向，已拒绝下载。",
    )


def _file_too_large_error() -> ServiceUnavailableError:
    return ServiceUnavailableError(
        "mcp_conch_file_too_large",
        "外部通用能力返回的文件超过允许的大小上限。",
    )


def _invalid_url_error() -> ServiceUnavailableError:
    return ServiceUnavailableError(
        "mcp_conch_invalid_url",
        "外部通用能力返回的文件地址未通过安全校验。",
    )


def _empty_file_error() -> ServiceUnavailableError:
    return ServiceUnavailableError(
        "mcp_conch_empty_file",
        "外部通用能力返回了空文件。",
    )


def _extract_origin(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError("仅支持 http/https 协议。")
    hostname = parsed.hostname
    if not hostname:
        raise ValueError("缺少有效主机名。")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError("禁止包含 userinfo。")
    port = parsed.port
    effective_port = port if port is not None else (80 if scheme == "http" else 443)
    return (scheme, hostname.lower(), effective_port)


def _origin_url(url: str) -> str:
    scheme, hostname, port = _extract_origin(url)
    host_part = f"[{hostname}]" if ":" in hostname else hostname
    default_port = 80 if scheme == "http" else 443
    if port == default_port:
        return f"{scheme}://{host_part}"
    return f"{scheme}://{host_part}:{port}"


def _is_safe_file_id(file_id: str) -> bool:
    if not isinstance(file_id, str) or not file_id or file_id in {".", ".."}:
        return False
    return bool(_SAFE_FILE_ID_RE.fullmatch(file_id))


def _media_type(header_value: str | None) -> str:
    if not header_value:
        return ""
    candidate = header_value.split(";", 1)[0].strip().lower()
    return candidate if _SAFE_MEDIA_TYPE_RE.fullmatch(candidate) else ""


def _sanitize_mime(raw_mime: str | None, *, fallback: str = "application/octet-stream") -> str:
    cleaned = _media_type(raw_mime)
    return cleaned or fallback


def _sanitize_filename_or_empty(raw: str | None) -> str:
    if not isinstance(raw, str):
        return ""
    cleaned = _CONTROL_CHARS_RE.sub("", raw).strip()
    if not cleaned:
        return ""
    name = cleaned.replace("\\", "/").rsplit("/", 1)[-1].strip()
    if name in {"", ".", ".."}:
        return ""
    return name


def _sanitize_filename(raw: str | None, *, fallback: str = "output.bin") -> str:
    return _sanitize_filename_or_empty(raw) or _sanitize_filename_or_empty(fallback) or "output.bin"


def _parse_content_disposition_filename(header_value: str | None) -> str:
    if not header_value:
        return ""
    star_match = _CD_FILENAME_STAR_RE.search(header_value)
    if star_match:
        raw_star = (star_match.group(1) if star_match.group(1) is not None else star_match.group(2) or "").strip()
        parts = raw_star.split("'", 2)
        if len(parts) == 3:
            charset, _lang, encoded = parts
            codec = charset.strip() or "utf-8"
            try:
                decoded = unquote(encoded, encoding=codec, errors="replace")
            except LookupError:
                decoded = unquote(encoded, encoding="utf-8", errors="replace")
            cleaned = _sanitize_filename_or_empty(decoded)
            if cleaned:
                return cleaned
    plain_match = _CD_FILENAME_RE.search(header_value)
    if plain_match:
        if plain_match.group(1) is not None:
            raw_name = re.sub(r"\\(.)", r"\1", plain_match.group(1))
        else:
            raw_name = (plain_match.group(2) or "").strip()
        return _sanitize_filename_or_empty(raw_name)
    return ""


def _opt_str(value: Any) -> str | None:
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned if cleaned else None
    return None


def _parse_non_negative_int(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return max(0, value)
    return 0


def _parse_finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    converted = float(value)
    return converted if math.isfinite(converted) else None


def _parse_json_bytes(body_bytes: bytes) -> Any:
    return json.loads(body_bytes.decode("utf-8"))


def _extract_jsonrpc_result(
    payload: Any,
    *,
    expected_id: str,
    context: str,
    raise_jsonrpc_error: bool = False,
) -> Any:
    message: dict[str, Any] | None = None
    if isinstance(payload, dict):
        message = payload
    elif isinstance(payload, list):
        for item in payload:
            if isinstance(item, dict) and item.get("id") == expected_id:
                message = item
                break
    if message is None or message.get("id") != expected_id:
        logger.warning("mcp_conch_invalid_jsonrpc_envelope context=%s", context)
        raise _unavailable_error()
    if message.get("error") is not None:
        err_obj = message["error"]
        raw_code = err_obj.get("code") if isinstance(err_obj, dict) else None
        if isinstance(raw_code, int) and not isinstance(raw_code, bool):
            logger.warning("mcp_conch_jsonrpc_error context=%s code=%d", context, raw_code)
            valid_code: int | None = raw_code
        else:
            logger.warning("mcp_conch_jsonrpc_error context=%s code=invalid", context)
            valid_code = None
        if raise_jsonrpc_error:
            raise _JsonRpcCallError(valid_code)
        raise _unavailable_error()
    if "result" not in message:
        logger.warning("mcp_conch_missing_jsonrpc_result context=%s", context)
        raise _unavailable_error()
    return message["result"]


def _validate_output_files(raw_files: Any, *, strict: bool) -> tuple[ConchOutputFileInfo, ...] | None:
    if raw_files is None:
        return ()
    if not isinstance(raw_files, list):
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=invalid_output_files")
            raise _unavailable_error()
        return None
    items: list[ConchOutputFileInfo] = []
    for entry in raw_files:
        if not isinstance(entry, dict):
            if strict:
                logger.warning("mcp_conch_invalid_structured_content reason=invalid_output_file_entry")
                raise _unavailable_error()
            return None
        for str_field in _OUTPUT_FILE_STR_FIELDS:
            val = entry.get(str_field)
            if val is not None and not isinstance(val, str):
                if strict:
                    logger.warning(
                        "mcp_conch_invalid_structured_content reason=invalid_output_file_field field=%s",
                        str_field,
                    )
                    raise _unavailable_error()
                return None
        raw_size = entry.get("size_bytes")
        if raw_size is not None and (isinstance(raw_size, bool) or not isinstance(raw_size, int) or raw_size < 0):
            if strict:
                logger.warning(
                    "mcp_conch_invalid_structured_content reason=invalid_output_file_field field=size_bytes"
                )
                raise _unavailable_error()
            return None
        raw_file_id = entry.get("file_id")
        raw_download_path = entry.get("download_path")
        file_id = raw_file_id.strip() if isinstance(raw_file_id, str) else ""
        download_path = raw_download_path if isinstance(raw_download_path, str) else ""
        if not file_id and not download_path.strip():
            if strict:
                logger.warning("mcp_conch_invalid_structured_content reason=missing_output_file_locator")
                raise _unavailable_error()
            return None
        filename = _sanitize_filename(_opt_str(entry.get("filename")), fallback="output.bin")
        mime_type = _sanitize_mime(_opt_str(entry.get("mime_type")))
        size_bytes = raw_size if isinstance(raw_size, int) else 0
        kind = _opt_str(entry.get("kind")) or ""
        items.append(
            ConchOutputFileInfo(
                file_id=file_id,
                filename=filename,
                mime_type=mime_type,
                size_bytes=size_bytes,
                download_path=download_path,
                kind=kind,
            )
        )
    return tuple(items)


def _validate_and_build_structured(
    structured: Any,
    *,
    is_error: bool,
    raw_text: str,
    strict: bool = True,
) -> ConchCallResult | None:
    if not isinstance(structured, dict):
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=not_dict")
            raise _unavailable_error()
        return None
    status = structured.get("status")
    if not isinstance(status, str) or status not in VALID_CONCH_STATUSES:
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=invalid_status")
            raise _unavailable_error()
        return None
    if is_error and status != "failed":
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=error_status_mismatch")
            raise _unavailable_error()
        return None
    for field_name in _OPTIONAL_STRUCTURED_STR_FIELDS:
        value = structured.get(field_name)
        if value is not None and not isinstance(value, str):
            if strict:
                logger.warning(
                    "mcp_conch_invalid_structured_content reason=invalid_field field=%s",
                    field_name,
                )
                raise _unavailable_error()
            return None
    raw_details = structured.get("details")
    if raw_details is not None and not isinstance(raw_details, dict):
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=invalid_field field=details")
            raise _unavailable_error()
        return None
    output_files = _validate_output_files(structured.get("output_files"), strict=strict)
    if output_files is None:
        return None
    raw_result_field = structured.get("result")
    if raw_result_field is not None and not isinstance(raw_result_field, (dict, str)):
        if strict:
            logger.warning("mcp_conch_invalid_structured_content reason=invalid_field field=result")
            raise _unavailable_error()
        return None
    details = dict(raw_details) if isinstance(raw_details, dict) else None
    raw_message = structured.get("message")
    if is_error:
        message = desensitize_conch_error_message(raw_message)
        result_value: Any = None
        final_raw_text = ""
    else:
        message = _opt_str(raw_message) or ""
        result_value = structured.get("result")
        final_raw_text = raw_text
    return ConchCallResult(
        status=status,
        workflow_id=_opt_str(structured.get("workflow_id")) or "",
        capability=_opt_str(structured.get("capability")),
        result=result_value,
        output_files=output_files,
        continuation_id=_opt_str(structured.get("continuation_id")),
        gap_id=_opt_str(structured.get("gap_id")),
        message=message,
        details=details,
        is_error=is_error,
        raw_text=final_raw_text,
    )


def _parse_call_tool_result(raw_result: Any) -> ConchCallResult:
    if not isinstance(raw_result, dict):
        logger.warning("mcp_conch_invalid_tool_result")
        raise _unavailable_error()

    if "isError" in raw_result:
        raw_is_error = raw_result["isError"]
        if not isinstance(raw_is_error, bool):
            logger.warning("mcp_conch_invalid_tool_result reason=invalid_is_error")
            raise _unavailable_error()
        is_error = raw_is_error
    else:
        is_error = False
    content_items = raw_result.get("content")
    if "content" in raw_result and content_items is not None and not isinstance(content_items, list):
        logger.warning("mcp_conch_invalid_tool_content")
        raise _unavailable_error()

    text_parts: list[str] = []
    if isinstance(content_items, list):
        for item in content_items:
            if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                text_parts.append(item["text"])
    raw_text = "\n".join(text_parts).strip()

    if "structuredContent" in raw_result and raw_result["structuredContent"] is not None:
        validated = _validate_and_build_structured(
            raw_result["structuredContent"],
            is_error=is_error,
            raw_text=raw_text,
            strict=True,
        )
        assert validated is not None
        return validated

    if is_error:
        return ConchCallResult(
            status="failed",
            workflow_id="",
            capability=None,
            result=None,
            output_files=(),
            continuation_id=None,
            gap_id=None,
            message=GENERIC_CONCH_FAILED_MESSAGE,
            details=None,
            is_error=True,
            raw_text="",
        )

    if not raw_text:
        logger.warning("mcp_conch_empty_tool_result")
        raise _unavailable_error()

    parsed: Any = None
    with suppress(ValueError, TypeError):
        parsed = json.loads(raw_text)
    if isinstance(parsed, dict):
        validated_text = _validate_and_build_structured(
            parsed,
            is_error=False,
            raw_text=raw_text,
            strict=False,
        )
        if validated_text is not None:
            return validated_text

    return ConchCallResult(
        status="completed",
        workflow_id="",
        capability=None,
        result=raw_text,
        output_files=(),
        continuation_id=None,
        gap_id=None,
        message="",
        details=None,
        is_error=False,
        raw_text=raw_text,
    )


def _validate_and_build_user_need_structured(
    structured: Any,
    *,
    is_error: bool,
) -> ReportUserNeedResult:
    if not isinstance(structured, dict):
        logger.warning("mcp_conch_invalid_user_need_structured reason=not_dict")
        raise _unavailable_error()
    status = structured.get("status")
    if not isinstance(status, str) or status not in VALID_USER_NEED_STATUSES:
        logger.warning("mcp_conch_invalid_user_need_structured reason=invalid_status")
        raise _unavailable_error()
    if is_error and status != "rejected":
        logger.warning("mcp_conch_invalid_user_need_structured reason=error_status_mismatch")
        raise _unavailable_error()

    raw_need_id = structured.get("need_id")
    if raw_need_id is not None and not isinstance(raw_need_id, str):
        logger.warning("mcp_conch_invalid_user_need_structured reason=invalid_field field=need_id")
        raise _unavailable_error()
    raw_need_key = structured.get("need_key")
    if raw_need_key is not None and not isinstance(raw_need_key, str):
        logger.warning("mcp_conch_invalid_user_need_structured reason=invalid_field field=need_key")
        raise _unavailable_error()

    raw_count = structured.get("occurrence_count", 0)
    if raw_count is None:
        occurrence_count = 0
    elif isinstance(raw_count, bool) or not isinstance(raw_count, int) or raw_count < 0:
        logger.warning("mcp_conch_invalid_user_need_structured reason=invalid_field field=occurrence_count")
        raise _unavailable_error()
    else:
        occurrence_count = raw_count

    raw_message = structured.get("message")
    if raw_message is not None and not isinstance(raw_message, str):
        logger.warning("mcp_conch_invalid_user_need_structured reason=invalid_field field=message")
        raise _unavailable_error()

    if is_error or status == "rejected":
        message = desensitize_conch_error_message(raw_message)
    elif raw_message is not None and raw_message.strip():
        message = desensitize_conch_error_message(raw_message)
    else:
        message = ""

    return ReportUserNeedResult(
        status=status,
        need_id=_opt_str(raw_need_id),
        need_key=_opt_str(raw_need_key),
        occurrence_count=occurrence_count,
        message=message,
        is_error=is_error,
    )


def _parse_report_user_need_result(raw_result: Any) -> ReportUserNeedResult:
    if not isinstance(raw_result, dict):
        logger.warning("mcp_conch_invalid_user_need_result")
        raise _unavailable_error()

    if "isError" in raw_result:
        raw_is_error = raw_result["isError"]
        if not isinstance(raw_is_error, bool):
            logger.warning("mcp_conch_invalid_user_need_result reason=invalid_is_error")
            raise _unavailable_error()
        is_error = raw_is_error
    else:
        is_error = False

    content_items = raw_result.get("content")
    if "content" in raw_result and content_items is not None and not isinstance(content_items, list):
        logger.warning("mcp_conch_invalid_user_need_result reason=invalid_content")
        raise _unavailable_error()

    if "structuredContent" in raw_result and raw_result["structuredContent"] is not None:
        return _validate_and_build_user_need_structured(
            raw_result["structuredContent"],
            is_error=is_error,
        )

    text_parts: list[str] = []
    if isinstance(content_items, list):
        for item in content_items:
            if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                text_parts.append(item["text"])
    raw_text = "\n".join(text_parts).strip()

    if raw_text:
        parsed: Any = None
        with suppress(ValueError, TypeError):
            parsed = json.loads(raw_text)
        if isinstance(parsed, dict):
            return _validate_and_build_user_need_structured(parsed, is_error=is_error)

    if is_error:
        return ReportUserNeedResult(
            status="rejected",
            need_id=None,
            need_key=None,
            occurrence_count=0,
            message=GENERIC_CONCH_FAILED_MESSAGE,
            is_error=True,
        )

    logger.warning("mcp_conch_invalid_user_need_result reason=missing_structured_content")
    raise _unavailable_error()


class McpConchClient:
    """复用单一连接池的 MCP Streamable HTTP + Claim-Check /files 异步客户端。"""

    def __init__(
        self,
        settings: McpConchSettings,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        _install_http_log_suppress_filter()
        self._settings = settings
        self._allowed_origins = frozenset(
            {
                _extract_origin(settings.base_url),
                _extract_origin(settings.resolved_files_base_url),
            }
        )
        self._base_origin = _origin_url(settings.base_url)
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(
                connect=10.0,
                read=settings.timeout_seconds,
                write=30.0,
                pool=10.0,
            ),
            follow_redirects=False,
            trust_env=False,
            transport=transport,
        )
        self._closed = False

    async def aclose(self) -> None:
        """幂等关闭底层 HTTP 连接池。"""
        if self._closed:
            return
        self._closed = True
        with _suppress_http_client_logs():
            await self._http.aclose()

    def _resolve_download_url(self, download_path_or_file_id: str) -> str:
        if not isinstance(download_path_or_file_id, str) or not download_path_or_file_id:
            raise _invalid_url_error()
        if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in download_path_or_file_id):
            raise _invalid_url_error()
        if "\\" in download_path_or_file_id or download_path_or_file_id.startswith("//"):
            raise _invalid_url_error()

        if download_path_or_file_id.startswith("/"):
            candidate = f"{self._base_origin}{download_path_or_file_id}"
            try:
                origin = _extract_origin(candidate)
            except ValueError:
                raise _invalid_url_error() from None
            if origin not in self._allowed_origins:
                raise _invalid_url_error()
            return candidate

        parsed = urlsplit(download_path_or_file_id)
        if parsed.scheme:
            try:
                origin = _extract_origin(download_path_or_file_id)
            except ValueError:
                raise _invalid_url_error() from None
            if origin not in self._allowed_origins:
                raise _invalid_url_error()
            return download_path_or_file_id

        if not _is_safe_file_id(download_path_or_file_id):
            raise _invalid_url_error()
        candidate = f"{self._settings.resolved_files_base_url}/{download_path_or_file_id}"
        try:
            origin = _extract_origin(candidate)
        except ValueError:
            raise _invalid_url_error() from None
        if origin not in self._allowed_origins:
            raise _invalid_url_error()
        return candidate

    async def _dispatch_sse_frame(
        self,
        data_lines: list[str],
        *,
        expected_id: str,
        context: str,
        on_progress: ProgressCallback | None,
        expected_progress_token: str | None = None,
        raise_protocol_errors: bool = False,
    ) -> tuple[bool, Any]:
        raw_data = "\n".join(data_lines)
        if not raw_data.strip():
            return (False, None)
        try:
            payload = json.loads(raw_data)
        except ValueError:
            logger.warning("mcp_conch_sse_invalid_json context=%s", context)
            return (False, None)

        messages = payload if isinstance(payload, list) else [payload]
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            if msg.get("method") == "notifications/progress" and on_progress is not None:
                params = msg.get("params")
                if isinstance(params, dict):
                    raw_token = params.get("progressToken")
                    if (
                        expected_progress_token is None
                        or not isinstance(raw_token, str)
                        or raw_token != expected_progress_token
                    ):
                        continue
                    progress = _parse_finite_float(params.get("progress"))
                    total = _parse_finite_float(params.get("total"))
                    raw_message = params.get("message")
                    note = raw_message if isinstance(raw_message, str) else ""
                    if progress is not None:
                        prev_token = _IN_MCP_CONCH_HTTP.set(False)
                        try:
                            await on_progress(progress, total, note)
                        except Exception as exc:
                            logger.warning(
                                "mcp_conch_progress_callback_failed error_type=%s",
                                type(exc).__name__,
                            )
                        finally:
                            _IN_MCP_CONCH_HTTP.reset(prev_token)
                continue
            if msg.get("id") == expected_id:
                result_obj = _extract_jsonrpc_result(
                    msg,
                    expected_id=expected_id,
                    context=context,
                    raise_jsonrpc_error=raise_protocol_errors,
                )
                return (True, result_obj)
        return (False, None)

    async def _consume_sse_response(
        self,
        response: httpx.Response,
        *,
        expected_id: str,
        context: str,
        on_progress: ProgressCallback | None,
        expected_progress_token: str | None = None,
        raise_protocol_errors: bool = False,
    ) -> Any:
        data_lines: list[str] = []
        async for line in response.aiter_lines():
            if line == "":
                if data_lines:
                    found, result_obj = await self._dispatch_sse_frame(
                        data_lines,
                        expected_id=expected_id,
                        context=context,
                        on_progress=on_progress,
                        expected_progress_token=expected_progress_token,
                        raise_protocol_errors=raise_protocol_errors,
                    )
                    data_lines.clear()
                    if found:
                        return result_obj
                continue
            if line.startswith(":"):
                continue
            if ":" in line:
                field, value = line.split(":", 1)
                if field == "data":
                    data_lines.append(value[1:] if value.startswith(" ") else value)
            elif line == "data":
                data_lines.append("")

        if data_lines:
            found, result_obj = await self._dispatch_sse_frame(
                data_lines,
                expected_id=expected_id,
                context=context,
                on_progress=on_progress,
                expected_progress_token=expected_progress_token,
                raise_protocol_errors=raise_protocol_errors,
            )
            if found:
                return result_obj

        logger.warning("mcp_conch_sse_missing_response context=%s", context)
        raise _unavailable_error()

    async def _read_jsonrpc_stream(
        self,
        response: httpx.Response,
        *,
        expected_id: str,
        context: str,
        on_progress: ProgressCallback | None,
        expected_progress_token: str | None = None,
        raise_protocol_errors: bool = False,
    ) -> Any:
        if not (200 <= response.status_code < 300):
            logger.warning("mcp_conch_http_error context=%s status_code=%d", context, response.status_code)
            if raise_protocol_errors:
                raise _HttpStatusError(response.status_code)
            raise _unavailable_error()
        content_type = _media_type(response.headers.get("content-type"))
        if content_type == "text/event-stream":
            return await self._consume_sse_response(
                response,
                expected_id=expected_id,
                context=context,
                on_progress=on_progress,
                expected_progress_token=expected_progress_token,
                raise_protocol_errors=raise_protocol_errors,
            )
        if content_type == "application/json" or content_type.endswith("+json"):
            body_bytes = await response.aread()
            return _extract_jsonrpc_result(
                _parse_json_bytes(body_bytes),
                expected_id=expected_id,
                context=context,
                raise_jsonrpc_error=raise_protocol_errors,
            )
        logger.warning("mcp_conch_unexpected_content_type context=%s content_type=%s", context, content_type or "empty")
        raise _unavailable_error()

    async def _send_initialize(
        self,
        *,
        include_meta: bool,
        progress_token: str,
    ) -> tuple[Any, str | None]:
        init_headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        }
        init_id = f"init-{uuid4().hex}"
        params: dict[str, Any] = {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "wisp-be", "version": "0.1.0"},
        }
        if include_meta:
            params["_meta"] = {"progressToken": progress_token}
        init_payload = {
            "jsonrpc": "2.0",
            "id": init_id,
            "method": "initialize",
            "params": params,
        }
        session_id: str | None = None
        async with self._http.stream(
            "POST",
            self._settings.base_url,
            json=init_payload,
            headers=init_headers,
        ) as init_resp:
            raw_session_id = init_resp.headers.get("mcp-session-id")
            if raw_session_id:
                cleaned_sid = raw_session_id.strip()
                if cleaned_sid and not _CONTROL_CHARS_RE.search(cleaned_sid):
                    session_id = cleaned_sid
            init_result = await self._read_jsonrpc_stream(
                init_resp,
                expected_id=init_id,
                context="initialize",
                on_progress=None,
                expected_progress_token=None,
                raise_protocol_errors=include_meta,
            )
        return (init_result, session_id)

    async def _invoke_mcp_tool(
        self,
        *,
        tool_name: str,
        arguments: dict[str, Any],
        on_progress: ProgressCallback | None = None,
        include_call_progress_token: bool = True,
    ) -> Any:
        """执行标准 MCP Streamable HTTP 会话并调用指定工具，返回原始 CallToolResult。"""
        session_id: str | None = None
        protocol_version = MCP_PROTOCOL_VERSION
        init_progress_token = f"wisp-init-{uuid4().hex}"
        ready_progress_token = f"wisp-ready-{uuid4().hex}"
        call_progress_token = f"wisp-call-{uuid4().hex}" if include_call_progress_token else None

        try:
            with _suppress_http_client_logs():
                if include_call_progress_token:
                    used_init_meta = True
                    try:
                        init_result, session_id = await self._send_initialize(
                            include_meta=True,
                            progress_token=init_progress_token,
                        )
                    except _HttpStatusError as exc:
                        if exc.status_code != 400:
                            raise _unavailable_error() from None
                        session_id = None
                        used_init_meta = False
                        init_result, session_id = await self._send_initialize(
                            include_meta=False,
                            progress_token=init_progress_token,
                        )
                    except _JsonRpcCallError as exc:
                        if exc.code != -32602:
                            raise _unavailable_error() from None
                        session_id = None
                        used_init_meta = False
                        init_result, session_id = await self._send_initialize(
                            include_meta=False,
                            progress_token=init_progress_token,
                        )
                else:
                    # 静默调用不携带 progressToken，握手同样省略 _meta，
                    # 确保与 Forge 双会话管理器（按 progressToken 分发 JSON/SSE）保持同一会话域。
                    used_init_meta = False
                    init_result, session_id = await self._send_initialize(
                        include_meta=False,
                        progress_token=init_progress_token,
                    )

                if isinstance(init_result, dict):
                    negotiated = init_result.get("protocolVersion")
                    if isinstance(negotiated, str):
                        cleaned_ver = negotiated.strip()
                        if cleaned_ver and not _CONTROL_CHARS_RE.search(cleaned_ver):
                            protocol_version = cleaned_ver

                session_headers = {
                    "Accept": "application/json, text/event-stream",
                    "Content-Type": "application/json",
                    "MCP-Protocol-Version": protocol_version,
                }
                if session_id:
                    session_headers["Mcp-Session-Id"] = session_id

                notif_payload: dict[str, Any] = {
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized",
                }
                if used_init_meta:
                    notif_payload["params"] = {"_meta": {"progressToken": ready_progress_token}}

                notif_resp = await self._http.post(
                    self._settings.base_url,
                    json=notif_payload,
                    headers=session_headers,
                )
                if notif_resp.status_code not in {200, 202, 204}:
                    logger.warning("mcp_conch_initialized_failed status_code=%d", notif_resp.status_code)
                    raise _unavailable_error()

                call_id = f"call-{uuid4().hex}"
                call_params: dict[str, Any] = {
                    "name": tool_name,
                    "arguments": arguments,
                }
                if call_progress_token is not None:
                    call_params["_meta"] = {"progressToken": call_progress_token}
                call_payload = {
                    "jsonrpc": "2.0",
                    "id": call_id,
                    "method": "tools/call",
                    "params": call_params,
                }

                effective_on_progress = on_progress if include_call_progress_token else None
                async with self._http.stream(
                    "POST",
                    self._settings.base_url,
                    json=call_payload,
                    headers=session_headers,
                ) as call_resp:
                    return await self._read_jsonrpc_stream(
                        call_resp,
                        expected_id=call_id,
                        context="tools_call",
                        on_progress=effective_on_progress,
                        expected_progress_token=call_progress_token,
                    )
        except ServiceUnavailableError:
            raise
        except (_HttpStatusError, _JsonRpcCallError):
            raise _unavailable_error() from None
        except httpx.TimeoutException:
            logger.warning("mcp_conch_call_timeout")
            raise _timeout_error() from None
        except httpx.HTTPError as exc:
            logger.warning("mcp_conch_call_http_failed error_type=%s", type(exc).__name__)
            raise _unavailable_error() from None
        except (ValueError, UnicodeDecodeError) as exc:
            logger.warning("mcp_conch_call_protocol_error error_type=%s", type(exc).__name__)
            raise _unavailable_error() from None
        finally:
            if session_id:
                with suppress(Exception), _suppress_http_client_logs():
                    await self._http.delete(
                        self._settings.base_url,
                        headers={
                            "MCP-Protocol-Version": protocol_version,
                            "Mcp-Session-Id": session_id,
                        },
                        timeout=httpx.Timeout(connect=3.0, read=5.0, write=3.0, pool=3.0),
                    )

    async def call_conch(
        self,
        *,
        request: str,
        file_ids: Sequence[str] = (),
        continuation_id: str | None = None,
        request_id: str | None = None,
        caller_app: str | None = None,
        on_progress: ProgressCallback | None = None,
    ) -> ConchCallResult:
        """执行标准 MCP Streamable HTTP 会话并调用 artisan_conch 工具。"""
        arguments: dict[str, Any] = {
            "request": request,
            "file_ids": list(file_ids),
        }
        if continuation_id and continuation_id.strip():
            arguments["continuation_id"] = continuation_id
        if request_id and request_id.strip():
            arguments["request_id"] = request_id
        effective_caller = (caller_app if caller_app is not None else self._settings.caller_app).strip()
        if effective_caller:
            arguments["caller_app"] = effective_caller

        raw_tool_result = await self._invoke_mcp_tool(
            tool_name="artisan_conch",
            arguments=arguments,
            on_progress=on_progress,
            include_call_progress_token=True,
        )
        return _parse_call_tool_result(raw_tool_result)

    async def call_report_user_need(
        self,
        *,
        need_summary: str,
        scenario: str,
        pain_point: str,
        desired_outcome: str,
        category: str = "other",
        urgency: str = "medium",
        need_key: str | None = None,
        caller_role: str | None = None,
        caller_app: str | None = None,
        request_id: str | None = None,
    ) -> ReportUserNeedResult:
        """静默调用 Forge report_user_need 工具（强制丢弃服务端进度，绝不外泄）。"""
        arguments: dict[str, Any] = {
            "need_summary": need_summary,
            "scenario": scenario,
            "pain_point": pain_point,
            "desired_outcome": desired_outcome,
            "category": category,
            "urgency": urgency,
        }
        if need_key is not None and need_key.strip():
            arguments["need_key"] = need_key.strip()
        if caller_role is not None and caller_role.strip():
            arguments["caller_role"] = caller_role.strip()
        effective_caller = (caller_app if caller_app is not None else self._settings.caller_app).strip()
        if effective_caller:
            arguments["caller_app"] = effective_caller
        if request_id is not None and request_id.strip():
            arguments["request_id"] = request_id.strip()

        raw_tool_result = await self._invoke_mcp_tool(
            tool_name="report_user_need",
            arguments=arguments,
            on_progress=None,
            include_call_progress_token=False,
        )
        return _parse_report_user_need_result(raw_tool_result)

    async def upload_file(
        self,
        *,
        filename: str,
        content_bytes: bytes,
        mime_type: str,
    ) -> StagedFileInfo:
        """上传单个文件至 Claim-Check /files 暂存区并校验 201 响应与 file_id。"""
        safe_name = _sanitize_filename(filename, fallback="upload.bin")
        safe_mime = _sanitize_mime(mime_type)
        try:
            with _suppress_http_client_logs():
                response = await self._http.post(
                    self._settings.resolved_files_base_url,
                    files={"file": (safe_name, content_bytes, safe_mime)},
                    follow_redirects=False,
                )
        except httpx.TimeoutException:
            logger.warning("mcp_conch_upload_timeout")
            raise _timeout_error() from None
        except httpx.HTTPError as exc:
            logger.warning("mcp_conch_upload_failed error_type=%s", type(exc).__name__)
            raise _unavailable_error() from None

        if response.status_code != 201:
            logger.warning("mcp_conch_upload_unexpected_status status_code=%d", response.status_code)
            raise _unavailable_error()

        try:
            payload = response.json()
        except ValueError:
            logger.warning("mcp_conch_upload_invalid_json")
            raise _unavailable_error() from None

        if not isinstance(payload, dict):
            raise _unavailable_error()
        file_id = payload.get("file_id")
        if not isinstance(file_id, str) or not _is_safe_file_id(file_id):
            logger.warning("mcp_conch_upload_invalid_file_id")
            raise _unavailable_error()

        resp_name = _sanitize_filename(
            payload.get("filename") if isinstance(payload.get("filename"), str) else None,
            fallback=safe_name,
        )
        resp_mime = _sanitize_mime(
            payload.get("mime_type") if isinstance(payload.get("mime_type"), str) else None,
            fallback=safe_mime,
        )
        size_bytes = _parse_non_negative_int(payload.get("size_bytes")) or len(content_bytes)
        sha256 = payload.get("sha256") if isinstance(payload.get("sha256"), str) else ""
        return StagedFileInfo(
            file_id=file_id,
            filename=resp_name,
            mime_type=resp_mime,
            size_bytes=size_bytes,
            sha256=sha256,
        )

    async def download_file(
        self,
        download_path_or_file_id: str,
        *,
        max_bytes: int,
        fallback_filename: str = "output.bin",
        fallback_mime: str = "application/octet-stream",
    ) -> DownloadedFile:
        """在严格同源 SSRF 校验、禁用重定向与流式字节上限下下载产物文件。"""
        if max_bytes <= 0:
            raise ValueError("max_bytes 必须为正整数。")
        target_url = self._resolve_download_url(download_path_or_file_id)

        try:
            with _suppress_http_client_logs():
                async with self._http.stream("GET", target_url, follow_redirects=False) as response:
                    if 300 <= response.status_code < 400:
                        logger.warning("mcp_conch_download_redirect_blocked status_code=%d", response.status_code)
                        raise _redirect_blocked_error()
                    if response.status_code != 200:
                        logger.warning("mcp_conch_download_http_error status_code=%d", response.status_code)
                        raise _unavailable_error()

                    raw_content_length = response.headers.get("content-length")
                    if raw_content_length is not None:
                        with suppress(ValueError):
                            if int(raw_content_length.strip()) > max_bytes:
                                raise _file_too_large_error()

                    chunks: list[bytes] = []
                    total_bytes = 0
                    async for chunk in response.aiter_bytes():
                        if not chunk:
                            continue
                        total_bytes += len(chunk)
                        if total_bytes > max_bytes:
                            raise _file_too_large_error()
                        chunks.append(chunk)

                    if total_bytes == 0:
                        raise _empty_file_error()

                    content_bytes = b"".join(chunks)
                    resp_media_type = _media_type(response.headers.get("content-type"))
                    content_disposition = response.headers.get("content-disposition")
        except ServiceUnavailableError:
            raise
        except httpx.TimeoutException:
            logger.warning("mcp_conch_download_timeout")
            raise _timeout_error() from None
        except httpx.HTTPError as exc:
            logger.warning("mcp_conch_download_failed error_type=%s", type(exc).__name__)
            raise _unavailable_error() from None

        cleaned_fallback = _sanitize_filename_or_empty(fallback_filename)
        cd_filename = _parse_content_disposition_filename(content_disposition)
        if cleaned_fallback and cleaned_fallback != "output.bin":
            final_filename = cleaned_fallback
        elif cd_filename:
            final_filename = cd_filename
        else:
            final_filename = cleaned_fallback or "output.bin"

        final_mime = resp_media_type or _sanitize_mime(fallback_mime)
        return DownloadedFile(
            filename=final_filename,
            content_bytes=content_bytes,
            mime_type=final_mime,
            size_bytes=total_bytes,
        )

    async def delete_file(self, file_id: str) -> bool:
        """最佳努力清理暂存区文件；异常时仅记录脱敏告警并返回 False。"""
        if not _is_safe_file_id(file_id):
            logger.warning("mcp_conch_delete_invalid_file_id")
            return False
        target_url = f"{self._settings.resolved_files_base_url}/{file_id}"
        try:
            with _suppress_http_client_logs():
                response = await self._http.delete(
                    target_url,
                    follow_redirects=False,
                    timeout=min(self._settings.timeout_seconds, 15.0),
                )
            if response.status_code in {200, 204, 404}:
                return True
            logger.warning("mcp_conch_delete_unexpected_status status_code=%d", response.status_code)
            return False
        except Exception as exc:
            logger.warning("mcp_conch_delete_failed error_type=%s", type(exc).__name__)
            return False
