"""前台个人 Wisp 原件视觉阅读工具：view_artifact_pdf（复用 agent-core 原生 PDFViewer + 实时权限校验）。"""

from __future__ import annotations

from agent_core import RegisteredTool
from agent_core.core.file.pdf_viewer import PDFViewer, PDFViewError
from agent_core.core.tool.pdf_viewer import build_pdf_view_registration

from app.model import ensure_uuid_v4
from app.service.artifact import ArtifactService
from app.service.errors import (
    BusinessConflictError,
    BusinessPolicyError,
    InvalidInputError,
    ResourceNotFoundError,
)
from app.tool.common import enrich_registered_tool

_VIEW_ARTIFACT_PDF_DESCRIPTION = (
    "当你需要逐页视觉查看原件转换后的标准 PDF 页面图像时，使用这个工具。"
    "file_id 填原件 UUID；可指定 page_number 或省略续翻下一页，返回当页图像与总页数。"
    "仅查看转换页面，对外弹卡下载仍用原件 artifact_id 调 finish_task(show_artifact)。"
)


def build_artifact_pdf_viewer_and_tool(
    *,
    owner_employee_id: str,
    artifact_service: ArtifactService,
) -> tuple[PDFViewer, RegisteredTool]:
    """为单名员工构建独立 PDFViewer 与 view_artifact_pdf 工具（读页、回读与文件名进度全链路实时鉴权）。"""

    async def authorize(file_id: str) -> bool:
        try:
            aid = ensure_uuid_v4(file_id, field_name="artifact_id")
        except ValueError:
            return False
        try:
            await artifact_service.get_accessible_artifact(
                owner_employee_id,
                artifact_id=aid,
            )
            return True
        except (ResourceNotFoundError, InvalidInputError, ValueError):
            return False

    async def file_name(file_id: str) -> str | None:
        # PDFViewer.get_file_name() 不会自动调用 authorize，而 progress_factory 在 view() 之前调用它；
        # 必须同样实时校验 UUID v4 与当前访问权限，防止撤回共享或删除后经进度条泄露文件名。
        try:
            aid = ensure_uuid_v4(file_id, field_name="artifact_id")
        except ValueError:
            return None
        try:
            record = await artifact_service.get_accessible_artifact(
                owner_employee_id,
                artifact_id=aid,
            )
        except (ResourceNotFoundError, InvalidInputError, ValueError):
            return None
        cleaned = (record.filename or "").strip()
        return cleaned or None

    async def load_pdf(file_id: str) -> bytes:
        try:
            aid = ensure_uuid_v4(file_id, field_name="artifact_id")
        except ValueError as exc:
            raise PermissionError("artifact_not_found") from exc
        try:
            _record, pdf_bytes = await artifact_service.get_accessible_rendered_pdf_bytes(
                owner_employee_id,
                artifact_id=aid,
            )
        except BusinessConflictError as exc:
            if exc.code == "render_pending":
                raise PDFViewError(
                    "render_pending",
                    exc.message,
                    "请稍候片刻再调 view_artifact_pdf 查看，或先告知主人文件正在转换中。",
                    failure_mode="correctable",
                ) from exc
            raise PDFViewError(
                "invalid_file",
                exc.message,
                "请重新确认该原件的转换状态或告知主人当前渲染件异常。",
                failure_mode="failed",
            ) from exc
        except BusinessPolicyError as exc:
            raise PDFViewError(
                "render_unavailable",
                exc.message,
                "纯文本请改用 inspect_artifact，其他不支持视觉转换的格式请客观告知主人。",
                failure_mode="correctable",
            ) from exc
        except ResourceNotFoundError as exc:
            if exc.code == "artifact_not_found":
                raise PermissionError("artifact_not_found") from exc
            raise PDFViewError(
                "invalid_file",
                exc.message,
                "请重新确认该原件的转换状态或告知主人当前渲染件异常。",
                failure_mode="failed",
            ) from exc
        except (InvalidInputError, ValueError) as exc:
            raise PermissionError("artifact_not_found") from exc
        # 直接返回原始 bytes，避免 PDFDocument 固化旧文件名，确保每次查看均走实时 file_name()。
        return pdf_bytes

    viewer = PDFViewer(
        load_pdf=load_pdf,
        authorize=authorize,
        file_name=file_name,
    )
    registration = build_pdf_view_registration(
        viewer,
        name="view_artifact_pdf",
        description=_VIEW_ARTIFACT_PDF_DESCRIPTION,
        title="原件 PDF 页面查看",
    )
    return viewer, enrich_registered_tool(registration)


__all__ = [
    "build_artifact_pdf_viewer_and_tool",
]
