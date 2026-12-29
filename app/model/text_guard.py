"""隐藏或敏感原件及工作笔记原文的跨分段特征防泄守卫（纯标准库，供各层共享）。"""

from __future__ import annotations

import codecs
import re
import unicodedata
from collections.abc import Sequence
from pathlib import Path

_WHITESPACE_RE = re.compile(r"\s+")
_SECRET_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{5,}")
_TRAILING_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]+$")
_SHINGLE_LEN = 12
_STREAM_CHUNK_BYTES = 65536
_UNVERIFIABLE_ARTIFACT_ERROR = "存在无法核验内容的隐藏或敏感原件，已阻止携带边理由 reason 提交。"


def normalize_compact(text: str) -> str:
    """NFKC 归一化、移除全部空白并转小写，用于抗空格/全角绕过比对。"""
    return _WHITESPACE_RE.sub("", unicodedata.normalize("NFKC", text)).lower()


def is_high_entropy_token(token: str) -> bool:
    """识别 8+ 含数字或分隔符的高熵标识及 6–7 位含数字与字母/分隔符的短码。"""
    if len(token) >= 8:
        return any(ch.isdigit() for ch in token) or "-" in token or "_" in token
    if 6 <= len(token) <= 7:
        has_digit = any(ch.isdigit() for ch in token)
        return has_digit and (any(ch.isalpha() for ch in token) or "-" in token or "_")
    return False


class SealedTextGuard:
    """对隐藏或敏感原件（及工作笔记原文）建立跨分段合并、NFKC 去空白滑窗、短文本与高熵短码防泄守卫。"""

    def __init__(self) -> None:
        self._ranges: dict[tuple[str, str], list[tuple[int, int, str]]] = {}
        self._shingles: set[str] = set()
        self._exact_singles: set[str] = set()
        self._tokens: set[str] = set()

    def has_features(self) -> bool:
        return bool(self._shingles or self._exact_singles or self._tokens)

    def register_chunk(self, employee_id: str, artifact_id: str, *, offset: int, content_chunk: str) -> None:
        if not content_chunk or not content_chunk.strip():
            return
        key = (employee_id, artifact_id)
        items = self._ranges.setdefault(key, [])
        new_start = max(0, int(offset))
        new_end = new_start + len(content_chunk)
        items.append((new_start, new_end, content_chunk))
        items.sort(key=lambda pair: (pair[0], pair[1]))

        merged: list[tuple[int, int, str]] = []
        for start, end, text in items:
            if not merged:
                merged.append((start, end, text))
                continue
            prev_s, prev_e, prev_t = merged[-1]
            if start <= prev_e:
                if end > prev_e:
                    overlap = prev_e - start
                    merged[-1] = (prev_s, end, prev_t + text[overlap:])
            else:
                merged.append((start, end, text))
        self._ranges[key] = merged

        # 重建特征集，防止先读短尾块后拼接成完整段时残留过短假阳性子串。
        self._shingles.clear()
        self._exact_singles.clear()
        self._tokens.clear()
        for segments in self._ranges.values():
            for _, _, stitched in segments:
                self._index_text(stitched)

    def _index_text(self, text: str) -> None:
        nfkc = unicodedata.normalize("NFKC", text)
        for line in nfkc.splitlines():
            compact_line = normalize_compact(line)
            if 4 <= len(compact_line) < _SHINGLE_LEN:
                self._shingles.add(compact_line)
            elif len(compact_line) >= _SHINGLE_LEN:
                for idx in range(0, len(compact_line) - _SHINGLE_LEN + 1):
                    self._shingles.add(compact_line[idx : idx + _SHINGLE_LEN])
        compact = normalize_compact(nfkc)
        if len(compact) == 1:
            self._exact_singles.add(compact)
        elif 2 <= len(compact) < _SHINGLE_LEN:
            self._shingles.add(compact)
        elif len(compact) >= _SHINGLE_LEN:
            for idx in range(0, len(compact) - _SHINGLE_LEN + 1):
                self._shingles.add(compact[idx : idx + _SHINGLE_LEN])
        for tok in _SECRET_TOKEN_RE.findall(nfkc):
            if is_high_entropy_token(tok):
                self._tokens.add(tok.lower())

    def find_leak(self, texts: Sequence[str]) -> bool:
        if not self.has_features():
            return False
        for raw in texts:
            if not raw:
                continue
            compact = normalize_compact(raw)
            if compact:
                if compact in self._exact_singles:
                    return True
                for shingle in self._shingles:
                    if shingle in compact:
                        return True
            lowered = unicodedata.normalize("NFKC", raw).lower()
            for tok in self._tokens:
                if tok in lowered or (compact and tok in compact):
                    return True
        return False

    def assert_clean(self, texts: Sequence[str]) -> None:
        if self.find_leak(texts):
            raise ValueError("检测到未脱敏的隐藏或敏感原件原文片段或凭据标识，请改写为脱敏语义摘要后重新提交。")


class StreamingFileTextGuard:
    """面向海量或大体积隐藏或敏感文本原件的有界流式防泄扫描器（O(1) 内存、无字节与数量截断、I/O 失败即拒绝）。"""

    def __init__(self, file_paths: Sequence[Path]) -> None:
        self._file_paths: tuple[Path, ...] = tuple(file_paths)

    def has_features(self) -> bool:
        return bool(self._file_paths)

    def find_leak(self, texts: Sequence[str]) -> bool:
        if not self._file_paths or not texts:
            return False
        cand_pairs: list[tuple[str, str]] = []
        cand_compacts: list[str] = []
        cand_exact_set: set[str] = set()
        cand_shingles_12: set[str] = set()
        has_token_chars = False
        for raw in texts:
            if not raw:
                continue
            nfkc = unicodedata.normalize("NFKC", raw)
            lowered = nfkc.lower()
            compact = normalize_compact(nfkc)
            cand_pairs.append((lowered, compact))
            if compact:
                cand_compacts.append(compact)
                cand_exact_set.add(compact)
                if len(compact) >= _SHINGLE_LEN:
                    for idx in range(0, len(compact) - _SHINGLE_LEN + 1):
                        cand_shingles_12.add(compact[idx : idx + _SHINGLE_LEN])
            if not has_token_chars and any(ch.isdigit() or ch in "-_" for ch in lowered):
                has_token_chars = True
        if not cand_pairs:
            return False

        for file_path in self._file_paths:
            if self._scan_single_file(
                file_path,
                cand_pairs=cand_pairs,
                cand_compacts=cand_compacts,
                cand_exact_set=cand_exact_set,
                cand_shingles_12=cand_shingles_12,
                has_token_chars=has_token_chars,
            ):
                return True
        return False

    def _scan_single_file(
        self,
        file_path: Path,
        *,
        cand_pairs: Sequence[tuple[str, str]],
        cand_compacts: Sequence[str],
        cand_exact_set: set[str],
        cand_shingles_12: set[str],
        has_token_chars: bool,
    ) -> bool:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        compact_tail = ""
        total_compact_len = 0
        total_compact_prefix = ""
        line_compact = ""
        line_overflow = False
        prev_ended_cr = False
        token_tail = ""
        checked_tokens: set[str] = set()

        def _check_short_line() -> bool:
            return (
                not line_overflow
                and 4 <= len(line_compact) < _SHINGLE_LEN
                and any(line_compact in c for c in cand_compacts)
            )

        def _process_text(raw_chunk: str) -> bool:
            nonlocal compact_tail, total_compact_len, total_compact_prefix
            nonlocal line_compact, line_overflow, prev_ended_cr, token_tail
            if not raw_chunk:
                return False
            nfkc_chunk = unicodedata.normalize("NFKC", raw_chunk)

            # 1. 跨块滑窗 12 字紧凑子串校验
            chunk_compact = normalize_compact(nfkc_chunk)
            if chunk_compact:
                if total_compact_len < _SHINGLE_LEN:
                    need = _SHINGLE_LEN - total_compact_len
                    total_compact_prefix += chunk_compact[:need]
                total_compact_len += len(chunk_compact)
                combined = compact_tail + chunk_compact
                if cand_shingles_12 and len(combined) >= _SHINGLE_LEN:
                    for sh in cand_shingles_12:
                        if sh in combined:
                            return True
                compact_tail = combined[-(_SHINGLE_LEN - 1) :]

            # 2. 跨块多行 4..11 字短行校验（>=12 字行已由滑窗覆盖）
            if prev_ended_cr:
                if nfkc_chunk.startswith("\n"):
                    nfkc_chunk = nfkc_chunk[1:]
                prev_ended_cr = False
            if nfkc_chunk.endswith("\r"):
                prev_ended_cr = True
                nfkc_chunk = nfkc_chunk[:-1] + "\n"
            normalized_lines_chunk = nfkc_chunk.replace("\r\n", "\n").replace("\r", "\n")
            parts = normalized_lines_chunk.split("\n")
            for idx, part in enumerate(parts):
                if part and not line_overflow:
                    part_compact = normalize_compact(part)
                    if part_compact:
                        if len(line_compact) + len(part_compact) >= _SHINGLE_LEN:
                            line_overflow = True
                            line_compact = ""
                        else:
                            line_compact += part_compact
                if idx < len(parts) - 1:
                    if _check_short_line():
                        return True
                    line_compact = ""
                    line_overflow = False

            # 3. 跨块高熵短码/标识校验
            if has_token_chars:
                token_window = token_tail + nfkc_chunk
                for m in _SECRET_TOKEN_RE.finditer(token_window):
                    tok = m.group(0)
                    if not is_high_entropy_token(tok):
                        continue
                    tl = tok.lower()
                    if tl in checked_tokens:
                        continue
                    if len(checked_tokens) < 4096:
                        checked_tokens.add(tl)
                    if any(tl in lw or tl in cp for lw, cp in cand_pairs):
                        return True
                tail_match = _TRAILING_TOKEN_RE.search(token_window)
                token_tail = tail_match.group(0)[-256:] if tail_match else ""
            return False

        try:
            with file_path.open("rb") as fh:
                while True:
                    buf = fh.read(_STREAM_CHUNK_BYTES)
                    if not buf:
                        break
                    if _process_text(decoder.decode(buf, final=False)):
                        return True
                if _process_text(decoder.decode(b"", final=True)):
                    return True
        except OSError as exc:
            raise ValueError(_UNVERIFIABLE_ARTIFACT_ERROR) from exc

        if _check_short_line():
            return True
        if total_compact_len == 1 and total_compact_prefix in cand_exact_set:
            return True
        if 2 <= total_compact_len < _SHINGLE_LEN and any(total_compact_prefix in c for c in cand_compacts):
            return True
        return False

    def assert_clean(self, texts: Sequence[str]) -> None:
        if self.find_leak(texts):
            raise ValueError("检测到未脱敏的隐藏或敏感原件原文片段或凭据标识，请改写为脱敏语义摘要后重新提交。")
