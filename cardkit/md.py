"""Markdown 文本处理 — 标题降级、表格降级、图片 key 剥离、长文本分块."""

from __future__ import annotations

import logging
import re

_logger = logging.getLogger("hermes_lark_streaming")

_MAX_CARD_TABLES = 20  # 流式卡片：20表降级阈值（流式增量内容，飞书宽松执行）
_MAX_CRON_TABLES = 5   # 静态卡片：5表降级阈值（飞书 Card 2.0 单卡硬限）
_MAX_CHUNK_CHARS = 2400

# ── Pre-compiled regex patterns (P2-01: avoid recompilation on every call) ──
_RE_FENCED_CODE = re.compile(r'```[\s\S]*?```')
_RE_INLINE_CODE = re.compile(r'`[^`]+`')
_RE_TABLE_ROW = re.compile(r"\|.+\|\n\|[-:| ]+\|[\s\S]*?(?=\n\n|\n(?!\|)|$)")
_RE_IMAGE_REF = re.compile(r"!\[([^\]]*)\]\(([^)\s]+)\)")
_RE_CODE_BLOCK_EXTRACT = re.compile(r"(^|\n)(`{3,})([^\n]*)\n[\s\S]*?\n\2(?=\n|$)")
_RE_H1_TO_H3 = re.compile(r"^#{1,3} ", re.MULTILINE)
_RE_HEADING_DEMOTE = re.compile(r"^#{2,6} (.+)$", re.MULTILINE)
_RE_H1_DEMOTE = re.compile(r"^# (.+)$", re.MULTILINE)
_RE_MULTI_NEWLINE = re.compile(r"\n{3,}")
_RE_SHORT_MD_CHECK = re.compile(r'^#{1,6} |\n#{1,6} |```|!\[|\n{3,}')
_RE_FENCE_LINE = re.compile(r"^\s*(`{3,})")  # 行首围栏标记（v2.0.21 围栏状态机）
# v2.0.32（审计 P2-3）：切点候选——任意级别标题行首（含换行符，切点落在
# 标题行之前，块边界即小节边界，阅读不断层）。
_RE_HEADING_CUT = re.compile(r"\n#{1,6} ")

__all__ = [
    "_MAX_CRON_TABLES",
    "_downgrade_tables",
    "_find_tables_outside_code_blocks",
    "_split_long_text",
    "_strip_invalid_image_keys",
    "optimize_markdown_style",
    "open_fence_closer",
    "split_markdown_for_budget",
]

def _find_tables_outside_code_blocks(text: str) -> list[tuple[int, int, str]]:
    """查找代码块外的 markdown 表格，返回 [(start, end, raw), ...]."""
    code_ranges: list[tuple[int, int]] = []
    for m in _RE_FENCED_CODE.finditer(text):
        code_ranges.append((m.start(), m.end()))

    def _in_code(idx: int) -> bool:
        return any(s <= idx < e for s, e in code_ranges)

    results: list[tuple[int, int, str]] = []
    for m in _RE_TABLE_ROW.finditer(text):
        if not _in_code(m.start()):
            results.append((m.start(), m.end(), m.group(0)))
    return results

def _downgrade_tables(text: str, limit: int = _MAX_CARD_TABLES) -> str:
    """超限表格降级为代码块（保留内容可见但飞书不渲染为表格元素）."""
    # Early return: no tables possible without pipe characters
    if '|' not in text:
        return text
    matches = _find_tables_outside_code_blocks(text)
    if len(matches) <= limit:
        return text
    result = text
    for start, end, raw in reversed(matches[limit:]):
        replacement = f"```\n{raw}\n```"
        result = result[:start] + replacement + result[end:]
    return result

def _strip_invalid_image_keys(text: str) -> str:
    """移除非 img_ 前缀的图片引用."""
    if "![" not in text:
        return text

    def _replace(m: re.Match) -> str:
        return m.group(0) if m.group(2).startswith("img_") else ""

    return _RE_IMAGE_REF.sub(_replace, text)

def _demote_headings_outside_fences(text: str) -> str:
    """v2.0.21（审计 R5）：围栏感知的标题降级.

    原实现先提取**闭合**代码块（_RE_CODE_BLOCK_EXTRACT 要求闭合 ```），再对
    剩余文本跑 MULTILINE 标题降级——未闭合围栏（流式中段/模型输出奇数个
    ```）内的 ``# 注释``/``## 标题`` 行被误改写为 #####/####，代码显示变形。
    逐行状态机：行首 ``` 开栏/闭栏，围栏内行原样保留；围栏外行才降级
    （H1→####，H2-H6→#####，与原双正则语义逐行等价）。
    """
    lines = text.split("\n")
    out: list[str] = []
    fence_len = 0  # 0 = 不在围栏内；>0 = 当前围栏开栏标记的反引号数
    for ln in lines:
        m = _RE_FENCE_LINE.match(ln)
        if m:
            if not fence_len:
                fence_len = len(m.group(1))
            elif len(m.group(1)) >= fence_len:
                fence_len = 0  # 同长或更长的 ``` 闭栏
            out.append(ln)
            continue
        if fence_len:
            out.append(ln)  # 围栏内行原样（代码/注释不降级）
            continue
        if _RE_H1_DEMOTE.match(ln):
            ln = _RE_H1_DEMOTE.sub(r"#### \1", ln)
        else:
            ln = _RE_HEADING_DEMOTE.sub(r"##### \1", ln)
        out.append(ln)
    return "\n".join(out)


def _fence_balanced(prefix: str) -> bool:
    """v2.0.21（审计 R6）：prefix 的行首围栏标记是否成对（偶数 = 闭合）."""
    return len(_RE_FENCE_LINE.findall(prefix)) % 2 == 0


def optimize_markdown_style(text: str) -> str:
    """1. 提取代码块用占位符保护"""
    if len(text) < 100 and not _RE_SHORT_MD_CHECK.search(text):
        return text
    try:
        # 1. 提取代码块
        mark = "___CB_"
        code_blocks: list[str] = []

        def _extract(m: re.Match) -> str:
            prefix = m.group(1) or ""
            block = m.group(0)[len(prefix) :]
            idx = len(code_blocks)
            code_blocks.append(block)
            return f"{prefix}{mark}{idx}___"

        r = _RE_CODE_BLOCK_EXTRACT.sub(_extract, text)

        # 2. 标题降级（仅当存在 H1-H3 时；v2.0.21 围栏状态机——未闭合围栏内
        # 的 # 行不再被误降级，闭合块已提取为占位符不受影响）
        if _RE_H1_TO_H3.search(text):
            r = _demote_headings_outside_fences(r)

        # 3. 还原代码块
        for i, block in enumerate(code_blocks):
            r = r.replace(f"{mark}{i}___", block)

        # 4. 压缩多余空行
        r = _RE_MULTI_NEWLINE.sub("\n\n", r)

        # 5. 剥离无效图片 key
        r = _strip_invalid_image_keys(r)

        return r
    except Exception:
        _logger.debug("optimize_markdown_style failed", exc_info=True)
        return text

def _cuts_inside_table(text: str, idx: int) -> bool:
    """v2.0.32（审计 P2-3）：切点是否落在代码块外的表格内部.

    表格被从中间切开 → 前后两半都缺表头/残行，飞书两侧都渲染坏。
    切点恰好是表格起点（idx == start）或终点（idx == end）不算内部。
    永不抛异常。
    """
    try:
        for start, end, _raw in _find_tables_outside_code_blocks(text):
            if start < idx < end:
                return True
        return False
    except Exception:  # noqa: BLE001 — 检查失败不阻塞切分（回旧行为）
        return False


def _split_long_text(text: str, limit: int = _MAX_CHUNK_CHARS) -> list[str]:
    """将超长文本按段落/标题/换行拆分为多个不超过 limit 字符的块.

    v2.0.21（审计 R6）：切点围栏感知——原实现可在围栏/表格中间切开，跨块
    不闭合 → 前后两块都渲染坏。
    v2.0.32（审计 P2-3，用户确认分块策略）：切点升级为「段落 > 标题行前 >
    换行」三级优先，且每个候选点同时过**围栏闭合**与**表格完整**双检查
    （表格从中间切开前后两半都渲染坏，围栏同理由 _fence_balanced 拒绝）；
    三级候选全部落入围栏/表格内部才硬切（极端罕见：单个未闭合围栏或
    超长表格长度 > limit/2，与 v2.0.21 行为一致不再恶化）。
    块大小维持 2400（生产验证值；官方单元素内容上限无公开数值，不赌）。
    """
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    while text:
        if len(text) <= limit:
            chunks.append(text)
            break
        candidates: list[int] = []
        cut = text.rfind("\n\n", 0, limit)
        if cut >= limit // 2:
            candidates.append(cut)
        # v2.0.32：标题行前切（最后一个落在 [limit//2, limit) 的标题起点）
        head_cut = -1
        for m in _RE_HEADING_CUT.finditer(text, 0, limit):
            head_cut = m.start()
        if head_cut >= limit // 2 and head_cut not in candidates:
            candidates.append(head_cut)
        cut = text.rfind("\n", 0, limit)
        if cut >= limit // 2 and cut not in candidates:
            candidates.append(cut)
        chosen = limit  # 兑底硬切（与原行为一致）
        for cand in candidates:
            if _fence_balanced(text[:cand]) and not _cuts_inside_table(text, cand):
                chosen = cand
                break
        chunks.append(text[:chosen])
        text = text[chosen:].lstrip("\n")
    return chunks




# ── v2.2.0 续卡切分（第 2 轮审计 #6 重写）────────────────────────────────────
# 与 cron/oneshot 的 _split_long_text 完全独立（既有 _fence_balanced 正则只认
# 串首围栏、只数反引号——按管理员决定保持原样不动，避免影响 cron 卡）。
# 续卡切分要求：① 围栏按 CommonMark 语义识别（``` 与 ~~~ 两种字符、开栏
# 长度 ≥3、闭栏须同字符且长度 ≥ 开栏、闭栏行除空白外无其他内容）；② 表格
# 按行识别（围栏外、连续表格行之间不切）；③ 切点只落在行首，head/rest 原样
# 保留分隔符（head + rest == 原文，逐字符无损）；④ 找不到安全切点即返回
# ("", text)，绝不退回围栏/表格内部的硬切——由调用方走保留原文的降级路径。
_RE_MD_FENCE_OPEN = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_RE_MD_TABLE_DELIM = re.compile(r"^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)+\|?\s*$")
_RE_MD_HEADING = re.compile(r"^ {0,3}#{1,6}(\s|$)")


def _md_line_flags(lines: list[str]) -> tuple[list[bool], list[bool]]:
    """逐行标注：(行后是否处于围栏内, 是否表格行)。围栏内的行不判表格。"""
    after_in_fence: list[bool] = []
    in_fence: list[bool] = []
    fence_char = ""
    fence_len = 0
    for ln in lines:
        inside = bool(fence_char)
        in_fence.append(inside)
        if not fence_char:
            m = _RE_MD_FENCE_OPEN.match(ln)
            # 反引号围栏的 info string 不得含反引号（CommonMark）
            if m and not (m.group(1)[0] == "`" and "`" in m.group(2)):
                fence_char = m.group(1)[0]
                fence_len = len(m.group(1))
        else:
            stripped = ln.strip()
            if (len(ln) - len(ln.lstrip(" ")) <= 3 and stripped
                    and set(stripped) == {fence_char} and len(stripped) >= fence_len):
                fence_char = ""
                fence_len = 0
        after_in_fence.append(bool(fence_char))
    table = [False] * len(lines)
    for i, ln in enumerate(lines):
        if in_fence[i] or not ln.strip():
            continue
        if _RE_MD_TABLE_DELIM.match(ln) and "-" in ln:
            table[i] = True
            # 表头行（分隔行的上一行，可无前导竖线）
            if i > 0 and not in_fence[i - 1] and "|" in lines[i - 1]:
                table[i - 1] = True
        elif ln.lstrip().startswith("|"):
            table[i] = True
    # 已识别表格之后紧邻的含竖线行（无前导竖线的数据行）同属表格
    for i in range(1, len(lines)):
        if (table[i - 1] and not table[i] and not in_fence[i]
                and lines[i].strip() and "|" in lines[i]):
            table[i] = True
    return after_in_fence, table


def _md_safe_cuts(text: str) -> list[tuple[int, int]]:
    """全部安全切点 ``[(pos, rank)]``（升序；head = text[:pos]）.

    pos 恒为某行行首（前一行的换行符之后）；rank：2 = 段落边界（前一行为
    空行）、1 = 标题行之前、0 = 普通换行。围栏内、表格两行之间的位置不入选。
    """
    lines = text.split("\n")
    after_in_fence, table = _md_line_flags(lines)
    cuts: list[tuple[int, int]] = []
    pos = 0
    for i in range(len(lines) - 1):
        pos += len(lines[i]) + 1
        if after_in_fence[i]:
            continue
        if table[i] and table[i + 1]:
            continue
        if not lines[i].strip():
            rank = 2
        elif _RE_MD_HEADING.match(lines[i + 1]):
            rank = 1
        else:
            rank = 0
        if 0 < pos < len(text):
            cuts.append((pos, rank))
    return cuts


def split_markdown_for_budget(text: str, max_bytes: int, measure) -> tuple[str, str]:
    """v2.2.0 续卡切分：返回 ``(head, rest)``，``head + rest == text``，``measure(head) <= max_bytes``.

    ``measure`` 由调用方给出（engine 传「卫生化视图的 JSON 字节数」——标题降级/
    表格降级会让视图比原文略长，按视图口径测量才不会超卡）。在全部安全切点
    （_md_safe_cuts）中二分出最远的达标切点，再在其 60% 位置以内优先选段落
    边界、其次标题行前。找不到非空且达标的安全首块（如单个超预算代码块/表格
    开头）时返回 ``("", text)``——调用方须走保留原文的降级路径。永不抛异常。
    """
    try:
        if not text:
            return "", ""
        if measure(text) <= max_bytes:
            return text, ""
        if max_bytes <= 0:
            return "", text
        cuts = [c for c in _md_safe_cuts(text) if text[: c[0]].strip()]
        lo, hi, best = 0, len(cuts) - 1, -1
        while lo <= hi:
            mid = (lo + hi) // 2
            if measure(text[: cuts[mid][0]]) <= max_bytes:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best < 0:
            return "", text
        floor = int(cuts[best][0] * 0.6)
        for want in (2, 1):
            for j in range(best, -1, -1):
                pos, rank = cuts[j]
                if pos < floor:
                    break
                if rank >= want and measure(text[:pos]) <= max_bytes:
                    return text[:pos], text[pos:]
        pos = cuts[best][0]
        return text[:pos], text[pos:]
    except Exception:  # noqa: BLE001 — 切分失败按「不可切」处理（调用方走降级）
        _logger.debug("split_markdown_for_budget failed", exc_info=True)
    return "", text


def open_fence_closer(text: str) -> str:
    """v2.2.0 第 2 轮：``text`` 结束于未闭合围栏内时返回补闭栏串（含前导换行），否则 ""."""
    try:
        lines = text.split("\n")
        after_in_fence, _table = _md_line_flags(lines)
        if not after_in_fence or not after_in_fence[-1]:
            return ""
        fence_char, fence_len = "", 0
        for ln in lines:  # 复算最后一个未闭合开栏的字符与长度
            if not fence_char:
                m = _RE_MD_FENCE_OPEN.match(ln)
                if m and not (m.group(1)[0] == "`" and "`" in m.group(2)):
                    fence_char, fence_len = m.group(1)[0], len(m.group(1))
            else:
                stripped = ln.strip()
                if (len(ln) - len(ln.lstrip(" ")) <= 3 and stripped
                        and set(stripped) == {fence_char} and len(stripped) >= fence_len):
                    fence_char, fence_len = "", 0
        return f"\n{fence_char * fence_len}" if fence_char else ""
    except Exception:  # noqa: BLE001
        return ""
