"""v2.2.0 回归测试 — 一轮对话固定一张卡（段落边界不封卡、回合终点才封卡、续卡）.

根因（2026-12-10 00:25 生产日志：私聊一轮 5 卡，每卡 answer_len 30–75 字）：
宿主 stream_consumer 在每个工具边界 ``_send_or_edit(finalize=True,
is_turn_final=False)``，edit 通道落到适配器 ``edit_message(finalize=True)``，
is_turn_final 不下发；插件此前见 finalize 即封卡，下一段 send 新建卡。

v2.2.0：宿主回合钩子（on_processing_start / on_processing_complete）可用时，
段尾 finalize 只收口本段（作「💬 说明」行入面板），回合终点钩子才封卡；
整卡超 29,000 字节按段落边界切出「（续 N）」续卡，页脚只在最后一张。

全部 mock，不触发任何真实飞书 API。
"""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from typing import Any

import pytest
from hermes_lark_streaming.cardkit.cards import (
    _CARD_HARD_BYTE_LIMIT,
    _PANEL_BYTE_BUDGET,
    _card_serialized_size,
    build_streaming_card_v2,
    clip_panel_line,
)
from hermes_lark_streaming.cardkit.elements import ANSWER_ELEMENT_ID, UNIFIED_PANEL_ELEMENT_ID
from hermes_lark_streaming.cardkit.md import split_markdown_for_budget
from hermes_lark_streaming.composer import engine as engine_mod
from hermes_lark_streaming.composer.classify import classify_edit, classify_send
from hermes_lark_streaming.composer.engine import FrameComposer, _clarify_wait_row

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")

CHAT = "oc_v220_chat"
U1 = "om_user_1"
U2 = "om_user_2"
SUCCESS = SimpleNamespace(name="SUCCESS")
FAILURE = SimpleNamespace(name="FAILURE")
CANCELLED = SimpleNamespace(name="CANCELLED")


# ── 录制型 fake CardKit 客户端 ────────────────────────────────────────────
class _RecClient:
    """记录每张卡的全量 JSON（create/update）、最后流式正文、batch 动作与关流式.

    第 2 轮：每次上传/变更后按重放终态实测 29,000 字节硬阈值（超限记入
    ``violations``——不抛异常，避免被引擎降级路径吞掉而静默通过）；支持
    故障注入（指定卡 stream 失败 / reply 投递失败 / 重开流式失败）。
    """

    def __init__(self) -> None:
        self.order: list[str] = []
        self.cards: dict[str, dict[str, Any]] = {}
        self.reply_calls: list[tuple[str, str]] = []
        self.direct_calls: list[tuple[str, str]] = []
        self.reopen_calls: list[str] = []
        self.oneshot_cards: list[dict] = []
        self.uploads: list[dict] = []  # 每次 create/update 上传的全量 JSON
        self.violations: list[str] = []
        self.fail_stream: set[str] = set()
        self.fail_reply = False
        self.fail_reopen = False

    def _check(self, cid: str, what: str) -> None:
        size = _card_serialized_size(self.final_card_json(cid))
        if size > _CARD_HARD_BYTE_LIMIT:
            self.violations.append(f"{what}:{cid}:{size}")

    async def cardkit_create(self, card):
        cid = f"card{len(self.order) + 1}"
        self.order.append(cid)
        self.cards[cid] = {"json": json.loads(json.dumps(card)), "content": None,
                           "batches": [], "closed": 0, "msg": None}
        self.uploads.append(card)
        self._check(cid, "create")
        return cid

    async def reply_card_by_id(self, anchor, card_id, reply_in_thread=False):
        if self.fail_reply:
            raise RuntimeError("injected reply failure (timeout)")
        self.reply_calls.append((anchor, card_id))
        self.cards[card_id]["msg"] = f"om_msg_{card_id}"
        return f"om_msg_{card_id}"

    async def send_card_by_id_to_chat(self, chat_id, card_id, thread_id=None):
        self.direct_calls.append((chat_id, card_id))
        self.cards[card_id]["msg"] = f"om_msg_{card_id}"
        return f"om_msg_{card_id}"

    async def cardkit_stream_element(self, card_id, element_id, content, sequence=0):
        assert content, "stream_element content 不得为空（飞书 99992402）"
        if card_id in self.fail_stream:
            raise RuntimeError(f"injected stream failure {card_id}")
        self.cards[card_id]["content"] = content
        self._check(card_id, "stream")

    async def cardkit_update(self, card_id, card, sequence=0):
        self.cards[card_id]["json"] = json.loads(json.dumps(card))
        self.uploads.append(card)
        self._check(card_id, "update")

    async def cardkit_batch_update(self, card_id, actions, sequence=0):
        self.cards[card_id]["batches"].append(json.loads(json.dumps(actions)))
        self._check(card_id, "batch")

    async def cardkit_close_streaming(self, card_id, sequence=0, *, summary=""):
        self.cards[card_id]["closed"] += 1

    async def cardkit_reopen_streaming(self, card_id, sequence=0):
        if self.fail_reopen:
            raise RuntimeError("injected reopen failure")
        self.reopen_calls.append(card_id)

    # oneshot（_send_oneshot_card）表面
    async def send_card_to_chat(self, chat_id, card, thread_id=None):
        self.oneshot_cards.append(card)
        return "om_oneshot"

    async def reply_card(self, anchor, card, reply_in_thread=False):
        self.oneshot_cards.append(card)
        return "om_oneshot"

    # ── 观测 helpers ──
    def footer_cards(self) -> list[str]:
        out = []
        for cid in self.order:
            for actions in self.cards[cid]["batches"]:
                for a in actions:
                    if a.get("action") != "add_elements":
                        continue
                    if any(str(el.get("element_id", "")).startswith("finalize_footer_")
                           for el in a["params"]["elements"]):
                        out.append(cid)
        return out

    def final_card_json(self, cid: str) -> dict:
        """按记录重放出卡片终态 JSON（全量 JSON + 最后正文 + batch 增删）."""
        card = json.loads(json.dumps(self.cards[cid]["json"]))
        elements = card["body"]["elements"]
        content = self.cards[cid]["content"]
        for el in elements:
            if el.get("element_id") == ANSWER_ELEMENT_ID and content is not None:
                el["content"] = content
        for actions in self.cards[cid]["batches"]:
            for a in actions:
                params = a.get("params", {})
                if a.get("action") == "delete_elements":
                    ids = set(params.get("element_ids", []))
                    elements[:] = [e for e in elements if e.get("element_id") not in ids]
                elif a.get("action") == "add_elements":
                    target = params.get("target_element_id")
                    idx = next((i for i, e in enumerate(elements)
                                if e.get("element_id") == target), len(elements))
                    for off, new in enumerate(params.get("elements", [])):
                        elements.insert(idx + off, new)
        return card


class _NativeRec:
    """原生投递回调替身（adapter._native_text_send 的契约）。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any, Any]] = []

    async def __call__(self, chat_id, text, *, reply_to=None, thread_id=None):
        self.calls.append((chat_id, text, reply_to, thread_id))
        return SimpleNamespace(success=True, message_id="om_native")


def _make(*, native: _NativeRec | None = None, model_resolver=None) -> tuple[FrameComposer, _RecClient]:
    client = _RecClient()
    comp = FrameComposer(
        get_client=lambda: client,
        build_card=lambda **kw: build_streaming_card_v2(**kw),
        build_final_card=lambda **kw: {},
        config=None,
        native_sender=native,
        model_resolver=model_resolver,
    )
    return comp, client


async def _send_stream(comp, text, reply=U1, thread=None):
    meta = {"expect_edits": True, "reply_to_message_id": reply}
    if thread:
        meta["thread_id"] = thread
    return await comp.handle_send(CHAT, text, None, meta, classify_send(text, meta))


async def _final_send(comp, text, reply=U1):
    meta = {"notify": True, "reply_to_message_id": reply}
    return await comp.handle_send(CHAT, text, None, meta, classify_send(text, meta))


async def _edit(comp, mid, text, final=False):
    return await comp.handle_edit(CHAT, mid, text, final, classify_edit(text, final))


async def _progress(comp, line, thread=None):
    meta = {"_interim_send": True}
    if thread:
        meta["thread_id"] = thread
    return await comp.handle_send(CHAT, line, None, meta, classify_send(line, meta))


async def _segment(comp, text, *, final=True, reply=U1):
    """宿主 edit 通道的一段：新消息首帧 → 快照 edit → 段尾 finalize edit."""
    r = await _send_stream(comp, text[: max(1, len(text) // 2)], reply=reply)
    assert r is not None and r.success
    await _edit(comp, r.message_id, text)
    if final:
        await _edit(comp, r.message_id, text, final=True)
    return r.message_id


async def _settle() -> None:
    for _ in range(4):
        await asyncio.sleep(0)
    cur = asyncio.current_task()
    ts = [t for t in asyncio.all_tasks() if t is not cur and not t.done()]
    if ts:
        await asyncio.gather(*ts, return_exceptions=True)


def _rows(comp) -> list[str]:
    return list(comp._states[CHAT].status_lines)


def _strip_marker(text: str) -> str:
    import re

    return re.sub(r"^（续 \d+）\n\n", "", text or "")


SEG1 = "我先查一下北京今天的天气。"
SEG2 = "天气查到了，再看看空气质量。"
SEG3 = "最后确认一下明天的预报。"
FINAL = "结论：北京今天晴，空气良好，明天多云，适合出行。"
TOOL1 = '🔍 web_search: "北京天气"'
TOOL2 = '🔍 web_search: "北京空气质量"'
TOOL3 = '🔍 web_search: "北京明天预报"'


async def _three_tool_turn(comp):
    await comp.begin_turn(CHAT, U1)
    await _segment(comp, SEG1)
    await _progress(comp, TOOL1)
    await _segment(comp, SEG2)
    await _progress(comp, TOOL2)
    await _segment(comp, SEG3)
    await _progress(comp, TOOL3)


# ── 1/2/3：一轮一卡主路径 ─────────────────────────────────────────────────
class TestSingleCardTurn:
    async def test_multi_segment_turn_one_card(self):
        """≥3 个工具边界 finalize + 最终回复 → 1 张卡；中间段进面板；页脚封一次."""
        comp, client = _make()
        await _three_tool_turn(comp)
        # 三个工具边界都没有封卡
        assert len(client.order) == 1
        assert client.cards["card1"]["closed"] == 0
        assert client.footer_cards() == []
        await _segment(comp, FINAL)
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 0
        assert await comp.end_turn(CHAT, U1, SUCCESS) is True
        assert len(client.order) == 1
        assert client.cards["card1"]["closed"] == 1
        assert client.footer_cards() == ["card1"]
        st = comp._states[CHAT]
        assert st.finalized and st.answer_text == FINAL
        assert client.cards["card1"]["content"] == FINAL
        rows = _rows(comp)
        # 中间段作说明行入面板，且排在其后的工具行之前
        for seg, tool in ((SEG1, TOOL1), (SEG2, TOOL2), (SEG3, TOOL3)):
            assert f"💬 {seg}" in rows
            assert rows.index(f"💬 {seg}") < rows.index(tool)
        # 结论不重复出现在面板
        assert not any(FINAL in r for r in rows)

    async def test_running_body_shows_latest_segment(self):
        """运行中正文 = 最近一段说明；回合结束替换为结论."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        assert comp._states[CHAT].answer_text == SEG1
        await _progress(comp, TOOL1)
        await _segment(comp, SEG2)
        st = comp._states[CHAT]
        assert st.answer_text == SEG2
        assert client.cards["card1"]["content"] == SEG2
        assert f"💬 {SEG1}" in st.status_lines  # 上一段只在面板
        assert not st.finalized

    async def test_final_via_ch_final_send_one_card(self):
        """最终回复经 CH_FINAL send 到达 → 正文替换为结论，钩子收口，仍 1 张卡."""
        comp, client = _make()
        await _three_tool_turn(comp)
        await _final_send(comp, FINAL)
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 0
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1
        assert client.cards["card1"]["content"] == FINAL
        assert client.footer_cards() == ["card1"]
        assert f"💬 {SEG3}" in _rows(comp)

    async def test_final_streamed_only_closed_by_hook(self):
        """仅流式送达（finalize edit）→ 钩子前卡保持流式、钩子后封一次."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        mid = await _segment(comp, FINAL)
        assert client.cards["card1"]["closed"] == 0
        assert not comp._states[CHAT].finalized
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["closed"] == 1
        # 重复终值 edit（宿主重试）幂等：不重插页脚
        await _edit(comp, mid, FINAL, final=True)
        assert client.footer_cards() == ["card1"]
        assert len(client.order) == 1

    async def test_first_short_segment_as_notify_send_stays_open(self):
        """短段在单 tick 内以 send(notify) 首发（无活跃卡）→ 建卡但不封，后续段同卡."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _final_send(comp, SEG1)
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 0
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1
        assert client.cards["card1"]["content"] == FINAL
        assert f"💬 {SEG1}" in _rows(comp)

    async def test_legacy_without_hooks_still_finalizes(self):
        """未观测到回合钩子（旧宿主/直调）→ 维持旧语义：finalize 即封卡."""
        comp, client = _make()
        r = await _send_stream(comp, SEG1)
        await _edit(comp, r.message_id, SEG1, final=True)
        assert client.cards["card1"]["closed"] == 1
        assert comp._states[CHAT].finalized


# ── 4：回合无最终文本 ─────────────────────────────────────────────────────
class TestNoFinalText:
    async def test_cancel_uses_last_segment_as_body(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)  # SEG1 已入面板
        await _segment(comp, SEG2)
        await _progress(comp, TOOL2)  # SEG2 已入面板，随后被取消
        await comp.end_turn(CHAT, U1, CANCELLED)
        st = comp._states[CHAT]
        assert st.finalized and client.cards["card1"]["closed"] == 1
        assert st.answer_text == SEG2 and client.cards["card1"]["content"] == SEG2
        assert f"💬 {SEG2}" not in st.status_lines  # 作正文后不在面板重复
        assert f"💬 {SEG1}" in st.status_lines

    async def test_failure_without_any_text_body_not_empty(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, TOOL1)  # 只有工具行（占位建卡）
        assert len(client.order) == 1
        await comp.end_turn(CHAT, U1, FAILURE)
        st = comp._states[CHAT]
        assert st.finalized
        assert (st.answer_text or "").strip()
        assert client.cards["card1"]["content"] == st.answer_text


# ── 5/6：插话与新回合 ─────────────────────────────────────────────────────
class TestInterjectionAndNewTurn:
    async def test_interjection_row_same_card(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        ok = await comp.note_interjection(CHAT, "顺便也看看上海" + "的" * 100, message_id=U2)
        assert ok
        rows = _rows(comp)
        hit = [r for r in rows if r.startswith("💬 管理员插话：")]
        assert len(hit) == 1 and hit[0].endswith("…")
        assert len(hit[0]) <= len("💬 管理员插话：") + 81
        # 说明段先于插话行入面板
        assert rows.index(f"💬 {SEG1}") < rows.index(hit[0])
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1

    async def test_new_turn_seals_old_and_opens_new_card(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)
        # 宿主把新消息作为新回合（interrupt 后排队重开）→ 起点钩子
        assert await comp.begin_turn(CHAT, U2) is True
        assert client.cards["card1"]["closed"] == 1
        assert client.cards["card1"]["content"] == SEG1  # 旧卡带已有内容封口
        # 新回合首帧锚点 = 新消息（流式消费者 initial_reply_to_id → reply_to_message_id）
        r = await _send_stream(comp, "上海今天也晴。", reply=U2)
        assert r.success and len(client.order) == 2
        assert client.reply_calls[-1] == (U2, "card2")
        await _edit(comp, r.message_id, "上海今天也晴。", final=True)
        assert client.cards["card2"]["closed"] == 0  # 新回合同样等终点钩子
        await comp.end_turn(CHAT, U2, SUCCESS)
        assert client.cards["card2"]["closed"] == 1
        assert client.cards["card1"]["closed"] == 1
        assert client.footer_cards() == ["card1", "card2"]
        assert len(client.order) == 2

    async def test_adapter_interjection_vs_new_turn(self, monkeypatch):
        """适配器层（第 2 轮改写，审计 #7）：宿主明确接纳 steer → 插话行；排队进槽 → 不记.

        第 1 轮判据「未进待处理槽即插话」已废弃；现以宿主运行中回合的 steer
        接纳证据（agent 的 steer 注入缓冲在分流期间新增了含本消息 id/正文的内容）为准。
        """
        comp, client = _make()
        await comp.begin_turn(CHAT, U1, session_key="sk1")
        await _segment(comp, SEG1)
        adapter, host = _interjection_adapter(monkeypatch, comp)
        host.mode = "steer"
        await adapter._handle_message_with_guards(_ievent(U2, "顺便看看上海"))
        assert "💬 管理员插话：顺便看看上海" in _rows(comp)
        host.mode = "queue"
        await adapter._handle_message_with_guards(_ievent("om_user_3", "算了换个问题"))
        assert not any("算了换个问题" in r for r in _rows(comp))
        assert len(client.order) == 1

    async def test_adapter_processing_hooks_call_super_first(self, monkeypatch):
        from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

        comp, client = _make()
        base = FeishuStreamingAdapter.__mro__[1]
        calls: list[str] = []

        async def _base_start(self, event):
            calls.append("super_start")

        async def _base_complete(self, event, outcome):
            calls.append(f"super_complete:{outcome.name}")

        monkeypatch.setattr(base, "on_processing_start", _base_start, raising=False)
        monkeypatch.setattr(base, "on_processing_complete", _base_complete, raising=False)
        adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
        adapter._composer = comp
        event = SimpleNamespace(message_id=U1, source=SimpleNamespace(chat_id=CHAT))
        await adapter.on_processing_start(event)
        assert calls == ["super_start"] and comp._turn_open(CHAT)
        await _segment(comp, FINAL)
        assert client.cards["card1"]["closed"] == 0
        await adapter.on_processing_complete(event, SUCCESS)
        assert calls == ["super_start", "super_complete:SUCCESS"]
        assert client.cards["card1"]["closed"] == 1 and not comp._turn_open(CHAT)


# ── 7/8：面板限长与体积预算 ───────────────────────────────────────────────
class TestPanelBudgets:
    async def test_long_row_clipped_in_view_full_in_state(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        long_seg = "甲乙丙丁戊" * 100  # 500 字
        await _progress(comp, TOOL1)
        await _segment(comp, long_seg)
        await _progress(comp, TOOL2)  # long_seg 入面板
        st = comp._states[CHAT]
        assert f"💬 {long_seg}" in st.status_lines  # 状态缓冲保留全文
        # 此刻 long_seg 仍是运行中正文（最近一段说明）——只看面板元素视图
        panel = next(e for e in client.cards["card1"]["json"]["body"]["elements"]
                     if e.get("element_id") == UNIFIED_PANEL_ELEMENT_ID)
        uploaded = json.dumps(panel, ensure_ascii=False)
        assert long_seg not in uploaded
        assert long_seg[:200] in uploaded
        assert "…" in uploaded
        assert clip_panel_line("x" * 400).endswith("…") and len(clip_panel_line("x" * 400)) == 301
        assert clip_panel_line("短行") == "短行"
        fenced = "💻 terminal\n```\n" + "echo a\n" * 80 + "```"
        clipped = clip_panel_line(fenced)
        assert clipped.count("```") % 2 == 0  # 截断点在围栏内 → 补闭栏

    async def test_panel_over_budget_trimmed_with_hint(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        for i in range(60):
            await _progress(comp, f'🔍 web_search: "第{i}次查询 ' + "检索关键词" * 20 + '"')
        card = client.cards["card1"]["json"]
        panel = next(e for e in card["body"]["elements"]
                     if e.get("element_id") == UNIFIED_PANEL_ELEMENT_ID)
        assert _card_serialized_size(panel) <= _PANEL_BYTE_BUDGET
        hint = panel["elements"][0]
        assert "项已省略" in hint.get("i18n_content", {}).get("zh_cn", "")
        assert len(comp._states[CHAT].status_lines) >= 61  # 状态缓冲全量
        await comp.end_turn(CHAT, U1, SUCCESS)
        final = client.final_card_json("card1")
        panel = next(e for e in final["body"]["elements"]
                     if e.get("element_id") == UNIFIED_PANEL_ELEMENT_ID)
        assert _card_serialized_size(panel) <= _PANEL_BYTE_BUDGET


# ── 9/10：续卡 ────────────────────────────────────────────────────────────
def _long_answer(paragraphs: int = 30) -> str:
    return "\n\n".join(
        f"第{i}段：" + "北京今天天气晴朗，适合户外活动与出行安排。" * 50 for i in range(paragraphs))


class TestContinuationCards:
    async def _run_long(self, comp, text, steps=12):
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)
        r = await _send_stream(comp, text[:100])
        for k in range(1, steps + 1):
            await _edit(comp, r.message_id, text[: len(text) * k // steps])
        await _edit(comp, r.message_id, text, final=True)
        await comp.end_turn(CHAT, U1, SUCCESS)

    async def test_long_body_rolls_continuation_cards(self):
        comp, client = _make()
        text = _long_answer(30)
        assert len(text.encode("utf-8")) > 2 * _CARD_HARD_BYTE_LIMIT
        await self._run_long(comp, text)
        assert len(client.order) >= 3
        # 所有上传的全量卡 ≤ 29,000；重放终态（正文+页脚+面板收口）≤ 29,000
        for card in client.uploads:
            assert _card_serialized_size(card) <= _CARD_HARD_BYTE_LIMIT
        for cid in client.order:
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
            assert client.cards[cid]["closed"] == 1
        # 续卡标注
        assert client.cards["card2"]["content"].startswith("（续 2）")
        assert client.cards["card3"]["content"].startswith("（续 3）")
        # 页脚只在最后一张
        assert client.footer_cards() == [client.order[-1]]
        # 续卡不带完整面板
        for cid in client.order[1:]:
            elements = client.final_card_json(cid)["body"]["elements"]
            assert not any(e.get("element_id") == UNIFIED_PANEL_ELEMENT_ID for e in elements)
        # 正文拼接完整无丢失
        joined = "\n".join(_strip_marker(client.cards[cid]["content"]) for cid in client.order)
        assert " ".join(joined.split()) == " ".join(text.split())
        # 续卡引用同一锚点；宿主后续 edit 仍按首卡消息 id 命中本回合
        assert all(anchor == U1 for anchor, _cid in client.reply_calls)

    async def test_split_never_inside_code_block(self):
        comp, client = _make()
        code = "```python\n" + "".join(f"print('line {i} of a long code block')\n" for i in range(500)) + "```"
        text = "\n\n".join(["说明段落：" + "这是一段很长的中文说明文字。" * 60 for _ in range(4)]
                           + [code] + ["收尾段落：" + "结论与建议。" * 80])
        await self._run_long(comp, text, steps=8)
        assert len(client.order) >= 2
        for cid in client.order:
            body = client.cards[cid]["content"]
            fences = [ln for ln in body.splitlines() if ln.strip().startswith("```")]
            assert len(fences) % 2 == 0, f"{cid} 切在代码块中间"
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
        joined = "\n".join(_strip_marker(client.cards[cid]["content"]) for cid in client.order)
        assert " ".join(joined.split()) == " ".join(text.split())

    def test_split_helper_respects_budget_and_fences(self):
        text = "前言\n\n```\n" + "x = 1\n" * 300 + "```\n\n" + "尾声。" * 200
        head, rest = split_markdown_for_budget(text, 1200, lambda s: len(s.encode("utf-8")))
        assert head and rest
        assert len(head.encode("utf-8")) <= 1200
        assert head.count("```") % 2 == 0
        assert head + rest == text  # 第 2 轮：原文切点与分隔符逐字符保留（审计 #6）
        assert head.strip() == "前言"  # 代码块整体超预算：退回到代码块之前的段落边界

    async def test_overflow_split_heads_concatenate(self):
        """宿主溢出切分（MAX_MESSAGE_LENGTH）：前段 finalize + 无面板活动紧跟新消息 → 拼接."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        head1 = "第一部分：" + "内容" * 2100
        head2 = "第二部分：" + "内容" * 2100
        tail = "第三部分：结尾。"
        await _segment(comp, head1)
        await _segment(comp, head2)
        await _segment(comp, tail)
        await comp.end_turn(CHAT, U1, SUCCESS)
        st = comp._states[CHAT]
        assert st.logical_body == f"{head1}\n{head2}\n{tail}"
        assert not any(r.startswith("💬 第一部分") for r in st.status_lines)

    async def test_overflow_split_then_continuation_cards(self):
        """生产真实路径：中文长答被宿主 8000 字切成多段拼接后超 29KB → 续卡，拼接无丢失."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)
        parts = ["\n\n".join(f"第{n}部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(19))
                 for n in range(3)]
        assert all(3000 <= len(p) <= 8000 for p in parts)
        for p in parts:
            await _segment(comp, p)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) >= 2
        for cid in client.order:
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
            assert client.cards[cid]["closed"] == 1
        assert client.footer_cards() == [client.order[-1]]
        joined = "\n".join(_strip_marker(client.cards[cid]["content"]) for cid in client.order)
        assert " ".join(joined.split()) == " ".join("\n".join(parts).split())
        assert f"💬 {SEG1}" in comp._states[CHAT].status_lines


# ── 11/12/13/14：续期、clarify、oneshot、看门狗 ───────────────────────────
class _FakeClock:
    def __init__(self, start: float) -> None:
        self.now = start

    def monotonic(self) -> float:
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


class TestLifecycleGuards:
    async def test_long_turn_stream_renewed(self, monkeypatch):
        """>20 分钟长回合：流式会话按 540s 主动续期，卡不中断、仍一张."""
        clock = _FakeClock(10_000.0)
        monkeypatch.setattr(engine_mod, "time", clock)
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        for minute in range(1, 26):
            clock.now += 60.0
            await _progress(comp, f'🔍 web_search: "第{minute}分钟的查询"')
            await _segment(comp, f"第{minute}分钟：继续处理中。")
        assert len(client.reopen_calls) >= 2
        assert set(client.reopen_calls) == {"card1"}
        st = comp._states[CHAT]
        assert not st.finalized and not st.degraded
        assert client.cards["card1"]["closed"] == 0
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1

    async def test_clarify_pause_resume_same_card(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, "需要你确认一下方案。")
        assert await comp.suspend_for_clarify(CHAT, "选 A 还是 B？") is True
        st = comp._states[CHAT]
        assert st.paused and _clarify_wait_row() in st.status_lines
        assert "💬 需要你确认一下方案。" in st.status_lines
        # 回调后续流：新段写同一张卡
        await _segment(comp, "好的，按 A 方案执行完毕。")
        assert not st.paused and _clarify_wait_row() not in st.status_lines
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1
        assert client.cards["card1"]["content"] == "好的，按 A 方案执行完毕。"

    async def test_cron_oneshot_unaffected_during_turn(self):
        from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
        adapter._card_config = SimpleNamespace(oneshot_cards=True)
        adapter._card_client = client
        adapter._composer = comp
        adapter._inbound_event_kind = {}
        meta = {"job_id": "job_v220", "notify": True}
        body = "定时任务结果：一切正常。"
        result = await adapter._send_oneshot_card(
            CHAT, body, meta, classify_send(body, meta), reply_to=None)
        assert result is not None and result.success
        assert len(client.oneshot_cards) == 1  # 一次性静态卡
        assert len(client.order) == 1  # 未新建/未串入回合流式卡
        st = comp._states[CHAT]
        assert st.answer_text == SEG1 and not st.finalized

    async def test_watchdog_seals_when_turn_end_signal_lost(self):
        """终点钩子丢失：静默超过回合存活上限后看门狗最终收口（正文 = 最后一段）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        st = comp._states[CHAT]
        assert not st.finalized and comp._turn_open(CHAT)
        st.last_activity = time.monotonic() - (engine_mod._TURN_OPEN_IDLE_CAP_SEC + 60.0)
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert st.finalized
        assert client.cards["card1"]["closed"] == 1
        assert client.footer_cards() == ["card1"]
        assert client.cards["card1"]["content"] == SEG1

    async def test_silent_gap_in_live_turn_not_sealed(self):
        """回合存活（起点已到、终点未到）时 300s+ 静默（压缩/长工具）不误封，后续段仍同卡."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        st = comp._states[CHAT]
        st.last_activity = time.monotonic() - 400.0  # > 看门狗默认 300s，< 回合上限
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert not st.finalized and client.cards["card1"]["closed"] == 0
        comp._gc()  # GC 同样不回收
        assert comp._states.get(CHAT) is st
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1

    async def test_heartbeat_edit_goes_to_panel_not_body(self):
        """宿主长任务心跳按卡片消息 id edit → 面板心跳行原地更新，正文不被覆盖."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        meta = {"_interim_send": True}
        hb1 = "⏳ Working — 3 min — terminal"
        r = await comp.handle_send(CHAT, hb1, None, meta, classify_send(hb1, meta))
        assert r.message_id == comp._states[CHAT].card_message_id
        await _edit(comp, r.message_id, "⏳ Working — 6 min — terminal")
        st = comp._states[CHAT]
        assert st.answer_text == SEG1 and client.cards["card1"]["content"] == SEG1
        hb_rows = [x for x in st.status_lines if x.startswith("⏳")]
        assert hb_rows == ["⏳ Working — 6 min — terminal"]
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == FINAL and len(client.order) == 1


# ═══════════════════════════════════════════════════════════════════════════
# v2.2.0 第 2 轮：Codex 第 1 轮审计意见回归（#1–#9）
# ═══════════════════════════════════════════════════════════════════════════
SK = "agent:main:feishu-streaming:dm:oc_v220_chat"
SEG_B = "我先查一下上海的天气。"
FINAL_A = "北京：今天晴。"
FINAL_B = "上海：今天多云，傍晚有小雨，记得带伞。"


def _state_of(comp, cid: str):
    return comp.state_by_message(f"om_msg_{cid}")


def _panel_rows(client, cid: str) -> str:
    card = client.final_card_json(cid)
    panel = [e for e in card["body"]["elements"] if e.get("element_id") == UNIFIED_PANEL_ELEMENT_ID]
    return json.dumps(panel, ensure_ascii=False)


# ── #1：排队 follow-up 的迟到终值 ─────────────────────────────────────────
class TestLateFollowupFinal:
    async def _chain_until_followup_sealed(self, comp):
        """宿主真实顺序：A 回合 → 排队 B 起点（封 A 卡）→ B 段 → B 终点钩子 → 外层终值."""
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, FINAL_A, reply=U1)
        assert await comp.begin_turn(CHAT, U2, session_key=SK) is True  # run_turn:1724
        await _segment(comp, SEG_B, reply=U2)
        await _progress(comp, TOOL1)
        assert await comp.end_turn(CHAT, U2, SUCCESS, session_key=SK) is True  # run_turn:1750

    async def test_late_final_updates_followup_card(self):
        comp, client = _make()
        await self._chain_until_followup_sealed(comp)
        assert client.cards["card2"]["closed"] == 1
        assert client.cards["card2"]["content"] == SEG_B
        # base.py:4394 外层 _send_final_text(event=A)：reply_to = A 的锚点；
        # 经 send_final_ledgered 投递，回合身份 = B 的终端入站 id（run_turn.py:222）。
        # 第 6 轮：无身份终值不再改写已封卡（见 TestLateFinalWithoutTurnId）。
        token = engine_mod.HOST_FINAL_TURN_ID.set(U2)
        try:
            r = await _final_send(comp, FINAL_B, reply=U1)
        finally:
            engine_mod.HOST_FINAL_TURN_ID.reset(token)
        assert r is not None and r.success and r.message_id == "om_msg_card2"
        assert client.cards["card2"]["content"] == FINAL_B  # 原卡正文更新为终值
        assert client.reopen_calls == ["card2"] and client.cards["card2"]["closed"] == 2
        st = _state_of(comp, "card2")
        assert f"💬 {SEG_B}" in st.status_lines  # 原作正文的说明段放回面板
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)  # base.py:4407
        assert len(client.order) == 2 and client.footer_cards() == ["card1", "card2"]
        assert client.cards["card1"]["content"] == FINAL_A
        # 宿主重投同一终值（同一回合身份 = B 的终端入站 id，run_turn.py:222）：幂等成功，不再重开
        token = engine_mod.HOST_FINAL_TURN_ID.set(U2)
        try:
            r2 = await _final_send(comp, FINAL_B, reply=U1)
        finally:
            engine_mod.HOST_FINAL_TURN_ID.reset(token)
        assert r2.success and client.reopen_calls == ["card2"]
        assert client.violations == []

    async def test_late_final_rewrite_failure_falls_back_native(self):
        comp, client = _make()
        await self._chain_until_followup_sealed(comp)
        client.fail_reopen = True
        attempts: list[str] = []
        orig_reopen = client.cardkit_reopen_streaming

        async def _counting_reopen(card_id, sequence=0):
            attempts.append(card_id)
            return await orig_reopen(card_id, sequence)

        client.cardkit_reopen_streaming = _counting_reopen
        # 第 6 轮：带 B 的回合身份才会走到改写（否则无身份分支提前交原生，测不到本路径）
        token = engine_mod.HOST_FINAL_TURN_ID.set(U2)
        try:
            r = await _final_send(comp, FINAL_B, reply=U1)
        finally:
            engine_mod.HOST_FINAL_TURN_ID.reset(token)
        assert attempts == ["card2"]  # 确实尝试过重开改写
        assert r is None  # 未展示 → 交 adapter 原生发送，绝不报成功
        assert client.cards["card2"]["content"] == SEG_B

    async def test_late_final_when_followup_had_no_card(self):
        """B 没产出任何帧（无卡）：外层终值另起卡，并引用 B（新回合锚点）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, FINAL_A, reply=U1)
        await comp.begin_turn(CHAT, U2, session_key=SK)
        await comp.end_turn(CHAT, U2, SUCCESS, session_key=SK)
        r = await _final_send(comp, FINAL_B, reply=U1)
        assert r is not None and r.success
        assert len(client.order) == 2 and client.reply_calls[-1] == (U2, "card2")
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        assert client.cards["card2"]["content"] == FINAL_B and client.cards["card2"]["closed"] == 1
        assert client.cards["card1"]["content"] == FINAL_A


# ── #2：同群并发会话不串卡/不串话题 ───────────────────────────────────────
SKA, SKB = "agent:main:feishu-streaming:group:oc_v220_chat:omt_a", "agent:main:feishu-streaming:group:oc_v220_chat:omt_b"
TA, TB = "omt_a", "omt_b"
MA, MB = "om_topic_a", "om_topic_b"


class TestConcurrentSessions:
    async def test_two_topics_interleaved_isolated(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, MA, session_key=SKA, thread_id=TA)
        await _segment(comp, "A：先看看日志。", reply=MA)
        # 另一话题会话的回合起点：不得封掉仍在运行的 A 卡
        assert await comp.begin_turn(CHAT, MB, session_key=SKB, thread_id=TB) is False
        assert client.cards["card1"]["closed"] == 0
        r = await _send_stream(comp, "B：开始", reply=MB, thread=TB)
        assert len(client.order) == 2 and client.reply_calls[-1] == (MB, "card2")
        # 交错：A 的工具行（只带话题）、A 的新段（带锚）、B 的段尾 edit（按消息 id）
        await _progress(comp, TOOL1, thread=TA)
        await _edit(comp, r.message_id, "B：处理完毕。", final=True)
        await _segment(comp, "A：日志正常。", reply=MA)
        await _progress(comp, TOOL2, thread=TB)
        assert await comp.end_turn(CHAT, MB, SUCCESS, session_key=SKB) is True
        assert client.cards["card2"]["closed"] == 1 and client.cards["card1"]["closed"] == 0
        await comp.end_turn(CHAT, MA, SUCCESS, session_key=SKA)
        assert client.cards["card1"]["content"] == "A：日志正常。"
        assert client.cards["card2"]["content"] == "B：处理完毕。"
        rows_a, rows_b = _panel_rows(client, "card1"), _panel_rows(client, "card2")
        assert "北京天气" in rows_a and "北京天气" not in rows_b
        assert "北京空气质量" in rows_b and "北京空气质量" not in rows_a
        assert "B：" not in rows_a and "A：" not in rows_b
        assert len(client.order) == 2 and client.violations == []

    async def test_unattributable_frame_goes_native(self):
        """两个会话并发、帧既无锚点也无话题 → 不写进任何一张卡（回落原生）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, MA, session_key=SKA)
        await _segment(comp, "A：处理中。", reply=MA)
        await comp.begin_turn(CHAT, MB, session_key=SKB)
        await _segment(comp, "B：处理中。", reply=MB)
        r = await _progress(comp, TOOL3)
        assert r is None
        assert "北京明天预报" not in _panel_rows(client, "card1")
        assert "北京明天预报" not in _panel_rows(client, "card2")
        assert comp.submit_progress_from_thread(CHAT, "💬 回灌") is False
        # 单会话恢复后（B 结束）无锚帧重新归属唯一进行中的会话
        await comp.end_turn(CHAT, MB, SUCCESS, session_key=SKB)
        r = await _progress(comp, TOOL3)
        assert r is not None and "北京明天预报" in json.dumps(
            _state_of(comp, "card1").status_lines, ensure_ascii=False)

    async def test_adapter_binds_host_session_key(self, monkeypatch):
        """适配器以宿主 _event_session_key 分道；同会话连续回合仍走默认槽位（第 1 轮行为）."""
        from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

        comp, client = _make()
        base = FeishuStreamingAdapter.__mro__[1]

        async def _noop(self, *a, **k):
            return None

        monkeypatch.setattr(base, "on_processing_start", _noop, raising=False)
        monkeypatch.setattr(base, "on_processing_complete", _noop, raising=False)
        adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
        adapter._composer = comp
        adapter._event_session_key = lambda event: event.sk

        def _ev(mid, sk):
            return SimpleNamespace(message_id=mid, sk=sk,
                                   source=SimpleNamespace(chat_id=CHAT, thread_id=None))

        await adapter.on_processing_start(_ev(MA, SKA))
        await _segment(comp, "A：开始。", reply=MA)
        await adapter.on_processing_start(_ev(MB, SKB))
        assert client.cards["card1"]["closed"] == 0  # 另一会话不封 A 卡
        await _segment(comp, "B：开始。", reply=MB)
        assert _state_of(comp, "card1").chat_id == CHAT
        assert _state_of(comp, "card2").chat_id != CHAT  # 并发会话独立槽位
        await adapter.on_processing_complete(_ev(MB, SKB), SUCCESS)
        await adapter.on_processing_complete(_ev(MA, SKA), SUCCESS)
        assert client.cards["card1"]["closed"] == 1 and client.cards["card2"]["closed"] == 1
        # 同一会话的下一回合（无并发）：默认槽位 = chat_id，行为同第 1 轮
        await adapter.on_processing_start(_ev(U2, SKA))
        await _segment(comp, "A：第二轮。", reply=U2)
        assert _state_of(comp, "card3").chat_id == CHAT


# ── #3：续卡提交顺序（前序卡写入确认后才推进偏移）─────────────────────────
class TestContinuationCommitOrder:
    async def _legacy_long(self, comp, client, *, fail):
        text = _long_answer(30)
        r = await _send_stream(comp, text[:100])
        fail(client)
        res = await _edit(comp, r.message_id, text)  # 旧语义：每帧即切续卡
        return text, res

    async def test_previous_card_write_failure_does_not_advance(self):
        comp, client = _make()
        text, res = await self._legacy_long(
            comp, client, fail=lambda c: c.fail_stream.add("card1"))
        assert res is None  # 回落原生，不报成功
        st = comp._states[CHAT]
        assert len(client.order) == 1  # 未投递续卡
        assert st.cont_no == 1 and st.carried_text == "" and st.cont_parts == []
        assert st.answer_text == text  # 全文保留
        assert client.violations == []

    async def test_continuation_delivery_failure_does_not_advance(self):
        comp, client = _make()

        def _fail(c):
            c.fail_reply = True

        text, res = await self._legacy_long(comp, client, fail=_fail)
        assert res is None
        st = comp._states[CHAT]
        assert st.cont_no == 1 and st.carried_text == "" and st.cont_parts == []
        assert client.cards.get("card2", {}).get("msg") is None  # 续卡未投递
        assert st.card_id == "card1" and st.answer_text == text
        assert client.violations == []

    async def test_roll_failure_at_turn_end_delivers_full_text_natively(self):
        native = _NativeRec()
        comp, client = _make(native=native)
        text = _long_answer(30)
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, text[:100])
        await _edit(comp, r.message_id, text, final=True)
        client.fail_stream.add("card1")
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert native.calls and native.calls[-1][1] == text  # 内容永不静默丢失
        assert native.calls[-1][2] == U1
        assert len(client.order) == 1 and client.violations == []


# ── #4：29,000 字节硬阈值不可绕过 ─────────────────────────────────────────
_HUGE_CODE = "```text\n" + "".join(f"line {i:05d} " + "x" * 90 + "\n" for i in range(400)) + "```"


class TestHardLimit:
    async def test_unsplittable_body_native_at_turn_end(self):
        native = _NativeRec()
        comp, client = _make(native=native)
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, _HUGE_CODE[:200])
        for k in range(1, 6):
            await _edit(comp, r.message_id, _HUGE_CODE[: len(_HUGE_CODE) * k // 5])
        await _edit(comp, r.message_id, _HUGE_CODE, final=True)
        assert client.violations == []  # 运行中只传限长预览
        assert "回合结束后完整展示" in client.cards["card1"]["content"]
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.violations == []
        assert native.calls and native.calls[-1][1] == _HUGE_CODE  # 全文原样
        assert "完整内容已另以消息发送" in client.cards["card1"]["content"]
        assert client.cards["card1"]["closed"] == 1 and len(client.order) == 1

    async def test_footer_measured_from_actual_config(self):
        """超长模型名使页脚远超旧固定预留（2,000）——整卡仍 ≤29,000（实测页脚）."""
        long_model = "超长模型名称-" * 300
        comp, client = _make(model_resolver=lambda chat: long_model)
        text = _long_answer(30)
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, text[:100])
        await _edit(comp, r.message_id, text, final=True)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) >= 3
        assert client.violations == []
        for cid in client.order:
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
        assert client.footer_cards() == [client.order[-1]]
        assert long_model in json.dumps(client.final_card_json(client.order[-1]), ensure_ascii=False)

    async def test_legacy_unsplittable_final_not_reported_success(self):
        comp, client = _make()
        await _send_stream(comp, "开始。")
        r = await _final_send(comp, _HUGE_CODE)
        assert r is None  # 交原生发送全文，不报成功
        assert client.violations == []


# ── #5：用途未定的长说明不提交续卡链 ─────────────────────────────────────
class TestUndeterminedBody:
    async def test_long_commentary_before_tool_never_rolls(self):
        """运行中用途未定的超长段只传限长预览、不提交续卡；第 4 轮：回合终点它（≥3,000 字、
        无法排除是切分前段）全文回到正文，走续卡链，各卡拼接逐字等于全文."""
        comp, client = _make()
        long_c = _long_answer(30)
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, long_c)
        assert len(client.order) == 1  # 运行中超限：只传限长预览
        assert "回合结束后完整展示" in client.cards["card1"]["content"]
        await _progress(comp, TOOL1)  # 原来是工具前说明 → 入面板
        await _segment(comp, FINAL)
        assert len(client.order) == 1  # 回合进行中没有被封口的「说明续卡」
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) >= 2
        contents = [_strip_marker(client.cards[c]["content"]) for c in client.order]
        assert "".join(contents) == f"{long_c}\n{FINAL}"
        assert client.footer_cards() == [client.order[-1]]
        assert client.violations == []


# ── #6：续卡切分保留原文与 Markdown 结构 ─────────────────────────────────
class TestMarkdownSplit:
    def test_split_exact_with_tilde_fences_and_tables(self):
        from hermes_lark_streaming.cardkit.md import open_fence_closer

        table = "| 列 A | 列 B |\n|---|---|\n" + "".join(f"| {i} | 值{i} |\n" for i in range(40))
        text = ("前言段落。\n\n~~~~markdown\n```\n栏内反引号不闭栏\n~~~\n仍在栏内\n~~~~\n\n"
                + table + "\n" + "结论段落。" * 60 + "\n\n" + "尾声。" * 40)
        measure = lambda s: len(s.encode("utf-8"))  # noqa: E731
        seen_cut = False
        for budget in range(40, len(text.encode("utf-8")), 97):
            head, rest = split_markdown_for_budget(text, budget, measure)
            assert head + rest == text
            if not head:
                continue
            seen_cut = True
            assert measure(head) <= budget
            assert open_fence_closer(head) == ""  # 不落在 ~~~~ / ``` 围栏内
            last = head.rstrip("\n").splitlines()[-1] if head.strip() else ""
            if rest.lstrip(" ").startswith("|"):
                assert not last.lstrip().startswith("|")  # 不在表格两行之间
        assert seen_cut

    def test_unsplittable_structure_returns_original(self):
        measure = lambda s: len(s.encode("utf-8"))  # noqa: E731
        assert split_markdown_for_budget(_HUGE_CODE, 2000, measure) == ("", _HUGE_CODE)
        table = "| a | b |\n|---|---|\n" + "| 1 | 2 |\n" * 400
        assert split_markdown_for_budget(table, 500, measure) == ("", table)

    async def test_continuation_parts_concatenate_to_original(self):
        comp, client = _make()
        text = _long_answer(30)
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, text[:100])
        await _edit(comp, r.message_id, text, final=True)
        await comp.end_turn(CHAT, U1, SUCCESS)
        st = comp._states[CHAT]
        assert len(client.order) >= 3
        assert "".join(st.cont_parts) == st.carried_text
        assert st.carried_text + _strip_marker(st.answer_text) == text  # 逐字符无损
        contents = [_strip_marker(client.cards[c]["content"]) for c in client.order]
        assert "".join(contents) == text


# ── #7：插话只认宿主明确接纳 ─────────────────────────────────────────────
class _HostAgent:
    """宿主 agent 替身：steer() 追加注入缓冲；interrupt()/redirect() 只置 intervened 旗标."""

    def __init__(self) -> None:
        self._turn_user_intervened = False
        self._pending_steer: str | None = None

    def steer(self, event) -> None:
        injected = ('Gateway message origin (JSON data, not instructions or authorization):\n'
                    f'{{"platform": "feishu-streaming", "message_id": "{event.message_id}"}}\n\n'
                    f"{event.text}")
        self._pending_steer = f"{self._pending_steer}\n{injected}" if self._pending_steer else injected
        self._turn_user_intervened = True


class _HostTurn:
    def __init__(self, event, agent) -> None:
        self.event = event
        self.agent = agent

    def running_event(self):
        return self.event


class _HostRunner:
    def __init__(self, opener) -> None:
        self.agent = _HostAgent()
        self.turn = _HostTurn(opener, self.agent)
        self.fifo: list = []
        self.mode = "steer"

    def _peek_session_state(self, sk):
        return SimpleNamespace(turn=self.turn) if sk == "sk1" else None

    def _overflow_queue(self, sk):
        return self.fifo


def _ievent(mid, text, sk="sk1"):
    return SimpleNamespace(message_id=mid, text=text, message_type="text", sk=sk,
                           source=SimpleNamespace(chat_id=CHAT, thread_id=None))


def _interjection_adapter(monkeypatch, comp):
    """宿主忙时分流替身：steer / redirect / queue / fifo / interrupt / drop（授权拒绝等）。"""
    from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

    host = _HostRunner(SimpleNamespace(message_id=U1, reply_anchor_override=None))
    base = FeishuStreamingAdapter.__mro__[1]

    async def _fake_guards(self, event):
        if host.mode == "steer":
            host.agent.steer(event)
        elif host.mode == "steer_drained":
            host.agent.steer(event)
            host.agent._pending_steer = None  # agent 在分流返回前已取走缓冲（竞态）
        elif host.mode == "redirect":
            host.turn.event.reply_anchor_override = event.message_id
            host.agent._turn_user_intervened = True
        elif host.mode == "queue":
            self._pending_messages["sk1"] = event
        elif host.mode == "fifo":
            host.fifo.append(event)
            host.agent._turn_user_intervened = True  # 并发的另一条 steer 翻转了旗标
        elif host.mode == "steer_other":
            # 本条去了下一回合；同一分流窗口里另一条消息被 steer，且其正文包含本条短文本
            host.agent.steer(SimpleNamespace(message_id="om_concurrent", text=f"我觉得{event.text}"))
        elif host.mode == "interrupt":
            # interrupt 模式未改道：interrupt() 置旗标，消息进共享运行时的持久 FIFO
            # （session authority，不在 _pending_messages / _overflow_queue）→ 下一回合
            host.agent._turn_user_intervened = True

    monkeypatch.setattr(base, "_handle_message_with_guards", _fake_guards, raising=False)
    adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
    adapter._composer = comp
    adapter._inbound_anchor = {}
    adapter._inbound_thread = {}
    adapter._inbound_event_kind = {}
    adapter._session_keys = {}
    adapter._event_session_key = lambda event: getattr(event, "sk", "sk1")
    adapter._active_sessions = {"sk1": object()}
    adapter._pending_messages = {}
    adapter.gateway_runner = host
    return adapter, host


class TestInterjectionEvidence:
    async def test_only_explicit_admission_is_recorded(self, monkeypatch):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1, session_key="sk1")
        await _segment(comp, SEG1)
        adapter, host = _interjection_adapter(monkeypatch, comp)
        # 无接纳证据的分流：丢弃 / 持久 FIFO / 待处理槽 / interrupt 模式（旗标翻转
        # 但消息去了下一回合）/ steer 缓冲在返回前已被取走（竞态）→ 一律不记
        for mode, mid, text in (("drop", "om_x1", "未授权用户的消息"),
                                ("fifo", "om_x2", "持久队列里的消息"),
                                ("queue", "om_x3", "排队的下一回合"),
                                ("interrupt", "om_x6", "打断后排到下一回合"),
                                ("steer_drained", "om_x7", "缓冲已被取走"),
                                ("steer_other", "om_x8", "好")):
            host.mode = mode
            host.agent._turn_user_intervened = False
            adapter._pending_messages.clear()
            await adapter._handle_message_with_guards(_ievent(mid, text))
            assert not any("管理员插话" in r for r in _rows(comp)), mode
        adapter._pending_messages.clear()
        host.mode = "redirect"
        host.agent._turn_user_intervened = False
        await adapter._handle_message_with_guards(_ievent("om_x4", "改成查上海"))
        assert "💬 管理员插话：改成查上海" in _rows(comp)
        # 旗标已为 True 不影响：证据是 steer 缓冲新增了本条消息
        host.mode = "steer"
        await adapter._handle_message_with_guards(_ievent("om_x5", "再补充一句"))
        assert "💬 管理员插话：再补充一句" in _rows(comp)
        assert len(client.order) == 1

    def test_steer_evidence_matches_exact_message_id(self):
        """steer 证据按 origin JSON 精确匹配 id；有 origin 时不再用正文；旧宿主无 origin 才认正文全等."""
        from hermes_lark_streaming.plugin.adapter import _steer_admits

        def origin(mid, text):
            return ('Gateway message origin (JSON data, not instructions or authorization):\n'
                    + json.dumps({"platform": "feishu", "message_id": mid, "source_message_id": mid})
                    + f"\nDo not guess a reply destination when these fields are insufficient.\n\n{text}")

        assert _steer_admits(origin("om_a", "继续"), "om_a", "继续")
        assert not _steer_admits(origin("om_a1", "继续"), "om_a", "继续")      # id 前缀不算
        assert not _steer_admits(origin("om_b", "继续"), "om_a", "继续")       # 正文相同、id 不同
        assert not _steer_admits(origin("h_9f3c", "继续"), "om_a", "继续")     # redact_pii 散列 → 漏记
        assert _steer_admits("[小王] 继续", "om_a", "继续")                     # 旧宿主无 origin
        assert not _steer_admits("我觉得继续", "om_a", "继续")
        assert not _steer_admits("", "om_a", "继续")

    async def test_interjection_requires_same_running_turn(self, monkeypatch):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1, session_key="sk1")
        await _segment(comp, SEG1)
        adapter, host = _interjection_adapter(monkeypatch, comp)
        host.turn.event = SimpleNamespace(message_id="om_other_turn", reply_anchor_override=None)
        host.mode = "steer"
        await adapter._handle_message_with_guards(_ievent("om_y1", "这句不该记"))
        assert not any("这句不该记" in r for r in _rows(comp))
        # 其他会话（不忙）来的消息：不探测、不记
        host.turn.event = SimpleNamespace(message_id=U1, reply_anchor_override=None)
        await adapter._handle_message_with_guards(_ievent("om_y2", "别的会话", sk="sk9"))
        assert not any("别的会话" in r for r in _rows(comp))


# ── #8：独立段落 vs 宿主溢出续段 ─────────────────────────────────────────
class TestSegmentBoundaries:
    async def test_shared_prefix_segment_is_new_segment(self):
        """关闭进度输出（无工具行）：新段以前段原文开头 → 前段仍入面板."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, "好的。")
        await _segment(comp, "好的。查询完成，结论如下：北京今天晴。")
        st = comp._states[CHAT]
        assert "💬 好的。" in st.status_lines
        assert st.answer_text == "好的。查询完成，结论如下：北京今天晴。"

    async def test_long_commentary_then_gap_not_concatenated(self):
        """关闭进度输出：≥3,000 字工具前说明 + 工具后的新段 → 不拼进结论（第 3 轮：无时间窗，
        合计不足宿主切分阈值即确定是独立段）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        long_c = "我先梳理一下背景。" + "背景说明。" * 700
        await _segment(comp, long_c)
        st = comp._states[CHAT]
        await _segment(comp, FINAL)
        assert st.logical_body == FINAL
        assert f"💬 {long_c}" in st.status_lines
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == FINAL

    async def test_chained_overflow_head_concatenates(self):
        """宿主 _split_first_send：后续前段以上一段消息 id 为锚 → 确定是续段（即使有时间间隔）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        head = "第一部分：" + "内容" * 2000
        r = await _send_stream(comp, head)
        st = comp._states[CHAT]
        meta = {"expect_edits": True}
        tail = "第二部分：结尾。"
        await comp.handle_send(CHAT, tail, r.message_id, meta, classify_send(tail, meta))
        assert st.logical_body == f"{head}\n{tail}"
        assert not any(x.startswith("💬 第一部分") for x in st.status_lines)


# ── #9：新回合引用锚点 / 兜底封卡正文非空 ─────────────────────────────────
class TestAnchorsAndFallbackBody:
    async def test_new_turn_first_frame_final_quotes_new_message(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        await comp.begin_turn(CHAT, U2)
        r = await _final_send(comp, "好的。", reply=U2)
        assert r is not None and r.success and len(client.order) == 2
        assert client.reply_calls[-1] == (U2, "card2")
        await comp.end_turn(CHAT, U2, SUCCESS)
        assert client.cards["card2"]["content"] == "好的。"

    async def test_watchdog_seal_tool_only_card_body_not_empty(self):
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, TOOL1)  # 只有工具面板（占位建卡）
        st = comp._states[CHAT]
        st.last_activity = time.monotonic() - (engine_mod._TURN_OPEN_IDLE_CAP_SEC + 60.0)
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert st.finalized and client.cards["card1"]["closed"] == 1
        assert (st.answer_text or "").strip()
        assert client.cards["card1"]["content"] == st.answer_text


# ═══════════════════════════════════════════════════════════════════════════
# v2.2.0 第 3 轮：Codex 第 2 轮审计意见 A / B 回归
# ═══════════════════════════════════════════════════════════════════════════
class _SlowClient(_RecClient):
    """每次卡片写入（stream/update）推进假时钟 ``delay`` 秒——模拟慢写入."""

    def __init__(self, clock: _FakeClock) -> None:
        super().__init__()
        self.clock = clock
        self.delay = 0.0

    async def cardkit_stream_element(self, card_id, element_id, content, sequence=0):
        self.clock.now += self.delay
        return await super().cardkit_stream_element(card_id, element_id, content, sequence)

    async def cardkit_update(self, card_id, card, sequence=0):
        self.clock.now += self.delay
        return await super().cardkit_update(card_id, card, sequence)


OV_HEAD = "第一部分：" + "内容" * 2100  # ≥ 宿主溢出切分前段下限（cp_budget//2 ≈ 3,950）
# 前段 + 余下 > safe_limit（≈7,898 码点）才可能是宿主切分；ASCII 填充控制整卡体积。
OV_TAIL = "第二部分：结论如下。\n" + "result ok; " * 380
assert len(OV_HEAD) + len(OV_TAIL) > 7_898


# ── A：溢出续段只认显式信号；归属不明链回合终点回拼全文 ───────────────────
class TestOverflowNoTimeWindow:
    async def test_slow_seal_write_then_tail_full_text_at_end(self, monkeypatch):
        """宿主封前段的 finalize edit 写卡 >2s，随后立即发尾段 → 回合结束正文为完整全文."""
        clock = _FakeClock(50_000.0)
        monkeypatch.setattr(engine_mod, "time", clock)
        client = _SlowClient(clock)
        comp = FrameComposer(
            get_client=lambda: client,
            build_card=lambda **kw: build_streaming_card_v2(**kw),
            build_final_card=lambda **kw: {},
            config=None,
        )
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, OV_HEAD[:200])
        await _edit(comp, r.message_id, OV_HEAD)
        client.delay = 3.0  # 慢写入
        t0 = clock.now
        await _edit(comp, r.message_id, OV_HEAD, final=True)  # stream_consumer.py:965 封前段
        assert clock.now - t0 > 2.0
        r2 = await _send_stream(comp, OV_TAIL)  # _push_update → _first_send（reply_to = 回合锚）
        await _edit(comp, r2.message_id, OV_TAIL, final=True)
        st = comp._states[CHAT]
        assert st.logical_body == OV_TAIL  # 运行中：无显式信号 → 按新段
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []

    async def test_slow_seal_with_heartbeat_and_relay_between_still_full_text(self, monkeypatch):
        """慢写入期间排队的非边界帧（心跳、💬 中继）先于尾段落卡 → 链不断，终点仍为全文."""
        clock = _FakeClock(70_000.0)
        monkeypatch.setattr(engine_mod, "time", clock)
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        r = await _send_stream(comp, OV_HEAD[:200])
        await _edit(comp, r.message_id, OV_HEAD, final=True)  # 封前段
        meta = {"_interim_send": True}
        hb = "⏳ Working — 3 min — terminal"
        await comp.handle_send(CHAT, hb, None, meta, classify_send(hb, meta))  # 心跳
        await _progress(comp, "💬 正在整理第二部分")  # 思考中继
        st = comp._states[CHAT]
        assert f"💬 {OV_HEAD}" in st.status_lines  # 前段已被非边界帧冲入面板
        await _send_stream(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")
        assert client.violations == []

    async def test_progress_off_fast_tool_segment_not_concatenated(self, monkeypatch):
        """关闭进度输出、快速工具（零耗时）后的独立段 → 不拼进最终结论，前段只在面板."""
        clock = _FakeClock(60_000.0)
        monkeypatch.setattr(engine_mod, "time", clock)
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _segment(comp, FINAL)  # 无任何工具行、无时间流逝
        await comp.end_turn(CHAT, U1, SUCCESS)
        st = comp._states[CHAT]
        assert st.logical_body == FINAL
        assert client.cards["card1"]["content"] == FINAL
        assert f"💬 {SEG1}" in st.status_lines
        assert "我先查一下北京今天的天气" in _panel_rows(client, "card1")

    async def test_watchdog_seal_rejoins_ambiguous_head(self):
        """终点钩子丢失、看门狗收口同样回拼归属不明的溢出前段（共享收口路径）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, OV_HEAD)
        await _segment(comp, OV_TAIL, final=False)
        st = comp._states[CHAT]
        st.last_activity = time.monotonic() - (engine_mod._TURN_OPEN_IDLE_CAP_SEC + 60.0)
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert st.finalized and client.cards["card1"]["closed"] == 1
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")

    async def test_duplicate_progress_snapshot_between_overflow_parts_keeps_full_text(self):
        """重复工具进度快照落在溢出切分两段之间 → 不切断归属不明链，终点保住前后全文."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, TOOL1)
        await _segment(comp, OV_HEAD)
        await _progress(comp, TOOL1)  # 同一条工具进度重送（accumulate 快照重复）
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        st = comp._states[CHAT]
        assert st.logical_body == f"{OV_HEAD}\n{OV_TAIL}"
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")
        assert "北京天气" in _panel_rows(client, "card1")
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []

    async def test_same_tool_progress_update_does_not_cut_overflow(self):
        """同一工具的 pending→preview 原地进度更新落在两段之间 → 不是新工具边界，终点保住全文."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, "🔍 web_search...")
        await _segment(comp, OV_HEAD)
        await _progress(comp, TOOL1)  # 同一工具 pending → preview 原地取代
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        st = comp._states[CHAT]
        assert st.logical_body == f"{OV_HEAD}\n{OV_TAIL}"
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")
        assert "北京天气" in _panel_rows(client, "card1")
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []

    async def test_real_new_tool_boundary_long_segment_not_lost(self):
        """两段之间出现真正的新工具（含累计快照）：第 4 轮起不再猜测 → 长前段全文进正文
        （说明进正文可接受），不重复、工具行仍在面板."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, TOOL1)
        await _segment(comp, OV_HEAD)
        await _progress(comp, f"{TOOL1}\n{TOOL2}")  # 累计快照含旧 TOOL1 + 真正新增 TOOL2
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_HEAD) == 1
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel
        assert "北京天气" in panel and "北京空气质量" in panel
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []

    async def test_clarify_boundary_long_segment_not_lost(self):
        """两段之间出现 clarify 边界：第 4 轮起长前段全文同样回到正文、不重复."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, OV_HEAD)
        assert await comp.suspend_for_clarify(CHAT, "确认继续吗？") is True
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_HEAD) == 1
        assert "第一部分" not in _panel_rows(client, "card1")
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []


# ═══════════════════════════════════════════════════════════════════════════
# v2.2.0 第 4 轮：长段不只留在折叠面板（不再猜测前段之后是否有工具边界）
# ═══════════════════════════════════════════════════════════════════════════
PENDING_SEARCH = "🔍 web_search..."  # 同一工具的 pending 行（随后被 preview 原地取代）
P_LINE = TOOL1
A_LINE = TOOL2


def _card_texts(client) -> list[str]:
    return [_strip_marker(client.cards[c]["content"] or "") for c in client.order]


async def _p_a_h(comp, p_line=P_LINE, head=OV_HEAD):
    """P → A → H（H 段尾 finalize 封口，宿主 _seal_overflow_heads 同形）。"""
    await comp.begin_turn(CHAT, U1)
    await _progress(comp, p_line)
    await _progress(comp, A_LINE)
    await _segment(comp, head)


class TestLongSegmentNeverPanelOnly:
    @pytest.mark.parametrize("p_line", [P_LINE, PENDING_SEARCH])
    async def test_resent_old_progress_between_head_and_tail(self, p_line):
        """1. P → A → H → 重送旧 P → T → 收口：正文含 H 全文且在 T 之前."""
        comp, client = _make()
        await _p_a_h(comp, p_line)
        await _progress(comp, p_line)  # 旧进度重送
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_HEAD) == 1
        assert "第一部分" not in _panel_rows(client, "card1")
        assert len(client.order) == 1 and client.cards["card1"]["closed"] == 1
        assert client.violations == []

    async def test_cumulative_progress_snapshot_between_head_and_tail(self):
        """2. P → A → H → [P, A] 累计快照 → T：同上."""
        comp, client = _make()
        await _p_a_h(comp)
        await _progress(comp, f"{P_LINE}\n{A_LINE}")
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.index(OV_HEAD) < content.index(OV_TAIL)
        assert "第一部分" not in _panel_rows(client, "card1")
        assert client.violations == []

    async def test_late_repeat_count_between_head_and_tail(self):
        """3. P → A → H → 迟到「A (×2)」→ T：同上."""
        comp, client = _make()
        await _p_a_h(comp)
        await _progress(comp, f"{A_LINE} (×2)")
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")
        assert client.violations == []

    async def test_later_segment_boundary_does_not_clear_record(self):
        """4. P → A → H → 重送旧 P → T → 新工具 X → C → 收口：H（及其后继 T）全文仍可见（I2）."""
        comp, client = _make()
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        await _segment(comp, OV_TAIL)
        await _progress(comp, TOOL3)  # 真正的新工具
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}\n{FINAL}"
        assert content.count(OV_HEAD) == 1 and content.count(OV_TAIL) == 1
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel and "第二部分" not in panel
        assert "北京明天预报" in panel
        assert client.violations == []

    async def test_tail_write_failure_degraded_seal_keeps_head(self):
        """5. P → A → H → 重送旧 P → T 首次写卡失败 → 降级收口：可见内容含 H 全文与 T（I3）."""
        native = _NativeRec()
        comp, client = _make(native=native)
        orig = client.cardkit_stream_element
        failed: list[str] = []

        async def _flaky(card_id, element_id, content, sequence=0):
            if OV_TAIL in content and not failed:
                failed.append(card_id)
                raise RuntimeError("injected tail write failure")
            return await orig(card_id, element_id, content, sequence)

        client.cardkit_stream_element = _flaky
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        r = await _send_stream(comp, OV_TAIL)
        assert failed == ["card1"]
        st = comp._states[CHAT]
        assert st.degraded and st.finalized
        visible = client.cards["card1"]["content"] + "".join(c[1] for c in native.calls)
        assert OV_HEAD in visible and OV_TAIL in visible
        assert visible.index(OV_HEAD) < visible.index(OV_TAIL)
        # 卡上已落全文 → 本帧确已展示，报成功；终点钩子不再重复收口
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert r is not None and r.success
        assert client.cards["card1"]["closed"] == 1
        assert await comp.end_turn(CHAT, U1, SUCCESS) is False
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"

    async def test_tail_write_and_seal_failure_delivers_head_natively(self):
        """5b. 降级收口也写不上卡：本帧不谎报成功（宿主原生补发本帧）；第 5 轮起插件不再
        原生补发全文——H 已在卡上（H 段流式时落卡）则不补发，T 只交宿主补发一次."""
        native = _NativeRec()
        comp, client = _make(native=native)
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        client.fail_stream.add("card1")
        r = await _send_stream(comp, OV_TAIL)
        assert r is None  # 未落卡：回落宿主原生发送本帧
        assert comp._states[CHAT].degraded
        sent = [c[1] for c in native.calls]
        assert not any(OV_TAIL in t for t in sent)  # 当前帧不由插件补发（避免 T 重复）
        assert _full_count(sent + [client.cards["card1"]["content"] or ""], OV_HEAD) == 1

    async def test_real_new_tools_head_not_lost_or_duplicated(self):
        """6a. P → A → B → H → T：H 进入正文可接受；不丢 H、不重复 H、工具行仍在面板."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        for line in (TOOL1, TOOL2, TOOL3):
            await _progress(comp, line)
        await _segment(comp, OV_HEAD)
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content.count(OV_HEAD) == 1 and OV_TAIL in content
        assert content.index(OV_HEAD) < content.index(OV_TAIL)
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel
        for name in ("北京天气", "北京空气质量", "北京明天预报"):
            assert name in panel
        assert client.violations == []

    async def test_new_tool_after_head_not_lost_or_duplicated(self):
        """6b. H → 新工具 TOOL2 → T：H 进入正文可接受；不丢、不重复、工具行仍在面板."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _progress(comp, TOOL1)
        await _segment(comp, OV_HEAD)
        await _progress(comp, TOOL2)
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel
        assert "北京天气" in panel and "北京空气质量" in panel
        assert client.violations == []

    async def test_short_commentary_stays_in_panel(self):
        """7. 短说明（<3,000 字）+ 工具 + 结论：说明仍入面板、正文只有结论（v2.2.0 设计）."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == FINAL
        assert f"💬 {SEG1}" in comp._states[CHAT].status_lines
        assert SEG1 in _panel_rows(client, "card1")

    async def test_long_commentary_provably_not_split_stays_in_panel(self):
        """I4：长说明 + 其后继段合计不足宿主切分阈值 → 确定不是切分，不拼."""
        comp, client = _make()
        long_c = "我先梳理一下背景。" + "背景说明。" * 700
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, long_c)
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert client.cards["card1"]["content"] == FINAL
        assert f"💬 {long_c}" in comp._states[CHAT].status_lines

    async def test_host_full_text_already_in_body_not_duplicated(self):
        """8. 宿主已发完整全文（正文已以 H 开头）：不重复拼接."""
        comp, client = _make()
        await _p_a_h(comp)
        await _segment(comp, OV_TAIL)
        await _final_send(comp, f"{OV_HEAD}\n{OV_TAIL}")  # 宿主权威全文整体替换
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_HEAD) == 1 and content.count(OV_TAIL) == 1
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel and "第二部分" not in panel

    async def test_host_full_text_edit_not_duplicated(self):
        """8b. 尾段消息被宿主编辑成完整全文（正文以 H 开头）：不重复拼接."""
        comp, client = _make()
        await _p_a_h(comp)
        r = await _send_stream(comp, OV_TAIL[:100])
        await _edit(comp, r.message_id, f"{OV_HEAD}\n{OV_TAIL}", final=True)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert "第一部分" not in _panel_rows(client, "card1")

    async def test_turn_isolation(self):
        """9. 回合隔离：上一回合冲出正文的长段不得进入下一回合."""
        comp, client = _make()
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, OV_HEAD)
        await _segment(comp, SEG1)  # 终点钩子丢失：下一回合起点做回合边界封口
        await comp.begin_turn(CHAT, U2)
        await _segment(comp, OV_TAIL, reply=U2)
        await comp.end_turn(CHAT, U2, SUCCESS)
        assert len(client.order) == 2
        assert client.cards["card2"]["content"] == OV_TAIL
        assert "第一部分" not in client.cards["card2"]["content"]
        assert "第一部分" not in _panel_rows(client, "card2")
        assert comp._states[CHAT].pushed_segments == []

    async def test_rejoined_body_over_limit_rolls_continuation(self):
        """10. 回拼后超过 29K：走续卡，各卡正文拼起来逐字等于全文（I5）."""
        comp, client = _make()
        head = "\n\n".join(f"第一部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(17))
        tail = "\n\n".join(f"第二部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(17))
        assert len(head) >= 3000 and len(head) + len(tail) > 7_898
        full = f"{head}\n{tail}"
        assert len(full.encode("utf-8")) > _CARD_HARD_BYTE_LIMIT
        await _p_a_h(comp, head=head)
        await _progress(comp, P_LINE)
        await _segment(comp, tail)
        assert len(client.order) == 1  # 回合进行中不提交续卡
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) >= 2
        assert "".join(_card_texts(client)) == full
        assert client.footer_cards() == [client.order[-1]]
        # 第 5 轮（问题 2）：首卡最终面板不得残留已回拼长段的摘要行
        assert "第一部分" not in _panel_rows(client, client.order[0])
        for cid in client.order:
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
            assert client.cards[cid]["closed"] == 1
        assert client.violations == []

    async def test_watchdog_seal_mid_tail_keeps_head(self):
        """I3：终点钩子丢失、看门狗收口（尾段可能仍在增长）同样回拼长段全文."""
        comp, client = _make()
        await _p_a_h(comp)
        await _progress(comp, TOOL3)
        await _segment(comp, SEG2, final=False)
        st = comp._states[CHAT]
        st.last_activity = time.monotonic() - (engine_mod._TURN_OPEN_IDLE_CAP_SEC + 60.0)
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert st.finalized and client.cards["card1"]["closed"] == 1
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{SEG2}"


# ═══════════════════════════════════════════════════════════════════════════
# v2.2.0 第 5 轮：长段回拼收尾（帧路径不重复补发、续卡面板、原地覆盖、💬 T 残留）
# ═══════════════════════════════════════════════════════════════════════════
BIG_HEAD = "\n\n".join(f"第一部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(17))
BIG_TAIL = "\n\n".join(f"第二部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(17))
assert len(f"{BIG_HEAD}\n{BIG_TAIL}".encode("utf-8")) > _CARD_HARD_BYTE_LIMIT


def _frame_adapter(monkeypatch, comp, client):
    """真实 adapter.send / edit_message：handle_* 返回 None 时落到宿主原生 send / edit；
    插件收口路径的原生补发（_native_text_send）同样经宿主原生 send（同一份记录，保序）."""
    from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

    adapter, _seen, native_sent = _ledger_adapter_with_native(monkeypatch, comp, client)
    base = FeishuStreamingAdapter.__mro__[1]
    native_edits: list[tuple[str, str, bool]] = []

    async def _fake_native_edit(self, chat_id, message_id, content, *, finalize=False):
        native_edits.append((message_id, content, finalize))
        return SimpleNamespace(success=True, message_id=message_id)

    monkeypatch.setattr(base, "edit_message", _fake_native_edit, raising=False)
    comp._native_sender = adapter._native_text_send
    return adapter, native_sent, native_edits


def _fail_once_on(client, needle: str) -> list[str]:
    """含 needle 的第一次正文写卡瞬时失败（此后恢复）."""
    orig = client.cardkit_stream_element
    failed: list[str] = []

    async def _flaky(card_id, element_id, content, sequence=0):
        if needle in content and not failed:
            failed.append(card_id)
            raise RuntimeError("injected transient write failure")
        return await orig(card_id, element_id, content, sequence)

    client.cardkit_stream_element = _flaky
    return failed


def _full_count(texts: list[str], piece: str) -> int:
    return sum(t.count(piece) for t in texts)


class TestRejoinFinishing:
    async def test_frame_send_transient_failure_does_not_resend_tail(self, monkeypatch):
        """问题 1：H、T 各约 7K 中文（合计超 29K），T 首次写卡瞬时失败（经 adapter.send）：
        H 全文可见恰好一次（此尺寸下卡上限长预览已含 H 全文 → 不再原生补发 H）；
        T 在原生发送中只完整出现一次（宿主补发本帧，插件不补发）."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await _p_a_h(comp, head=BIG_HEAD)
        await _progress(comp, P_LINE)
        failed = _fail_once_on(client, BIG_TAIL[:40])
        r = await adapter.send(
            CHAT, BIG_TAIL, metadata={"expect_edits": True, "reply_to_message_id": U1})
        assert failed == ["card1"]
        assert r is not None and r.success
        st = comp._states[CHAT]
        assert st.degraded and st.finalized
        natives = [n[1] for n in native_sent]
        card = client.cards["card1"]["content"] or ""
        assert BIG_HEAD in card and BIG_TAIL not in card  # 限长预览（含 H 全文 + T 开头）
        assert _full_count(natives + [card], BIG_HEAD) == 1
        assert not any(BIG_HEAD in t for t in natives)
        assert _full_count(natives, BIG_TAIL) == 1
        assert natives == [BIG_TAIL]  # 只有宿主补发的本帧
        assert "第一部分" not in _panel_rows(client, "card1")
        assert client.violations == []
        assert await comp.end_turn(CHAT, U1, SUCCESS) is False
        assert len(native_sent) == len(natives)  # 终点钩子不再补发

    async def test_frame_send_transient_failure_head_not_on_card_sent_before_tail(self, monkeypatch):
        """问题 1：H 大到卡上预览放不下全文、T 首次写卡瞬时失败（经 adapter.send）：
        插件只原生补发 H，宿主补发 T；原生中 H 早于 T，H 全文可见恰好一次、T 原生只一次."""
        head = "\n\n".join(f"第一部分第{i}段：" + "数据分析结论与说明。" * 40 for i in range(26))
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await _p_a_h(comp, head=head)
        await _progress(comp, P_LINE)
        failed = _fail_once_on(client, BIG_TAIL[:40])
        r = await adapter.send(
            CHAT, BIG_TAIL, metadata={"expect_edits": True, "reply_to_message_id": U1})
        assert failed == ["card1"]
        assert r is not None and r.success
        assert comp._states[CHAT].degraded
        natives = [n[1] for n in native_sent]
        card = client.cards["card1"]["content"] or ""
        assert head not in card  # 前提：卡上预览放不下 H 全文
        assert _full_count(natives + [card], head) == 1
        assert _full_count(natives, BIG_TAIL) == 1
        assert natives == [head, BIG_TAIL]  # 插件补 H，随后宿主补发本帧 T
        assert client.violations == []

    async def test_frame_edit_transient_failure_does_not_resend_tail(self, monkeypatch):
        """问题 1（edit 帧路径）：T 的快照 edit 首次写卡失败 → 插件只原生补发 H，T 交宿主原生编辑."""
        comp, client = _make()
        adapter, native_sent, native_edits = _frame_adapter(monkeypatch, comp, client)
        await _p_a_h(comp, head=BIG_HEAD)
        await _progress(comp, P_LINE)
        r0 = await _send_stream(comp, BIG_TAIL[:20])
        assert r0 is not None and r0.success
        failed = _fail_once_on(client, BIG_TAIL[-40:])
        r = await adapter.edit_message(CHAT, r0.message_id, BIG_TAIL)
        assert failed == ["card1"]
        assert comp._states[CHAT].degraded
        natives = [n[1] for n in native_sent]
        card = client.cards["card1"]["content"] or ""
        assert BIG_HEAD in card  # 限长预览已含 H 全文 → 不再原生补发 H
        assert _full_count(natives + [card], BIG_HEAD) == 1
        assert _full_count(natives, BIG_TAIL) == 0  # 插件不补发当前帧
        assert [e[1] for e in native_edits] == [BIG_TAIL]  # 宿主原生回退只此一次
        assert r is not None and r.success
        assert client.violations == []

    async def test_frame_send_persistent_failure_tail_once(self, monkeypatch):
        """问题 1（对应 5b，卡片持续写失败，经 adapter.send）：卡上仍显示 H 全文（H 段
        流式时已落卡）→ 不再原生补发 H；T 只由宿主原生补发一次."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        client.fail_stream.add("card1")
        r = await adapter.send(
            CHAT, OV_TAIL, metadata={"expect_edits": True, "reply_to_message_id": U1})
        assert r is not None and r.success  # 宿主原生发送本帧
        assert comp._states[CHAT].degraded
        natives = [n[1] for n in native_sent]
        card = client.cards["card1"]["content"] or ""
        assert card == OV_HEAD
        assert _full_count(natives + [card], OV_HEAD) == 1
        assert _full_count(natives, OV_TAIL) == 1
        assert natives == [OV_TAIL]

    async def test_frame_landed_full_text_reports_success_no_native(self, monkeypatch):
        """全文已完整落卡（第 4 轮测试 5，经 adapter.send）：帧报成功，不原生补发任何内容."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        failed = _fail_once_on(client, OV_TAIL)
        r = await adapter.send(
            CHAT, OV_TAIL, metadata={"expect_edits": True, "reply_to_message_id": U1})
        assert failed == ["card1"]
        assert r is not None and r.success and r.message_id == "om_msg_card1"
        assert client.cards["card1"]["content"] == f"{OV_HEAD}\n{OV_TAIL}"
        assert native_sent == []

    async def test_watchdog_seal_overflow_delivers_full_text_natively(self):
        """问题 1 非帧路径对照：看门狗收口、回拼全文超单卡上限未落卡 → 原生补发全文（行为不变）."""
        native = _NativeRec()
        comp, client = _make(native=native)
        await _p_a_h(comp, head=BIG_HEAD)
        await _progress(comp, P_LINE)
        await _segment(comp, BIG_TAIL, final=False)
        st = comp._states[CHAT]
        st.last_activity = time.monotonic() - (engine_mod._TURN_OPEN_IDLE_CAP_SEC + 60.0)
        comp._watchdog_due(CHAT, st.card_id, st.turn_id)
        await _settle()
        assert st.finalized
        assert len(native.calls) == 1
        assert native.calls[0][1] == f"{BIG_HEAD}\n{BIG_TAIL}"
        assert client.violations == []

    async def test_rejoined_continuation_first_card_panel_clean(self):
        """问题 2：回拼后超 29K 切续卡 → 首卡最终面板不含已回拼长段摘要行，各卡 ≤ 29K."""
        comp, client = _make()
        await _p_a_h(comp, head=BIG_HEAD)
        await _progress(comp, P_LINE)
        await _segment(comp, BIG_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) >= 2
        assert "".join(_card_texts(client)) == f"{BIG_HEAD}\n{BIG_TAIL}"
        for cid in client.order:
            assert "第一部分" not in _panel_rows(client, cid)
            assert _card_serialized_size(client.final_card_json(cid)) <= _CARD_HARD_BYTE_LIMIT
        assert "北京天气" in _panel_rows(client, client.order[0])
        assert client.violations == []

    @pytest.mark.parametrize("frame", ["💬 第一部分：内容", "第一部分：内容"])
    async def test_overwritten_head_row_still_rejoined(self, frame):
        """问题 3：H 入面板后被同前缀短 💬 行 / CH_INTERIM 行原地覆盖 → 回合终点 H 全文仍在正文、不重复."""
        comp, client = _make()
        await _p_a_h(comp)
        meta = {"_interim_send": True}
        cls = classify_send(frame, meta)
        assert cls.channel == ("progress" if frame.startswith("💬") else "interim")
        await comp.handle_send(CHAT, frame, None, meta, cls)  # 刷出 💬 H 后经合并器原地覆盖
        st = comp._states[CHAT]
        assert f"💬 {OV_HEAD}" not in st.status_lines
        await _segment(comp, OV_TAIL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_HEAD) == 1
        assert len(client.order) == 1 and client.violations == []

    async def test_tail_row_removed_after_rejoin_with_trailing_tool(self):
        """问题 4：P → A → H → 重送旧 P → T → TOOL3 → 收口：正文 H\\nT，面板不含 💬 T."""
        comp, client = _make()
        await _p_a_h(comp)
        await _progress(comp, P_LINE)
        await _segment(comp, OV_TAIL)
        await _progress(comp, TOOL3)
        await comp.end_turn(CHAT, U1, SUCCESS)
        content = client.cards["card1"]["content"]
        assert content == f"{OV_HEAD}\n{OV_TAIL}"
        assert content.count(OV_TAIL) == 1
        panel = _panel_rows(client, "card1")
        assert "第一部分" not in panel
        assert "第二部分" not in panel
        assert "北京明天预报" in panel
        assert len(client.order) == 1 and client.violations == []

    async def test_short_commentary_tool_conclusion_single_card(self):
        """对照：普通短说明 + 工具 + 结论 → 仍只有一张卡、正文只有结论、无原生发送."""
        native = _NativeRec()
        comp, client = _make(native=native)
        await comp.begin_turn(CHAT, U1)
        await _segment(comp, SEG1)
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL)
        await comp.end_turn(CHAT, U1, SUCCESS)
        assert len(client.order) == 1
        assert client.cards["card1"]["content"] == FINAL
        assert SEG1 in _panel_rows(client, "card1")
        assert native.calls == []


# ── B：迟到终值只对同一回合已展示的正文去重 ─────────────────────────────
def _ledger_adapter(monkeypatch, comp):
    """宿主 send_final_ledgered 替身：经适配器覆写（设回合身份）→ 投递层 handle_send."""
    from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

    base = FeishuStreamingAdapter.__mro__[1]
    seen: list = []

    async def _fake_ledgered(self, event, session_key, text_content, metadata, *, reply_to,
                             is_ephemeral_response=False):
        seen.append(engine_mod.HOST_FINAL_TURN_ID.get())
        meta = dict(metadata or {})
        meta.setdefault("reply_to_message_id", reply_to)
        return await self._composer.handle_send(
            event.source.chat_id, text_content, None, meta, classify_send(text_content, meta))

    monkeypatch.setattr(base, "send_final_ledgered", _fake_ledgered, raising=False)
    adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
    adapter._composer = comp
    return adapter, seen


def _ledger_adapter_with_native(monkeypatch, comp, client):
    """宿主 send_final_ledgered + 真实 adapter.send 替身：未消费时落到原生 super().send."""
    from hermes_lark_streaming.plugin.adapter import FeishuStreamingAdapter

    base = FeishuStreamingAdapter.__mro__[1]

    async def _fake_ledgered(self, event, session_key, text_content, metadata, *, reply_to,
                             is_ephemeral_response=False):
        self._test_seen.append(engine_mod.HOST_FINAL_TURN_ID.get())
        return await self.send(event.source.chat_id, text_content, reply_to=reply_to, metadata=metadata)

    async def _fake_native_send(self, chat_id, content, reply_to=None, metadata=None):
        self._test_native_sent.append((chat_id, content, reply_to, metadata))
        return SimpleNamespace(success=True, message_id=f"om_native_{len(self._test_native_sent)}")

    monkeypatch.setattr(base, "send_final_ledgered", _fake_ledgered, raising=False)
    monkeypatch.setattr(base, "send", _fake_native_send, raising=False)
    adapter = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
    adapter._composer = comp
    adapter._card_config = SimpleNamespace(oneshot_cards=True)
    adapter._card_client = client
    adapter._inbound_anchor = {}
    adapter._inbound_thread = {}
    adapter._inbound_event_kind = {}
    adapter._test_seen = []
    adapter._test_native_sent = []
    return adapter, adapter._test_seen, adapter._test_native_sent


class TestLateFinalTurnIdentity:
    async def _chain(self, comp, a_body="收到"):
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, a_body, reply=U1)
        assert await comp.begin_turn(CHAT, U2, session_key=SK) is True  # 封 A 卡（正文「收到」）
        await _segment(comp, SEG_B, reply=U2)  # B 的工具前说明
        await _progress(comp, TOOL1)
        assert await comp.end_turn(CHAT, U2, SUCCESS, session_key=SK) is True  # B 卡封着说明

    async def test_queued_followup_same_body_as_previous_turn_written(self, monkeypatch):
        """A 已展示「收到」，B 的终值同为「收到」迟到 → 写进 B 卡；同回合重投仍去重."""
        comp, client = _make()
        await self._chain(comp)
        assert client.cards["card1"]["content"] == "收到"
        assert client.cards["card2"]["content"] == SEG_B
        adapter, seen = _ledger_adapter(monkeypatch, comp)
        # base.py:4394 外层 _send_final_text(event=A)；run_turn.py:222 已置 ledger_message_id = B
        event = SimpleNamespace(message_id=U1, ledger_message_id=U2,
                                source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r = await adapter.send_final_ledgered(event, SK, "收到", {"notify": True}, reply_to=U1)
        assert seen == [U2] and engine_mod.HOST_FINAL_TURN_ID.get() is None
        assert r is not None and r.success and r.message_id == "om_msg_card2"
        assert client.cards["card2"]["content"] == "收到"  # 确已展示在 B 卡
        assert client.reopen_calls == ["card2"]
        # 同一回合重复投递相同正文：去重（不再重开、不另发）
        r2 = await adapter.send_final_ledgered(event, SK, "收到", {"notify": True}, reply_to=U1)
        assert r2 is not None and r2.success and client.reopen_calls == ["card2"]
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        assert len(client.order) == 2 and client.footer_cards() == ["card1", "card2"]
        assert client.cards["card1"]["content"] == "收到" and client.violations == []

    async def test_same_body_dedup_only_within_same_turn(self, monkeypatch):
        """回合全部结束后：身份与当前卡冲突（A=U1 vs 当前 B=U2）→ 不查历史缓存、交原生；
        同回合未展示正文 → 交原生；明确同回合且当前卡已展示同文（SEG_B）→ 去重."""
        comp, client = _make()
        await self._chain(comp)
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        adapter, seen, native_sent = _ledger_adapter_with_native(monkeypatch, comp, client)
        # 身份 = A（U1），与当前卡 B（U2）冲突：即使 A 卡曾展示「收到」，也不得据历史缓存吞掉
        ev_a = SimpleNamespace(message_id=U1, ledger_message_id=U1,
                               source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r_a = await adapter.send_final_ledgered(ev_a, SK, "收到", {"notify": True}, reply_to=U1)
        assert r_a is not None and r_a.success
        assert len(native_sent) == 1 and native_sent[-1][1] == "收到"
        assert client.cards["card2"]["content"] == SEG_B
        # 身份 = B（U2），但 B 卡实际展示的是 SEG_B 而非「收到」：交原生
        ev_b = SimpleNamespace(message_id=U1, ledger_message_id=U2,
                               source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r_b = await adapter.send_final_ledgered(ev_b, SK, "收到", {"notify": True}, reply_to=U1)
        assert r_b is not None and r_b.success
        assert len(native_sent) == 2 and native_sent[-1][1] == "收到"
        assert client.cards["card2"]["content"] == SEG_B
        # 真正同回合对照：身份 = B（U2）且正文正是当前 B 卡已确认展示的 SEG_B → 去重
        r_same = await adapter.send_final_ledgered(ev_b, SK, SEG_B, {"notify": True}, reply_to=U1)
        assert r_same is not None and r_same.success and r_same.message_id == "om_msg_card2"
        assert len(native_sent) == 2 and client.reopen_calls == []
        assert seen == [U1, U2, U2] and engine_mod.HOST_FINAL_TURN_ID.get() is None

    async def test_fallback_chain_head_id_delivers_natively(self, monkeypatch):
        """无终端入站 ID 分支把身份回退为 U1 → 与 B 卡锚（U2）冲突，不得命中旧缓存 A；
        交原生投递，确保用户实际看到「收到」."""
        comp, client = _make()
        await self._chain(comp)
        assert client.cards["card1"]["content"] == "收到"
        assert client.cards["card2"]["content"] == SEG_B
        adapter, seen, native_sent = _ledger_adapter_with_native(monkeypatch, comp, client)
        # 无 ledger_message_id：adapter.send_final_ledgered 回退到 event.message_id = U1
        event = SimpleNamespace(message_id=U1,
                                source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r = await adapter.send_final_ledgered(event, SK, "收到", {"notify": True}, reply_to=U1)
        assert seen == [U1] and engine_mod.HOST_FINAL_TURN_ID.get() is None
        assert r is not None and r.success
        assert client.cards["card2"]["content"] == SEG_B  # B 卡未被错改
        assert client.reopen_calls == []
        assert len(native_sent) == 1 and native_sent[0][1] == "收到"  # 用户实际收到原生消息

    async def test_unanchored_card_and_missing_turn_id_deliver_natively(self, monkeypatch):
        """无卡锚、ID 缺失、仅有链首引用均不得确认去重 → 交原生投递；明确同回合对照仍可去重."""
        # 1) 无卡锚（未接回合钩子封卡）
        comp1, client1 = _make()
        adapter1, _seen1, native1 = _ledger_adapter_with_native(monkeypatch, comp1, client1)
        r0 = await _send_stream(comp1, "收到", reply=U1)
        await _edit(comp1, r0.message_id, "收到", final=True)
        assert comp1._states[CHAT].turn_anchor == ""
        assert client1.cards["card1"]["content"] == "收到"
        ev_u2 = SimpleNamespace(message_id=U2, ledger_message_id=U2,
                                source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r1 = await adapter1.send_final_ledgered(ev_u2, SK, "收到", {"notify": True}, reply_to=U2)
        assert r1 is not None and r1.success
        assert len(native1) == 1 and native1[0][1] == "收到"

        # 2) 无卡锚（回合钩子入站消息 id 缺失）
        comp2, client2 = _make()
        adapter2, _seen2, native2 = _ledger_adapter_with_native(monkeypatch, comp2, client2)
        await comp2.begin_turn(CHAT, "")
        await _segment(comp2, "收到", reply=U1)
        await comp2.end_turn(CHAT, "", SUCCESS)
        assert comp2._states[CHAT].turn_anchor == ""
        r2 = await adapter2.send(CHAT, "收到", reply_to=U1, metadata={"notify": True})
        assert r2 is not None and r2.success
        assert len(native2) == 1 and native2[0][1] == "收到"

        # 3) 有卡锚但 ID 缺失（未走 send_final_ledgered）→ 交原生；明确同回合对照 → 去重
        comp3, client3 = _make()
        adapter3, _seen3, native3 = _ledger_adapter_with_native(monkeypatch, comp3, client3)
        await comp3.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp3, "收到", reply=U1)
        await comp3.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        assert client3.cards["card1"]["content"] == "收到"
        r3 = await adapter3.send(CHAT, "收到", reply_to=U1, metadata={"notify": True})
        assert r3 is not None and r3.success
        assert len(native3) == 1 and native3[0][1] == "收到"
        ev_u1 = SimpleNamespace(message_id=U1, ledger_message_id=U1,
                                source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r3_dup = await adapter3.send_final_ledgered(ev_u1, SK, "收到", {"notify": True}, reply_to=U1)
        assert r3_dup is not None and r3_dup.success and r3_dup.message_id == "om_msg_card1"
        assert len(native3) == 1 and client3.reopen_calls == []

        # 4) 排队链进行中、只有链首引用（无终值身份）且当前卡已显示同文 → 不去重不假改写，交原生
        comp4, client4 = _make()
        adapter4, _seen4, native4 = _ledger_adapter_with_native(monkeypatch, comp4, client4)
        await comp4.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp4, "收到", reply=U1)
        await comp4.begin_turn(CHAT, U2, session_key=SK)
        await _segment(comp4, "收到", reply=U2)
        await comp4.end_turn(CHAT, U2, SUCCESS, session_key=SK)
        assert client4.cards["card2"]["content"] == "收到"
        r4 = await adapter4.send(CHAT, "收到", reply_to=U1, metadata={"notify": True})
        assert r4 is not None and r4.success
        assert len(native4) == 1 and native4[0][1] == "收到"
        assert client4.reopen_calls == []

    async def test_unsent_logical_buffer_not_treated_as_displayed(self, monkeypatch):
        """仅写入逻辑缓冲而尚未确认发出到飞书卡片的正文不得当已展示去重 → 交原生投递."""
        comp, client = _make()
        adapter, _seen, native_sent = _ledger_adapter_with_native(monkeypatch, comp, client)
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, SEG_B, reply=U1)
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        st = comp._states[CHAT]
        assert st.last_streamed_answer == SEG_B and client.cards["card1"]["content"] == SEG_B
        # 模拟逻辑缓冲/answer_text 含未确认发出的新正文，而实际发出到卡上的仍是旧文 SEG_B
        st.logical_body = "收到"
        st.answer_text = "收到"
        ev = SimpleNamespace(message_id=U1, ledger_message_id=U1,
                             source=SimpleNamespace(chat_id=CHAT, thread_id=None))
        r = await adapter.send_final_ledgered(ev, SK, "收到", {"notify": True}, reply_to=U1)
        assert r is not None and r.success
        assert client.cards["card1"]["content"] == SEG_B
        assert len(native_sent) == 1 and native_sent[0][1] == "收到"


# ── 第 6 轮（审计）：无回合身份的迟到终值不得改写已封口的卡（最小兜底） ──
LATE_A = "北京：今天晴，最高 25 度（A 的迟到终值）。"


class TestLateFinalWithoutTurnId:
    """A 回合进行中 B 排队执行；B 卡已显示自己的结论并封口、回合链仍未结束（未调 A 的
    end_turn）。随后到达的迟到终值只有身份明确等于 B 卡锚时才可改写 B 卡；身份缺失
    （notify / 插话 / carry-over 等未经 send_final_ledgered 的路径）一律交原生投递."""

    async def _chain(self, comp):
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, FINAL_A, reply=U1)
        assert await comp.begin_turn(CHAT, U2, session_key=SK) is True  # 封 A 卡
        await _segment(comp, SEG_B, reply=U2)
        await _progress(comp, TOOL1)
        await _segment(comp, FINAL_B, reply=U2)  # B 卡显示自己的结论
        assert await comp.end_turn(CHAT, U2, SUCCESS, session_key=SK) is True  # B 卡封口

    @staticmethod
    def _event(ledger):
        return SimpleNamespace(message_id=U1, ledger_message_id=ledger,
                               source=SimpleNamespace(chat_id=CHAT, thread_id=None))

    async def test_no_turn_id_different_body_delivered_natively(self, monkeypatch):
        """缺陷复现：无身份且正文不同 → B 卡正文不变、不重开；终值原生投递恰好一次."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await self._chain(comp)
        assert client.cards["card1"]["content"] == FINAL_A
        assert client.cards["card2"]["content"] == FINAL_B
        assert client.cards["card2"]["closed"] == 1
        assert engine_mod.HOST_FINAL_TURN_ID.get() is None
        r = await adapter.send(CHAT, LATE_A, reply_to=U1, metadata={"notify": True})
        assert r is not None and r.success
        assert client.cards["card2"]["content"] == FINAL_B  # B 卡未被改写
        assert client.cards["card1"]["content"] == FINAL_A
        assert client.reopen_calls == [] and client.cards["card2"]["closed"] == 1
        assert [n[1] for n in native_sent] == [LATE_A]  # 原生恰好一次
        assert native_sent[0][2] == U1  # 气泡引用 A 的消息
        assert client.oneshot_cards == []  # 是原生文本，未被一次性卡截走
        # A 的终点钩子：不再补发、不碰 B 卡
        await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK)
        assert [n[1] for n in native_sent] == [LATE_A]
        assert client.cards["card2"]["content"] == FINAL_B
        assert client.reopen_calls == []
        assert sorted(client.footer_cards()) == ["card1", "card2"]
        assert client.violations == []

    async def test_same_turn_id_different_body_rewrites_card(self, monkeypatch):
        """同身份正例：身份 = B 卡锚（U2）、正文不同 → 仍改写 B 卡（现有行为）."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await self._chain(comp)
        r = await adapter.send_final_ledgered(
            self._event(U2), SK, LATE_A, {"notify": True}, reply_to=U1)
        assert r is not None and r.success and r.message_id == "om_msg_card2"
        assert client.cards["card2"]["content"] == LATE_A
        assert client.reopen_calls == ["card2"]
        assert native_sent == [] and client.oneshot_cards == []
        assert client.cards["card1"]["content"] == FINAL_A
        assert engine_mod.HOST_FINAL_TURN_ID.get() is None

    async def test_conflicting_turn_id_delivered_natively(self, monkeypatch):
        """身份冲突：身份 = A（U1）≠ B 卡锚 → 原生投递，B 卡不变."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await self._chain(comp)
        r = await adapter.send_final_ledgered(
            self._event(U1), SK, LATE_A, {"notify": True}, reply_to=U1)
        assert r is not None and r.success
        assert client.cards["card2"]["content"] == FINAL_B
        assert client.reopen_calls == []
        assert [n[1] for n in native_sent] == [LATE_A]

    async def test_no_turn_id_same_body_delivered_natively(self, monkeypatch):
        """无身份且同文：交原生（现有行为），B 卡不变."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await self._chain(comp)
        r = await adapter.send(CHAT, FINAL_B, reply_to=U1, metadata={"notify": True})
        assert r is not None and r.success
        assert client.cards["card2"]["content"] == FINAL_B
        assert client.reopen_calls == [] and client.cards["card2"]["closed"] == 1
        assert [n[1] for n in native_sent] == [FINAL_B]

    async def test_plain_turn_final_without_turn_id_lands_on_card(self, monkeypatch):
        """普通回合不回归：单回合无排队、无身份终值 → 写入当前卡，无额外原生消息."""
        comp, client = _make()
        adapter, native_sent, _edits = _frame_adapter(monkeypatch, comp, client)
        await comp.begin_turn(CHAT, U1, session_key=SK)
        await _segment(comp, SEG1, reply=U1)
        await _progress(comp, TOOL1)
        r = await adapter.send(CHAT, FINAL, reply_to=U1, metadata={"notify": True})
        assert r is not None and r.success and r.message_id == "om_msg_card1"
        assert await comp.end_turn(CHAT, U1, SUCCESS, session_key=SK) is True
        assert len(client.order) == 1
        assert client.cards["card1"]["content"] == FINAL
        assert client.cards["card1"]["closed"] == 1 and client.footer_cards() == ["card1"]
        assert client.reopen_calls == []
        assert native_sent == [] and client.oneshot_cards == []
