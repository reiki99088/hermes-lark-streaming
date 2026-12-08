"""v2.0.36 话题模式群：插件回复卡片留在原话题内（不再每张卡另起新话题）.

取证：话题模式群里用户在话题（thread_id=omt_...）内发消息，插件全部回复走
``ReplyMessageRequestBody`` 且从不设 ``reply_in_thread`` → 飞书在群里另起
话题；reply 失败的直发兜底用 ``receive_id_type=chat_id`` 同样落群。hermes
本体只对平台名恰为 ``feishu`` 的事件补话题元数据，本平台拿不到 → 插件
入站按「消息 ID → 话题 ID」自记，出站按锚点所属话题：

- reply 带 ``reply_in_thread=True``；
- 直发兜底改投 ``receive_id=thread_id, receive_id_type="thread_id"``；
- 普通群 / 私聊 / cron（无话题）调用逐字不变。

参考：内置飞书 adapter._send_raw_message 同语义分支。
"""

from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from hermes_lark_streaming.cardkit.cards import build_streaming_card_v2
from hermes_lark_streaming.composer.classify import classify_send
from hermes_lark_streaming.composer.engine import FrameComposer
from hermes_lark_streaming.feishu.client import MSG_NOT_FOUND, FeishuAPIError, FeishuClient
from hermes_lark_streaming.plugin import clarify as clarify_mod
from hermes_lark_streaming.plugin.adapter import _ANCHOR_CACHE_MAX, FeishuStreamingAdapter

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")

_BASE = FeishuStreamingAdapter.__bases__[0]


# ---------------------------------------------------------------------------
# 入站记录：消息 ID → 话题 ID（仅 omt_）
# ---------------------------------------------------------------------------


def _bare_adapter() -> FeishuStreamingAdapter:
    a = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
    a._inbound_anchor = {}
    a._inbound_thread = {}
    a._session_keys = {}
    return a


def _event(mid: str, chat_id: str, thread_id: str | None):
    return SimpleNamespace(
        message_id=mid,
        source=SimpleNamespace(chat_id=chat_id, thread_id=thread_id),
    )


@pytest.fixture
def no_base_inbound(monkeypatch):
    """基类入站管线置空（只测本插件记录逻辑，不跑真实网关管线）."""
    calls: list = []

    async def _noop(self, event):
        calls.append(event)

    monkeypatch.setattr(_BASE, "_handle_message_with_guards", _noop, raising=False)
    return calls


class TestInboundTopicRecord:
    async def test_omt_topic_recorded(self, no_base_inbound):
        a = _bare_adapter()
        await a._handle_message_with_guards(_event("om_m1", "oc_g", "omt_t1"))
        assert a._inbound_thread["om_m1"][0] == "omt_t1"
        assert a._thread_for_anchor("om_m1") == "omt_t1"
        assert len(no_base_inbound) == 1, "基类管线必须照常调用"

    @pytest.mark.parametrize("tid", [None, "", "om_root", "oc_x"])
    async def test_non_omt_not_recorded(self, no_base_inbound, tid):
        a = _bare_adapter()
        await a._handle_message_with_guards(_event("om_m1", "oc_g", tid))
        assert a._inbound_thread == {}
        assert a._thread_for_anchor("om_m1") is None
        # 既有入站锚记录不受影响
        assert a._inbound_anchor["oc_g"][0] == "om_m1"

    async def test_same_chat_two_topics_keyed_by_message(self, no_base_inbound):
        """同群两个话题并发：按锚点消息 ID 区分，不串话题."""
        a = _bare_adapter()
        await a._handle_message_with_guards(_event("om_a", "oc_g", "omt_A"))
        await a._handle_message_with_guards(_event("om_b", "oc_g", "omt_B"))
        assert a._thread_for_anchor("om_a") == "omt_A"
        assert a._thread_for_anchor("om_b") == "omt_B"

    async def test_capacity_eviction(self, no_base_inbound):
        a = _bare_adapter()
        for i in range(_ANCHOR_CACHE_MAX + 1):
            await a._handle_message_with_guards(_event(f"om_{i}", f"oc_{i}", f"omt_{i}"))
        assert len(a._inbound_thread) <= _ANCHOR_CACHE_MAX
        assert a._thread_for_anchor(f"om_{_ANCHOR_CACHE_MAX}") == f"omt_{_ANCHOR_CACHE_MAX}"
        assert a._thread_for_anchor("om_0") is None, "最旧项被淘汰"

    def test_bare_adapter_without_map_resolves_none(self):
        a = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
        assert a._thread_for_anchor("om_x") is None
        assert a._thread_for_anchor(None) is None


# ---------------------------------------------------------------------------
# client：reply_in_thread / 话题直发
# ---------------------------------------------------------------------------


def _client_with_mock():
    c = FeishuClient.__new__(FeishuClient)
    resp = MagicMock()
    resp.success.return_value = True
    resp.data.message_id = "om_new"
    inner = MagicMock()
    inner.im.v1.message.areply = AsyncMock(return_value=resp)
    inner.im.v1.message.acreate = AsyncMock(return_value=resp)
    c._client = inner
    return c, inner


def _reply_body(inner):
    return inner.im.v1.message.areply.call_args.args[0].request_body


def _create_req(inner):
    return inner.im.v1.message.acreate.call_args.args[0]


class TestClientReplyInThread:
    @pytest.mark.parametrize("method,arg", [
        ("reply_card", {"schema": "2.0"}),
        ("reply_text", "hi"),
        ("reply_card_by_id", "card_1"),
    ])
    async def test_reply_in_thread_flag(self, method, arg):
        c, inner = _client_with_mock()
        assert await getattr(c, method)("om_anchor", arg, reply_in_thread=True) == "om_new"
        assert _reply_body(inner).reply_in_thread is True
        assert inner.im.v1.message.areply.call_args.args[0].message_id == "om_anchor"

    @pytest.mark.parametrize("method,arg", [
        ("reply_card", {"schema": "2.0"}),
        ("reply_text", "hi"),
        ("reply_card_by_id", "card_1"),
    ])
    async def test_default_has_no_reply_in_thread(self, method, arg):
        c, inner = _client_with_mock()
        await getattr(c, method)("om_anchor", arg)
        assert _reply_body(inner).reply_in_thread is None, "默认请求体与旧行为逐字节一致"


class TestClientDirectToThread:
    @pytest.mark.parametrize("method,arg", [
        ("send_card_to_chat", {"schema": "2.0"}),
        ("send_card_by_id_to_chat", "card_1"),
        ("send_text_to_chat", "hi"),
    ])
    async def test_omt_thread_id_targets_thread(self, method, arg):
        c, inner = _client_with_mock()
        await getattr(c, method)("oc_g", arg, thread_id="omt_t1")
        req = _create_req(inner)
        assert req.receive_id_type == "thread_id"
        assert req.request_body.receive_id == "omt_t1"

    @pytest.mark.parametrize("tid", [None, "", "om_root"])
    @pytest.mark.parametrize("method,arg", [
        ("send_card_to_chat", {"schema": "2.0"}),
        ("send_card_by_id_to_chat", "card_1"),
        ("send_text_to_chat", "hi"),
    ])
    async def test_no_topic_targets_chat(self, method, arg, tid):
        c, inner = _client_with_mock()
        if tid is None:
            await getattr(c, method)("oc_g", arg)
        else:
            await getattr(c, method)("oc_g", arg, thread_id=tid)
        req = _create_req(inner)
        assert req.receive_id_type == "chat_id"
        assert req.request_body.receive_id == "oc_g"


# ---------------------------------------------------------------------------
# engine._create_card
# ---------------------------------------------------------------------------


class _EngineClient:
    def __init__(self, *, reply_fails: bool = False) -> None:
        self.reply_fails = reply_fails
        self.replies: list[tuple[str, str, dict]] = []
        self.directs: list[tuple[str, str, dict]] = []

    async def cardkit_create(self, card):
        return "card_1"

    async def reply_card_by_id(self, message_id, card_id, **kw):
        self.replies.append((message_id, card_id, kw))
        if self.reply_fails:
            # 合并上游 v2.0.36：仅「锚点确定不可用」才允许直发兜底（结果未知不重发），
            # 故模拟确定性锚点错误（消息不存在），测试意图（兜底投话题）不变。
            raise FeishuAPIError("reply failed", code=MSG_NOT_FOUND)
        return "om_reply"

    async def send_card_by_id_to_chat(self, chat_id, card_id, **kw):
        self.directs.append((chat_id, card_id, kw))
        return "om_direct"

    async def cardkit_stream_element(self, card_id, element_id, content, sequence=0):
        return None


def _composer(client, topics: dict[str, str] | None = None) -> FrameComposer:
    kw = {}
    if topics is not None:
        kw["thread_resolver"] = topics.get
    return FrameComposer(
        get_client=lambda: client,
        build_card=lambda **k: build_streaming_card_v2(**k),
        build_final_card=lambda **k: {},
        config=None,
        **kw,
    )


class TestEngineCreateCard:
    async def test_topic_anchor_reply_in_thread(self):
        client = _EngineClient()
        comp = _composer(client, {"om_a": "omt_A"})
        res = await comp._create_card("oc_g", "", reply_to="om_a")
        assert client.replies == [("om_a", "card_1", {"reply_in_thread": True})]
        assert client.directs == []
        assert res.message_id == "om_reply"

    async def test_topic_reply_failure_direct_to_thread(self):
        client = _EngineClient(reply_fails=True)
        comp = _composer(client, {"om_a": "omt_A"})
        res = await comp._create_card("oc_g", "", reply_to="om_a")
        assert client.replies == [("om_a", "card_1", {"reply_in_thread": True})]
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_A"})]
        assert res.message_id == "om_direct"

    async def test_two_topics_same_chat_not_mixed(self):
        client = _EngineClient()
        comp = _composer(client, {"om_a": "omt_A", "om_b": "omt_B"})
        await comp._create_card("oc_g", "", reply_to="om_b")
        assert client.replies == [("om_b", "card_1", {"reply_in_thread": True})]

    async def test_non_topic_anchor_unchanged(self):
        client = _EngineClient()
        comp = _composer(client, {"om_a": "omt_A"})
        await comp._create_card("oc_g", "", reply_to="om_plain")
        assert client.replies == [("om_plain", "card_1", {})], "无话题锚：旧调用逐字不变"

    async def test_no_resolver_reply_failure_unchanged(self):
        client = _EngineClient(reply_fails=True)
        comp = _composer(client)
        await comp._create_card("oc_g", "", reply_to="om_a")
        assert client.replies == [("om_a", "card_1", {})]
        assert client.directs == [("oc_g", "card_1", {})]

    async def test_no_anchor_direct_unchanged(self):
        client = _EngineClient()
        comp = _composer(client, {"om_a": "omt_A"})
        await comp._create_card("oc_g", "", reply_to=None)
        assert client.replies == []
        assert client.directs == [("oc_g", "card_1", {})]

    async def test_resolver_exception_falls_back_to_old_behavior(self):
        client = _EngineClient()

        def _boom(_):
            raise RuntimeError("x")

        comp = FrameComposer(
            get_client=lambda: client,
            build_card=lambda **k: build_streaming_card_v2(**k),
            build_final_card=lambda **k: {},
            thread_resolver=_boom,
        )
        await comp._create_card("oc_g", "", reply_to="om_a")
        assert client.replies == [("om_a", "card_1", {})]


# ---------------------------------------------------------------------------
# adapter._send_oneshot_card
# ---------------------------------------------------------------------------


class _OneshotClient:
    def __init__(self, *, reply_fails: bool = False) -> None:
        self.reply_fails = reply_fails
        self.replies: list[tuple[str, dict]] = []
        self.directs: list[tuple[str, dict]] = []

    async def reply_card(self, message_id, card, **kw):
        self.replies.append((message_id, kw))
        if self.reply_fails:
            # 合并上游 v2.0.36：仅「锚点确定不可用」才允许直发兜底（结果未知不重发），
            # 故模拟确定性锚点错误（消息不存在），测试意图（兜底投话题）不变。
            raise FeishuAPIError("reply failed", code=MSG_NOT_FOUND)
        return "om_reply"

    async def send_card_to_chat(self, chat_id, card, **kw):
        self.directs.append((chat_id, kw))
        return "om_direct"


class _NoActiveComposer:
    def active_state(self, chat_id):
        return None


def _oneshot_adapter(client, topics: dict[str, str] | None = None):
    a = FeishuStreamingAdapter.__new__(FeishuStreamingAdapter)
    a._card_config = SimpleNamespace(oneshot_cards=True)
    a._card_client = client
    a._composer = _NoActiveComposer()
    a._inbound_thread = {k: (v, time.monotonic()) for k, v in (topics or {}).items()}
    return a


_TEXT = "这是一条普通回复。"


class TestOneshotTopic:
    async def test_topic_anchor_reply_in_thread(self):
        client = _OneshotClient()
        a = _oneshot_adapter(client, {"om_a": "omt_A"})
        res = await a._send_oneshot_card(
            "oc_g", _TEXT, None, classify_send(_TEXT, None), reply_to="om_a")
        assert client.replies == [("om_a", {"reply_in_thread": True})]
        assert client.directs == []
        assert res.message_id == "om_reply"

    async def test_topic_reply_failure_direct_to_thread(self):
        client = _OneshotClient(reply_fails=True)
        a = _oneshot_adapter(client, {"om_a": "omt_A"})
        await a._send_oneshot_card(
            "oc_g", _TEXT, None, classify_send(_TEXT, None), reply_to="om_a")
        assert client.directs == [("oc_g", {"thread_id": "omt_A"})]

    async def test_metadata_omt_thread_without_anchor_direct_to_thread(self):
        client = _OneshotClient()
        a = _oneshot_adapter(client)
        meta = {"notify": True, "thread_id": "omt_M"}
        await a._send_oneshot_card("oc_g", _TEXT, meta, classify_send(_TEXT, meta))
        assert client.replies == []
        assert client.directs == [("oc_g", {"thread_id": "omt_M"})]

    async def test_non_topic_anchor_unchanged(self):
        client = _OneshotClient()
        a = _oneshot_adapter(client, {"om_a": "omt_A"})
        await a._send_oneshot_card(
            "oc_g", _TEXT, None, classify_send(_TEXT, None), reply_to="om_plain")
        assert client.replies == [("om_plain", {})]

    async def test_cron_without_topic_unchanged(self):
        client = _OneshotClient()
        a = _oneshot_adapter(client, {"om_a": "omt_A"})
        meta = {"job_id": "j1"}
        await a._send_oneshot_card("oc_g", _TEXT, meta, classify_send(_TEXT, meta))
        assert client.replies == []
        assert client.directs == [("oc_g", {})]

    async def test_om_thread_root_branch_unchanged(self):
        """metadata thread_id=om_ root 消息续投：原语义（不带 reply_in_thread）."""
        client = _OneshotClient(reply_fails=True)
        a = _oneshot_adapter(client, {"om_a": "omt_A"})
        meta = {"job_id": "j1", "thread_id": "om_root"}
        await a._send_oneshot_card(
            "oc_g", _TEXT, meta, classify_send(_TEXT, meta), reply_to="om_a")
        assert client.replies == [("om_root", {})]
        assert client.directs == [("oc_g", {})]


# ---------------------------------------------------------------------------
# clarify：plugin/clarify.send_clarify_card + adapter.send_clarify 话题元数据
# ---------------------------------------------------------------------------


class _ClarifyClient:
    def __init__(self) -> None:
        self.replies: list[tuple[str, dict]] = []
        self.directs: list[tuple[str, dict]] = []

    async def reply_card(self, message_id, card, **kw):
        self.replies.append((message_id, kw))
        return "om_card"

    async def send_card_to_chat(self, chat_id, card, **kw):
        self.directs.append((chat_id, kw))
        return "om_card"


class TestClarifyCardTopic:
    @staticmethod
    def _cleanup(cid):
        clarify_mod._cleanup(cid)

    async def test_topic_anchor_reply_in_thread(self):
        client = _ClarifyClient()
        adapter = _oneshot_adapter(client, {"om_a": "omt_A"})
        try:
            await clarify_mod.send_clarify_card(
                adapter, client, "oc_g", "Q?", ["x", "y"], "cid-t1",
                metadata={"reply_to": "om_a"})
        finally:
            self._cleanup("cid-t1")
        assert client.replies == [("om_a", {"reply_in_thread": True})]

    async def test_metadata_omt_without_anchor_direct_to_thread(self):
        client = _ClarifyClient()
        try:
            await clarify_mod.send_clarify_card(
                object(), client, "oc_g", "Q?", None, "cid-t2",
                metadata={"thread_id": "omt_M"})
        finally:
            self._cleanup("cid-t2")
        assert client.directs == [("oc_g", {"thread_id": "omt_M"})]

    async def test_non_topic_unchanged(self):
        client = _ClarifyClient()
        adapter = _oneshot_adapter(client, {"om_a": "omt_A"})
        try:
            await clarify_mod.send_clarify_card(
                adapter, client, "oc_g", "Q?", ["x"], "cid-t3",
                metadata={"reply_to": "om_plain"})
            await clarify_mod.send_clarify_card(
                adapter, client, "oc_g", "Q?", ["x"], "cid-t4", metadata=None)
        finally:
            self._cleanup("cid-t3")
            self._cleanup("cid-t4")
        assert client.replies == [("om_plain", {})]
        assert client.directs == [("oc_g", {})]


@pytest.fixture
def captured_base_clarify(monkeypatch):
    calls: list[dict] = []

    async def _fake(self, chat_id, question, choices, clarify_id, session_key=None,
                    metadata=None, **kw):
        calls.append({"chat_id": chat_id, "choices": choices, "metadata": metadata})
        return "ok"

    monkeypatch.setattr(_BASE, "send_clarify", _fake, raising=False)
    return calls


class TestAdapterSendClarifyTopic:
    def _adapter(self, topics: dict[str, str], anchor: str | None = None):
        a = _oneshot_adapter(None, topics)
        a._composer = None
        a._inbound_anchor = {"oc_g": (anchor, time.monotonic())} if anchor else {}
        return a

    async def test_choices_card_gets_topic_metadata(self, captured_base_clarify):
        a = self._adapter({"om_a": "omt_A"}, anchor="om_a")
        await a.send_clarify("oc_g", "Q?", ["x", "y"], "cid", session_key="sk", metadata=None)
        meta = captured_base_clarify[0]["metadata"]
        assert meta == {"thread_id": "omt_A", "reply_to_message_id": "om_a"}

    async def test_metadata_anchor_preferred(self, captured_base_clarify):
        a = self._adapter({"om_a": "omt_A", "om_b": "omt_B"}, anchor="om_a")
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk",
                             metadata={"reply_to_message_id": "om_b"})
        meta = captured_base_clarify[0]["metadata"]
        assert meta["thread_id"] == "omt_B"
        assert meta["reply_to_message_id"] == "om_b"

    async def test_non_topic_metadata_untouched(self, captured_base_clarify):
        a = self._adapter({"om_a": "omt_A"}, anchor="om_plain")
        original = {"foo": 1}
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk", metadata=original)
        assert captured_base_clarify[0]["metadata"] is original

    async def test_open_ended_not_injected(self, captured_base_clarify):
        """开放式 clarify 走本插件 send()（oneshot/composer 按锚解析），不注入."""
        a = self._adapter({"om_a": "omt_A"}, anchor="om_a")
        await a.send_clarify("oc_g", "Q?", None, "cid", session_key="sk", metadata=None)
        assert captured_base_clarify[0]["metadata"] is None

    async def test_same_chat_two_topics_anchor_overrides_conflicting_omt(
            self, captured_base_clarify):
        """同群双话题：metadata 带话题 A、显式锚属话题 B → 以锚为准投 B."""
        a = self._adapter({"om_a": "omt_A", "om_b": "omt_B"}, anchor="om_a")
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk",
                             metadata={"thread_id": "omt_A", "reply_to_message_id": "om_b"})
        meta = captured_base_clarify[0]["metadata"]
        assert meta["thread_id"] == "omt_B"
        assert meta["reply_to_message_id"] == "om_b"

    async def test_om_thread_id_preserved(self, captured_base_clarify):
        """metadata thread_id=om_（cron root 消息语义）原样保留，不被锚话题覆盖."""
        a = self._adapter({"om_a": "omt_A", "om_b": "omt_B"}, anchor="om_a")
        original = {"thread_id": "om_root", "reply_to_message_id": "om_b"}
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk", metadata=original)
        assert captured_base_clarify[0]["metadata"] is original
        assert original == {"thread_id": "om_root", "reply_to_message_id": "om_b"}

    async def test_unknown_anchor_keeps_metadata_topic(self, captured_base_clarify):
        """显式锚话题未知 → 保留 metadata 原值；也不回退最近入站锚（防串到别的话题）."""
        a = self._adapter({"om_b": "omt_B"}, anchor="om_b")
        original = {"thread_id": "omt_A", "reply_to_message_id": "om_unknown"}
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk", metadata=original)
        assert captured_base_clarify[0]["metadata"] is original

    async def test_metadata_topic_without_anchor_not_overridden_by_recent_inbound(
            self, captured_base_clarify):
        a = self._adapter({"om_b": "omt_B"}, anchor="om_b")
        original = {"thread_id": "omt_A"}
        await a.send_clarify("oc_g", "Q?", ["x"], "cid", session_key="sk", metadata=original)
        assert captured_base_clarify[0]["metadata"] is original


# ---------------------------------------------------------------------------
# 第二轮：无锚流式首帧带 metadata 显式话题（adapter.send 入口 → composer 建卡）
# ---------------------------------------------------------------------------


def _streaming_adapter(client, topics: dict[str, str] | None = None):
    a = _oneshot_adapter(client, topics)
    a._inbound_anchor = {}
    a._composer = FrameComposer(
        get_client=lambda: client,
        build_card=lambda **k: build_streaming_card_v2(**k),
        build_final_card=lambda **k: {},
        config=None,
        thread_resolver=a._thread_for_anchor,
    )
    return a


class TestStreamFirstFrameExplicitTopic:
    async def test_no_anchor_metadata_omt_direct_to_thread(self):
        client = _EngineClient()
        a = _streaming_adapter(client)
        res = await a.send("oc_g", "答案首段",
                           metadata={"expect_edits": True, "thread_id": "omt_A"})
        assert client.replies == []
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_A"})]
        assert res.message_id == "om_direct"

    async def test_anchor_topic_beats_metadata_topic(self):
        """优先级：锚点所属话题 > metadata omt_（reply 失败直发投锚话题）."""
        client = _EngineClient(reply_fails=True)
        a = _streaming_adapter(client, {"om_b": "omt_B"})
        await a.send("oc_g", "答案首段", metadata={
            "expect_edits": True, "thread_id": "omt_A", "reply_to_message_id": "om_b"})
        assert client.replies == [("om_b", "card_1", {"reply_in_thread": True})]
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_B"})]

    async def test_unresolved_anchor_falls_back_to_metadata_topic(self):
        client = _EngineClient(reply_fails=True)
        a = _streaming_adapter(client)
        await a.send("oc_g", "答案首段", metadata={
            "expect_edits": True, "thread_id": "omt_A", "reply_to_message_id": "om_x"})
        assert client.replies == [("om_x", "card_1", {"reply_in_thread": True})]
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_A"})]

    async def test_non_omt_metadata_thread_ignored(self):
        """om_ 形 thread_id（root 消息语义）不当话题：无锚直发维持按 chat_id."""
        client = _EngineClient()
        a = _streaming_adapter(client)
        await a.send("oc_g", "答案首段",
                     metadata={"expect_edits": True, "thread_id": "om_root"})
        assert client.directs == [("oc_g", "card_1", {})]

    async def test_progress_first_frame_metadata_topic(self):
        from hermes_lark_streaming.composer.classify import CH_PROGRESS, ClassifyResult

        client = _EngineClient()
        comp = _composer(client, {})
        cls = ClassifyResult(channel=CH_PROGRESS, kind="tool", raw_content="⚙️ terminal: ls")
        await comp.handle_send("oc_g", "⚙️ terminal: ls", None, {"thread_id": "omt_A"}, cls)
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_A"})]


# ---------------------------------------------------------------------------
# 第二轮：clarify.send_clarify_card reply 失败兜底直发
# ---------------------------------------------------------------------------


class _FailingReplyClarifyClient(_ClarifyClient):
    async def reply_card(self, message_id, card, **kw):
        self.replies.append((message_id, kw))
        raise RuntimeError("reply failed")

    async def send_card_to_chat(self, chat_id, card, **kw):
        self.directs.append((chat_id, kw))
        return "om_direct"


class TestClarifyReplyFallback:
    async def test_topic_reply_failure_direct_to_thread_and_recorded(self):
        client = _FailingReplyClarifyClient()
        adapter = _oneshot_adapter(client, {"om_a": "omt_A"})
        try:
            res = await clarify_mod.send_clarify_card(
                adapter, client, "oc_g", "Q?", ["x", "y"], "cid-f1",
                metadata={"reply_to": "om_a"})
            recorded = clarify_mod._clarify_card_msg_ids.get("cid-f1")
        finally:
            clarify_mod._cleanup("cid-f1")
        assert client.replies == [("om_a", {"reply_in_thread": True})]
        assert client.directs == [("oc_g", {"thread_id": "omt_A"})]
        assert recorded == "om_direct"
        assert res is None or res.message_id == "om_direct"

    async def test_non_topic_reply_failure_direct_to_chat_and_recorded(self):
        client = _FailingReplyClarifyClient()
        adapter = _oneshot_adapter(client, {})
        try:
            await clarify_mod.send_clarify_card(
                adapter, client, "oc_g", "Q?", ["x"], "cid-f2",
                metadata={"reply_to": "om_plain"})
            recorded = clarify_mod._clarify_card_msg_ids.get("cid-f2")
        finally:
            clarify_mod._cleanup("cid-f2")
        assert client.replies == [("om_plain", {})]
        assert client.directs == [("oc_g", {})]
        assert recorded == "om_direct"


# ---------------------------------------------------------------------------
# 合并上游 v2.0.36：上游新增建卡/发卡位同样留在话题内
# ---------------------------------------------------------------------------


class _FinalizeEngineClient(_EngineClient):
    async def cardkit_update(self, card_id, card, *, sequence=0):
        return None

    async def cardkit_batch_update(self, card_id, actions, *, sequence=0):
        return None

    async def cardkit_close_streaming(self, card_id, sequence=0, *, summary=""):
        return None


class TestMergedUpstreamPaths:
    async def test_toolless_final_turn_card_goes_to_anchor_topic(self):
        """上游纯文本回合 final 建 turn 卡（直发语义）：锚点话题已知 → 直发投话题."""
        from hermes_lark_streaming.composer.classify import CH_FINAL, ClassifyResult

        client = _FinalizeEngineClient()
        comp = _composer(client, {"om_a": "omt_A"})
        res = await comp.handle_send(
            "oc_g", "正文答案", "om_a", {"notify": True},
            ClassifyResult(CH_FINAL, kind="final", raw_content="正文答案"),
        )
        assert res is not None and res.success
        assert client.replies == []
        assert client.directs == [("oc_g", "card_1", {"thread_id": "omt_A"})]

    async def test_toolless_final_non_topic_unchanged(self):
        from hermes_lark_streaming.composer.classify import CH_FINAL, ClassifyResult

        client = _FinalizeEngineClient()
        comp = _composer(client, {"om_a": "omt_A"})
        await comp.handle_send(
            "oc_g", "正文答案", "om_plain", {"notify": True},
            ClassifyResult(CH_FINAL, kind="final", raw_content="正文答案"),
        )
        assert client.replies == []
        assert client.directs == [("oc_g", "card_1", {})], "无话题：上游直发调用逐字不变"

    async def test_clarify_form_card_gets_topic_metadata(self, monkeypatch):
        """上游多选表单卡经内置 _send_interactive_card 发出 → 同样补齐话题元数据."""
        import sys
        import types

        entry = SimpleNamespace(multi_select=True, choices=["x", "y"], session_key="sk")
        tools = types.ModuleType("tools")
        gateway = types.ModuleType("tools.clarify_gateway")
        gateway.get_pending = lambda clarify_id: entry
        tools.clarify_gateway = gateway
        monkeypatch.setitem(sys.modules, "tools", tools)
        monkeypatch.setitem(sys.modules, "tools.clarify_gateway", gateway)

        a = _oneshot_adapter(None, {"om_a": "omt_A"})
        a._composer = None
        a._inbound_anchor = {"oc_g": ("om_a", time.monotonic())}
        a._clarify_state = {}
        a._send_interactive_card = AsyncMock(return_value=SimpleNamespace(success=True))
        await a.send_clarify("oc_g", "Q?", ["x", "y"], "cid_form", session_key="sk", metadata=None)
        meta = a._send_interactive_card.await_args.args[2]
        assert meta == {"thread_id": "omt_A", "reply_to_message_id": "om_a"}
