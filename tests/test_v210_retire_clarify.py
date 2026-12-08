"""v2.1.0 顺手修复：``retire_clarify_card`` 表单卡超时收口 / 单选卡完整委托.

旧实现两处缺陷：
1. 模块缺 ``json`` 的模块级导入 → 表单卡（multi/text）超时路径 ``json.dumps`` 抛 NameError；
2. 先 ``pop`` 状态再判断 ``form_kind`` → 单选按钮卡委托 ``super().retire_clarify_card`` 时
   基类拿到的是已被弹出的空状态，直接 return，单选卡超时永不收口。

修复后：先只读判断 ``form_kind``；单选卡状态原样交基类；只有表单卡由插件 pop + patch。
"""

from __future__ import annotations

import json
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from hermes_lark_streaming.plugin import adapter as A


def _bare_adapter() -> A.FeishuStreamingAdapter:
    inst = A.FeishuStreamingAdapter.__new__(A.FeishuStreamingAdapter)
    inst._client = SimpleNamespace(
        im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(patch="PATCH_FN"))),
    )
    inst._run_blocking = AsyncMock(return_value=SimpleNamespace(code=0))
    inst._response_succeeded = lambda response: True
    return inst


def _facade() -> ModuleType:
    facade = ModuleType("stub_feishu_facade")
    facade.PatchMessageRequestBody = "BODY_CLS"
    facade.PatchMessageRequest = "REQUEST_CLS"
    facade._sdk_build = lambda cls, **fields: {"cls": cls, **fields}
    return facade


@pytest.mark.asyncio
async def test_form_card_timeout_patched_to_settled_card(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(A, "_builtin", _facade())
    inst = _bare_adapter()
    inst._clarify_state = {
        "cid-form": {"message_id": "om_form", "form_kind": "multi", "question": "选哪些？",
                     "session_key": "sk", "chat_id": "oc_x"},
    }
    base_retire = AsyncMock()
    monkeypatch.setattr(A.FeishuStreamingAdapter.__mro__[1], "retire_clarify_card", base_retire,
                        raising=False)

    await inst.retire_clarify_card("cid-form", "已超时")

    base_retire.assert_not_awaited()  # 表单卡不交基类（基类 1.0 结算卡会被飞书 200830 拒绝）
    assert "cid-form" not in inst._clarify_state
    inst._run_blocking.assert_awaited_once()
    patch_fn, request = inst._run_blocking.await_args.args
    assert patch_fn == "PATCH_FN"
    assert request["cls"] == "REQUEST_CLS" and request["message_id"] == "om_form"
    body = request["request_body"]
    assert body["cls"] == "BODY_CLS"
    card = json.loads(body["content"])
    assert card["schema"] == "2.0"
    assert "已超时" in json.dumps(card, ensure_ascii=False)
    assert "选哪些？" in json.dumps(card, ensure_ascii=False)


@pytest.mark.asyncio
async def test_single_choice_timeout_delegates_with_full_state(monkeypatch: pytest.MonkeyPatch) -> None:
    inst = _bare_adapter()
    state = {"message_id": "om_btn", "question": "选一个？", "session_key": "sk", "chat_id": "oc_x"}
    inst._clarify_state = {"cid-btn": dict(state)}
    seen: dict = {}

    async def base_retire(self, clarify_id, notice):
        # 基类被调用时状态必须完整（它自己 pop 后再 patch 成结算卡）
        seen["state"] = dict(self._clarify_state.get(clarify_id) or {})
        seen["args"] = (clarify_id, notice)
        self._clarify_state.pop(clarify_id, None)

    monkeypatch.setattr(A.FeishuStreamingAdapter.__mro__[1], "retire_clarify_card", base_retire,
                        raising=False)

    await inst.retire_clarify_card("cid-btn", "已超时")

    assert seen["args"] == ("cid-btn", "已超时")
    assert seen["state"] == state
    inst._run_blocking.assert_not_awaited()  # 插件自身不 patch 单选卡
