"""飞书卡片 i18n — 中英双语文本映射."""

from __future__ import annotations

__all__ = [
    "_LOCALES",
    "_T",
    "_i18n",
    "_t",
]

_LOCALES = ["zh_cn", "en_us"]

_T: dict[str, tuple[str, str]] = {
    "status_completed": ("Completed", "已完成"),
    "status_error": ("Error", "出错"),
    "status_stopped": ("Stopped", "已停止"),
    "elapsed": ("Elapsed {}", "耗时 {}"),
    "context": ("Context {}", "上下文 {}"),
    "processing": ("Processing...", "处理中..."),
    "api_calls": ("API", "API"),
    "history_offset": ("Offset", "偏移量"),
    "compression_exhausted": ("⚠ Context Full", "⚠ 上下文已满"),
    "cache": ("Cache {}", "缓存 {}"),
    # ── Context loading hint (first card only, removed on first token) ──
    "loading_context": ("Loading context...", "正在加载上下文..."),
    # ── Clarify interactive card (three-state: pending / submitted / confirmed) ──
    "clarify_select_placeholder": ("Quick select...", "快速选择..."),
    "clarify_input_placeholder": ("Type your answer...", "请输入你的回答..."),
    "clarify_selected": ("Selected: {}", "已选择: {}"),
    "clarify_submitted": ("Submitted, awaiting confirmation...", "已提交，等待确认..."),
    "clarify_retry": ("Retry submission", "重试提交"),
    "clarify_confirmed": ("Confirmed", "已确认"),
    # v2.0.21：过期/重启后点击澄清卡的回调提示（clarify._expired_response）
    "clarify_expired": ("This clarify card has expired or the session was restarted. Please ask again.",
                        "该澄清卡片已过期或会话已重启，请重新发起提问。"),
    "cost_estimated": ("${} (est.)", "${} (估算)"),
    "cost_actual": ("${} (actual)", "${} (实报)"),
    "cost_included": ("Free", "免费"),
    # ── Unified panel i18n ──
    "agent_process": ("agent loop", "agent loop"),
    "rounds": ("{} rounds", "{} 轮"),
    "tools_count": ("{} tools", "{} 个工具"),
    "round_n": ("Round {}", "第 {} 轮"),
    # UX-1a（审计，2026-11-09）：元素/字节裁剪提示——旧措辞「还有 N 项已折叠」
    # 不实：裁剪是把面板子项从卡片实体删除（cardkit_update 全量替换），展开
    # 面板即证项已不在（非折叠收起）。措辞改诚实「已省略」，并补 en 语种
    # （旧提示纯 zh——卡片 locales 恒 ["zh_cn","en_us"]，en 用户看中文提示）。
    "trim_hint": ("⚡ {} earlier steps omitted", "⚡ 前 {} 项已省略"),
    # UX-3b（审计）：cron 卡分块上限截断标记（build_cron_card 超 10 块截断）。
    "cron_truncated": ("…(truncated)", "…（内容过长，已截断）"),
    # v2.0.26：clarify 暂停行（engine.suspend_for_clarify → 面板状态行）。
    # 行语言取 en（与面板既有 hermes 进度行「🔍 Searching...」等一致——
    # status_lines 是单语文本通道，卡片级 i18n 仅标题/页脚元素支持）。
    # emoji ⏸ 与 hermes 边界占位（💬 Waiting for your choice...）刻意区分：
    # 面板行语法（classify._is_progress_frame_text）把 💬 行归思考块，⏸ 不冲突。
    "clarify_wait": ("⏸ Waiting for your choice...", "⏸ 等待你的选择…"),
    # v2.2.0（一轮一卡）：回合进行中用户插话（宿主 steer/redirect 并入当前回合）
    # 记一行面板；💬 前缀归思考块（面板行语法），措辞以中文为准（engine 取 zh）。
    "interjection": ("💬 Admin interjection: {}", "💬 管理员插话：{}"),
    # v2.2.0：续卡标注（整卡超 29,000 字节按段落切出续卡，正文首行）。
    "continued": ("(cont. {})", "（续 {}）"),
    # v2.2.0：回合终点无任何正文与说明时的兜底正文（正文不得为空）。
    "turn_cancelled": ("⏹ Cancelled", "⏹ 已取消"),
    "turn_failed": ("⚠️ Failed", "⚠️ 处理失败"),
    "turn_no_reply": ("✅ Done", "✅ 已完成"),
    # v2.2.0 第 2 轮（审计 #4/#5）：正文超出单卡上限时的卡片预览说明行。
    # body_preview：回合进行中、正文用途未定（可能只是工具前说明）——全文保留，
    # 回合结束确认为结论后按续卡完整展示；body_overflow：无法安全切分，全文
    # 已另以原生消息发送（内容永不丢）。
    "body_preview": ("… (long reply — full text shown when the turn completes)",
                     "…（内容较长，回合结束后完整展示）"),
    "body_overflow": ("… (too long for one card — full text sent as a separate message)",
                      "…（正文超出单卡上限，完整内容已另以消息发送）"),
}

def _i18n(en: str, zh: str) -> dict[str, str]:
    return {"zh_cn": zh, "en_us": en}

def _t(key: str) -> dict[str, str]:
    """简写: _t("processing") → _i18n(*_T["processing"])。"""
    return _i18n(*_T[key])
