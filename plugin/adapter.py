"""FeishuStreamingAdapter — V2 纯 platform 流式卡片适配器（零钩子）.

架构：继承 hermes 内置 ``FeishuAdapter``（连接/入站/媒体/threads 等全部能力
零损失），只重写出站语义层：``send`` / ``edit_message`` / ``delete_message`` /
``send_clarify`` / ``_handle_card_action_event``。出站帧经 ``FrameComposer``
分类后路由到 CardKit 流式卡片或原生路径。

注册协议：``register(ctx)`` 调用官方 ``ctx.register_platform``，平台名
``feishu-streaming``；依赖检查 / 独立发送 / yaml 配置等辅助函数全部复用内置
实现（同一模块导入，签名漂移在启动时 fail-fast 暴露）。
"""

from __future__ import annotations

import inspect
import json
import logging
import os
import re
import sys
import time
import asyncio
from typing import Any

_logger = logging.getLogger("hermes_lark_streaming")

# ── 飞书基类适配器导入（官方插件优先，旧内置兜底）──────────────────────────
# v2.1.0（Hermes 1.0.0 适配）：Hermes 自 v0.23.6 起把飞书移出核心，改为官方
# ``feishu`` 插件。1.0.0 加载器（hermes_cli/plugins_loader.py
# ``_directory_module_name`` / ``_load_directory_module``）把目录插件导入为
# ``hermes_plugins.<slug>``：首个 profile 为裸名 ``hermes_plugins.feishu``，其他
# profile 带 ``__home_<sha256(scope_key)[:12]>`` 后缀。依赖顺序（plugin.yaml
# ``requires_plugins``，hermes_cli/plugins_manifest.py ``resolve_plugin_load_order``）
# 保证官方插件先 import + register()，因此这里只从 ``sys.modules`` 复用**已加载**
# 的官方包——绝不 spec_from_file_location 二次加载（会产生第二份 FeishuAdapter
# 类身份与第二份 lark WS 隔离状态）。
_OFFICIAL_PLUGIN_ID = "feishu"
_OFFICIAL_PKG_BARE = "hermes_plugins.feishu"
_OFFICIAL_PKG_RE = re.compile(r"^hermes_plugins\.feishu(?:__home_[0-9a-f]+)?$")

# 旧内置路径（Hermes ≤0.23.5 核心自带飞书；多候选路径，跨版本防御）
_BUILTIN_CANDIDATES = (
    "plugins.platforms.feishu.adapter",
    "hermes.plugins.platforms.feishu.adapter",
    "hermes_plugins.platforms.feishu.adapter",
)

# 基类缺失时的统一指引（register() / 导入错误 / 文档同口径）
_INSTALL_GUIDE = (
    "Hermes ≥0.23.6 需要安装并启用官方 `feishu` 插件（`hermes plugins install feishu` / "
    "`hermes plugins enable feishu`），并保持 `platforms.feishu.enabled: false` 以免与 "
    "feishu-streaming 重复连接。"
)


def _current_scope_digest() -> str | None:
    """当前 profile 的模块名后缀摘要（与 1.0.0 ``_directory_module_name`` 同算法）。

    1.0.0：``scope_key = hermes_home_key(home)``（hermes_cli/plugins.py PluginManager.__init__），
    后缀 = ``sha256(scope_key)[:12]``。加载期 ``_plugin_home_scope`` 已把当前 home 绑为
    上下文，``hermes_home_key()`` 即返回本 profile 的键。无法判断时返回 None。
    """
    try:
        import hashlib

        from hermes_constants import hermes_home_key

        return hashlib.sha256(str(hermes_home_key()).encode("utf-8")).hexdigest()[:12]
    except Exception:  # noqa: BLE001 — 无 hermes / 旧版：退化为裸名优先
        return None


def _select_official_package(names: list[str]) -> tuple[str, str] | None:
    """多个官方包候选时的选择规则：当前 profile 后缀 → 裸名 → 字母序。"""
    if not names:
        return None
    ordered = sorted(names)
    digest = _current_scope_digest()
    if digest:
        own = f"{_OFFICIAL_PKG_BARE}__home_{digest}"
        if own in ordered:
            return own, "current profile"
    if _OFFICIAL_PKG_BARE in ordered:
        return _OFFICIAL_PKG_BARE, "bare name"
    return ordered[0], "alphabetical"


def _official_package_names() -> list[str]:
    """``sys.modules`` 中已加载的官方飞书插件包名（只认包本身，不含子模块）。"""
    return sorted(
        name for name, mod in list(sys.modules.items())
        if mod is not None and _OFFICIAL_PKG_RE.match(name)
    )


def _import_legacy_builtin(errors: list[str] | None = None) -> Any:
    """旧内置飞书适配器（Hermes ≤0.23.5）；全部失败抛 ImportError。"""
    import importlib

    errors = [] if errors is None else errors
    for path in _BUILTIN_CANDIDATES:
        try:
            return importlib.import_module(path)
        except Exception as exc:  # noqa: BLE001 — 记录并尝试下一个候选
            errors.append(f"{path}: {exc}")
    raise ImportError(
        "feishu-streaming: cannot import Feishu base adapter. "
        "Tried:\n  " + "\n  ".join(errors)
    )


def _import_builtin() -> Any:
    """解析飞书基类所在模块：a) 已加载的官方 ``feishu`` 插件；b) 旧内置路径。"""
    import importlib

    errors: list[str] = []
    names = _official_package_names()
    picked = _select_official_package(names)
    if picked is not None:
        pkg, reason = picked
        try:
            module = importlib.import_module(pkg + ".adapter")
            if getattr(module, "FeishuAdapter", None) is None:
                raise ImportError(f"{pkg}.adapter has no FeishuAdapter")
            _logger.info(
                "feishu-streaming: base adapter from official plugin %s.adapter (%s; candidates=%s)",
                pkg, reason, names,
            )
            return module
        except Exception as exc:  # noqa: BLE001 — 官方包异常时回退旧内置路径
            errors.append(f"{pkg}.adapter: {exc}")
    else:
        errors.append(
            f"{_OFFICIAL_PKG_BARE}[__home_*]: official '{_OFFICIAL_PLUGIN_ID}' plugin not loaded"
        )
    try:
        return _import_legacy_builtin(errors)
    except ImportError as exc:
        raise ImportError(f"{exc}\n{_INSTALL_GUIDE}") from None


# 导入期即尝试绑定真实基类（v2.0.0 生产修复）：hermes 进程内（网关/CLI/插件
# 加载器）此刻 ``plugins.platforms.feishu.adapter`` 已可导入，直接绑定 →
# 类身份唯一、零参 super 的 ``__class__`` cell 与类一致。仅纯 SDK 环境（无
# hermes）回退占位基类。
#
# 历史：原实现惰性到 register() 才换基，而 ``type()`` 重建会借用旧类的方法
# 函数对象（``__class__`` cell 指向旧类）→ 首次实例化 super() 身份错乱；
# ``__bases__`` 原地赋值在 CPython 3.12+ 直接 TypeError（deallocator 差异）。
# 两条路都不通，唯一稳妥做法就是导入期绑定。
#
# v2.1.0（Hermes 1.0.0）：基类来自官方 ``feishu`` 插件；requires_plugins 保证它先于
# 本插件 import + register()，导入期绑定仍是主路径。万一导入期官方包尚未加载
# （加载顺序被打乱等边缘场景），register() 时的重建改为“克隆方法函数并把
# ``__class__`` cell 指向新类”（见 _rebuild_class_with_real_base），零参 super()
# 身份正确，不再 fail-fast。
_builtin: Any = None
_BUILTIN_IMPORT_ERROR: Exception | None = None


def _get_builtin() -> Any:
    global _builtin, _BUILTIN_IMPORT_ERROR
    if _builtin is None:
        try:
            _builtin = _import_builtin()
        except ImportError as exc:
            _BUILTIN_IMPORT_ERROR = exc
            raise
    return _builtin


def _builtin_attr(name: str) -> Any:
    return getattr(_get_builtin(), name)


class _MissingBuiltin:
    """hermes 缺失时的占位基类：类型可定义，register/实例化时 fail-fast。"""


# 导入期绑定：hermes 在 → 真实基类（生产路径，类身份唯一）；hermes 不在 → 占位基类
try:
    _FeishuAdapter: Any = _get_builtin().FeishuAdapter
except Exception:  # noqa: BLE001 — 纯 SDK / 卡片引擎独立使用 / 测试环境
    _FeishuAdapter = _MissingBuiltin


PLATFORM_NAME = "feishu-streaming"

# v2.0.32（审计 P2 内存卫生）：入站锚/session_key 缓存上限。键均为 chat_id，每项百字节级；
# 无上限增长在长命网关进程里无意义地积累（退出的会话永不释放）。
# 超限淘汰最旧一半（锚缓存按时间戳，session 表按插入序）——活跃会话远小于上限，淘汰不会触及。
_ANCHOR_CACHE_MAX = 256

# ── 活跃适配器注册表（供状态卡等模块级设施获取运行状态）────────────
import weakref


def _message_kind(event: Any) -> str:
    """把 Hermes MessageEvent.message_type 归一为 message/command.

    Hermes 的 ``message_type`` 是 ``MessageType`` 枚举（value 为 str）；
    直接与字符串比较恒 False。这里统一取 ``.value``，兼容裸字符串。
    """
    mt = getattr(event, "message_type", None)
    mt_value = getattr(mt, "value", mt)
    if isinstance(mt_value, str) and mt_value.strip().lower() == "command":
        return "command"
    return "message"


def _steer_buffer(agent: Any) -> str | None:
    """v2.2.0 第 2 轮（审计 #7）：运行中 agent 的 steer 注入缓冲（宿主 interrupt_control
    ``_pending_steer``，steer() 追加、agent 在工具批次后取走）；读不到 → None（不做识别）."""
    try:
        if not hasattr(agent, "_pending_steer") and "_pending_steer_parts" not in vars(agent):
            return None
        return str(getattr(agent, "_pending_steer", None) or "")
    except Exception:  # noqa: BLE001
        return None


def _steer_admits(added: str, mid: str, text: str) -> bool:
    """v2.2.0 第 2 轮（审计 #7）：steer 缓冲新增部分是否确为本条消息.

    宿主注入文本带 origin JSON（``"message_id": "<id>"``）——按 JSON 键值精确匹配本消息 id；
    新增部分里只要出现 ``"message_id"`` 键（含 redact_pii 散列后的 id）就只认 id，不再用正文
    （避免并发 steer 的另一条消息正文恰好包含本条短文本而误记）。仅当新增部分完全没有
    origin（旧宿主）时，才认「新增部分逐行之一归一化后等于本条正文（可带 [发送者] 标签）」.
    """
    if not added:
        return False
    if '"message_id"' in added:
        return bool(mid) and f'"message_id": {json.dumps(mid, ensure_ascii=True)}' in added
    norm_text = " ".join(text.split())
    if not norm_text:
        return False
    if " ".join(added.split()) == norm_text:
        return True
    for line in added.split("\n"):
        norm_line = " ".join(line.split())
        if norm_line == norm_text or (norm_line.startswith("[") and norm_line.endswith("] " + norm_text)):
            return True
    return False


def _kw_supported(fn: Any, name: str) -> bool:
    """v2.2.0 第 2 轮：可调用对象是否接受关键字参数 ``name``（兼容旧 composer 替身）."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())

_ACTIVE_ADAPTERS: weakref.WeakSet[Any] = weakref.WeakSet()


def get_active_adapters() -> list[Any]:
    """当前存活的 FeishuStreamingAdapter 实例列表。"""
    return list(_ACTIVE_ADAPTERS)


def _any_card_client() -> Any:
    """任一活跃适配器的 CardKit 客户端（无则 None）。"""
    for adapter in _ACTIVE_ADAPTERS:
        client = adapter._get_card_client()
        if client is not None:
            return client
    return None


# ── CardKit 客户端构建 ──────────────────────────────────────────────────────
def _client_config_for(adapter: Any) -> Any:
    """从内置适配器实例提取凭证，构造 FeishuClientConfig."""
    from ..feishu.client import FeishuClientConfig

    domain_name = str(getattr(adapter, "_domain_name", "") or os.environ.get("FEISHU_DOMAIN", "feishu")).lower()
    if domain_name == "lark":
        base = "https://open.larksuite.com/open-apis"
    else:
        base = "https://open.feishu.cn/open-apis"
    return FeishuClientConfig(
        app_id=str(getattr(adapter, "_app_id", "") or ""),
        app_secret=str(getattr(adapter, "_app_secret", "") or ""),
        base_url=base,
    )


# ── 卡片构建工厂（桥接 cardkit 引擎与插件配置）──────────────────────────────
class _CardFactory:
    """按插件配置构建流式卡片 / 终态卡片."""

    def __init__(self, config: Any) -> None:
        self._config = config

    def _params(self) -> dict[str, Any]:
        cfg = self._config
        boolget = lambda name, default: bool(getattr(cfg, name, default))
        return {
            "streaming_panel_expanded": boolget("streaming_panel_expanded", True),
            "print_strategy": str(getattr(cfg, "print_strategy", "delay") or "delay"),
            "print_step": int(getattr(cfg, "print_step", 4) or 4),
        }

    def streaming(
        self,
        *,
        status_lines: list[str] | None = None,
        answer_text: str = "",
        panel_title: str = "",
        status_durations: dict[str, str] | None = None,
        status_times: list[float] | None = None,
    ) -> dict[str, Any]:
        from ..cardkit.cards import build_streaming_card_v2

        params = self._params()
        return build_streaming_card_v2(
            status_lines=status_lines, answer_text=answer_text, panel_title=panel_title,
            status_durations=status_durations, status_times=status_times, **params,
        )

    def final(self, **_: Any) -> dict[str, Any]:
        # V2 终态不重建卡片（answer 元素由 stream_element 落终值）。
        # 保留工厂位：V2.1 折叠状态区 / footer 时在此扩展。
        from ..cardkit.cards import build_streaming_card_v2

        params = self._params()
        params["include_loading_hint"] = False
        return build_streaming_card_v2(**params)


# ── 适配器 ──────────────────────────────────────────────────────────────────
class FeishuStreamingAdapter(_FeishuAdapter):  # type: ignore[misc,valid-type]
    """流式卡片版飞书适配器 — 内置能力全继承，出站语义层重写."""

    PLATFORM_LABEL = "Feishu / Lark (Streaming Cards)"

    # 回退原生流式（与内置飞书平台一致的 edit-based 流）：
    # 原生帧通道的快照不含网关最终拼的推理预影，推理会被吞掉；
    # edit-based 流的最终编辑是全量终值（含预影），才能进卡片收口搬运。
    # 工具边界的“多卡片同族防御”由 composer 的 per-chat 帧串行化 + edit 路径兜底，
    # 不再依赖原生通道的 cumulative 语义。
    SUPPORTS_NATIVE_STREAMING = False

    def __init__(self, config: Any) -> None:
        super().__init__(config)
        # v2.0.31 入站锚点存根：内置飞书的 _reply_anchor_for_event（base.py:158）
        # 对自定义平台名（feishu-streaming ≠ feishu）不走 feishu 话题分支，
        # 且网关进度/流式通道的 send() 实测 reply_to=None metadata=None
        #（2026-11-07 anchor-trace 实锤 17:52:55）→ 建卡永远无锚直发。
        # 与内置飞书行为对齐：入站事件到达时记下 message_id，出站 send()
        # 无显式锚时回退最近入站锚（仅限无 metadata 的回合内帧；
        # cron/notify 等带标记投递不回退，防错锚到旧用户消息）。
        self._inbound_anchor: dict[str, tuple[str, float]] = {}
        # v2.0.36 话题模式群：入站消息 ID → 所属话题 ID（仅 omt_）。hermes 本体只对
        # 平台名恰为 feishu 的事件补话题元数据，本平台拿不到 → 插件自记；按消息 ID
        # 建键（非 chat_id）：同群多话题并发时按锚点消息找话题，不串话题。
        self._inbound_thread: dict[str, tuple[str, float]] = {}
        # 本地修复：入站事件类型存根（mid → (kind, timestamp)）——final 门据此
        # 区分「普通文本/媒体回合 final」与「斜杠命令 final」。命令回复保持
        # oneshot 静态卡语义；普通回合 final 走 composer turn 卡（reasoning 可折叠）。
        self._inbound_event_kind: dict[str, tuple[str, float]] = {}
        # v2.0.31 页脚 model 会话化：chat_id → session_key（入站时记录），
        # 供 _resolve_session_model 查会话级 /model override。
        self._session_keys: dict[str, str] = {}

        # v2.0.4（原服务器 v2.0.2 热补丁回流仓库）：平台身份对齐注册名。内置基类
        # 硬编码 Platform.FEISHU，使 source.platform(feishu) 与 adapter 注册键
        # (feishu-streaming) 错配：_owning_profile/_delivery_adapter_for 查不到
        # 本适配器 → stream consumer 不建 → 答案帧无 expect_edits → 分类全落
        # CH_PLAIN 纯文本。对齐后：卡片流式 / 状态面板 / 思考进度 / 澄清卡整链恢复。
        try:
            from gateway.config import Platform as _Platform

            self.platform = _Platform(PLATFORM_NAME)
        except Exception:  # 无 hermes 环境（测试/独立使用）跳过
            _logger.debug(
                "feishu-streaming: platform identity alignment skipped", exc_info=True,
            )
        self._probe_override_surface()
        self._card_config = self._make_config()
        self._card_factory = _CardFactory(self._card_config)
        self._card_client: Any = None
        from ..composer.engine import FrameComposer

        self._composer = FrameComposer(
            get_client=self._get_card_client,
            build_card=self._card_factory.streaming,
            build_final_card=self._card_factory.final,
            config=self._card_config,
            model_resolver=self._resolve_session_model,
            thread_resolver=self._thread_for_anchor,
            native_sender=self._native_text_send,
        )
        # 不再注册 reasoning 隐藏流 / 工具耗时等增强钩子——
        # 本插件定位与内置飞书平台一致：仅做消息→卡片封装。
        # 这是全量恢复内置行为、去掉与上游的非必要耦合。
        _ACTIVE_ADAPTERS.add(self)

    # ── 初始化辅助 ──────────────────────────────────────────────────────
    def _make_config(self) -> Any:
        try:
            from ..config import Config

            return Config()
        except Exception:
            _logger.debug("feishu-streaming: plugin Config unavailable — defaults in use", exc_info=True)
            return None

    def _probe_override_surface(self) -> None:
        """继承面探测：重写点缺失即 fail-fast（跨版本重构的显式暴露）."""
        if self.__class__.__bases__[0] is _MissingBuiltin:  # pragma: no cover — register 前不会实例化
            raise RuntimeError(
                "feishu-streaming: cannot instantiate before register() — hermes builtin missing"
            )
        missing = [name for name in ("send", "edit_message", "send_clarify") if not hasattr(super(), name)]
        if missing:
            raise RuntimeError(
                f"feishu-streaming: built-in FeishuAdapter surface drift — missing: {missing}. "
                "Refusing to start with a broken inheritance chain."
            )
        # clarify/审批/选择器走内置 _CARD_ACTION_ROUTES 同步路由
        # （_on_card_action_trigger），不再经 _handle_card_action_event 旁路；
        # 探测路由表本体存在即可，缺失则 clarify 等交互卡回调会失配。
        routes = getattr(super(), "_CARD_ACTION_ROUTES", None)
        if routes is None:
            _logger.warning(
                "feishu-streaming: built-in FeishuAdapter has no _CARD_ACTION_ROUTES "
                "— interactive card callbacks (clarify/approval/picker) may be inert on this hermes version"
            )

    def _get_card_client(self) -> Any:
        if self._card_client is None:
            if not getattr(self, "_app_id", "") or not getattr(self, "_app_secret", ""):
                return None
            try:
                from ..feishu.client import FeishuClient

                self._card_client = FeishuClient(_client_config_for(self))
            except Exception:
                _logger.warning("feishu-streaming: FeishuClient init failed", exc_info=True)
                return None
        return self._card_client

    # ── 出站语义层重写 ──────────────────────────────────────────────────
    def _resolve_outbound_anchor(
        self, chat_id: str, reply_to: str | None, metadata: dict[str, Any] | None,
    ) -> str | None:
        """v2.0.31 入站锚回退（纯函数，可单测）.

        进度/流式通道实测 send(reply_to=None, metadata=None)（anchor-trace
        17:52:55）——metadata.reply_to_message_id 回路覆盖不了进度首帧。
        与内置飞书"回复触发消息"同语义：无显式锚、且 metadata 为空
        （回合内帧，非 cron/notify 投递）时，回退最近入站用户消息 ID。
        10 分钟 TTL 防陈旧锚；om_ 前缀校验防合成 task_id 误锚。
        """
        if (reply_to or "").strip():
            return reply_to
        if metadata:
            return None
        # 防御：bare __new__ 构造（旧测试/独立使用）可能无该属性
        cached = getattr(self, "_inbound_anchor", {}).get(chat_id)
        if cached and (time.monotonic() - cached[1]) < 600 and cached[0].startswith("om_"):
            return cached[0]
        return None

    def _thread_for_anchor(self, anchor: str | None) -> str | None:
        """v2.0.36：锚点消息所属话题 ID（omt_）；未记录/非 om_ 锚 → None."""
        mid = str(anchor or "").strip()
        if not mid.startswith("om_"):
            return None
        # 防御：bare __new__ 构造（旧测试/独立使用）可能无该属性
        cached = getattr(self, "_inbound_thread", {}).get(mid)
        return cached[0] if cached else None

    async def _handle_message_with_guards(self, event: Any) -> None:
        """v2.0.31 入站锚存根：记录触发消息 ID 供出站 send() 无锚时回退.

        内置飞书的回复锚来自网关 _reply_anchor_for_event；本平台名
        （feishu-streaming）不在其 feishu 分支内，且进度/流式通道实测
        send(reply_to=None, metadata=None)——锚断在建卡前。此处对齐内置
        语义：入站事件先记锚，再走基类管线（只加记录，不改任何路由）。
        """
        mid = str(getattr(event, "message_id", "") or "")
        chat_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        if mid.startswith("om_") and chat_id:
            self._inbound_anchor[chat_id] = (mid, time.monotonic())
            # 本地修复：记录该锚点的事件类型（message/command）。命令 final 保持
            # oneshot；普通文本/媒体回合 final 走 turn 卡。
            # Hermes 的 message_type 是 MessageType 枚举（value 为 str）；
            # 直接与字符串比较恒 False，会把命令 final 误判成普通消息。
            kind = _message_kind(event)
            kinds = getattr(self, "_inbound_event_kind", None)
            if kinds is None:  # 防御：bare __new__ 构造（旧测试/独立使用），同 _inbound_thread
                kinds = self._inbound_event_kind = {}
            kinds[mid] = (kind, time.monotonic())
            # 入站事件类型缓存与锚点缓存同生命周期（LRU 淘汰最旧一半）
            if len(kinds) > _ANCHOR_CACHE_MAX:
                oldest = sorted(kinds, key=lambda k: kinds[k][1])
                for k in oldest[: len(oldest) // 2]:
                    kinds.pop(k, None)
            # v2.0.32：超限淘汰最旧一半（长命网关进程内存卫生）
            if len(self._inbound_anchor) > _ANCHOR_CACHE_MAX:
                oldest = sorted(self._inbound_anchor,
                                key=lambda k: self._inbound_anchor[k][1])
                for k in oldest[: len(oldest) // 2]:
                    self._inbound_anchor.pop(k, None)
        # v2.0.36：记录入站消息所属话题（话题模式群 thread_id=omt_...；普通群/私聊
        # 为 None 不记）。淘汰方式同 _inbound_anchor。
        thread_id = str(getattr(getattr(event, "source", None), "thread_id", "") or "").strip()
        if mid.startswith("om_") and thread_id.startswith("omt_"):
            threads = getattr(self, "_inbound_thread", None)
            if threads is None:  # 防御：bare __new__ 构造（旧测试/独立使用）
                threads = self._inbound_thread = {}
            threads[mid] = (thread_id, time.monotonic())
            if len(threads) > _ANCHOR_CACHE_MAX:
                oldest = sorted(threads, key=lambda k: threads[k][1])
                for k in oldest[: len(oldest) // 2]:
                    threads.pop(k, None)
        # v2.0.31 页脚 model 会话化：记录本 chat 的 session_key（官方
        # build_session_key 单一事实源；失败不影响入站管线）。
        try:
            from ..compat import build_session_key

            sk = str(build_session_key(event.source) or "")
            if chat_id and sk:
                self._session_keys[chat_id] = sk
                # v2.0.32：超限淘汰最旧一半（dict 插入序即时间序）
                if len(self._session_keys) > _ANCHOR_CACHE_MAX:
                    for k in list(self._session_keys)[: len(self._session_keys) // 2]:
                        self._session_keys.pop(k, None)
        except Exception:  # noqa: BLE001 — 页脚装饰数据，尽力而为
            _logger.debug("feishu-streaming: session key capture skipped", exc_info=True)
        # v2.2.0 第 2 轮（审计 #2）：入站消息 id → 宿主 session key 登记（出站帧按
        # 锚点定位会话槽位，同群并发会话不串卡）。
        host_sk = self._host_session_key(event)
        try:
            if chat_id and host_sk is not None:
                self._composer.note_inbound(chat_id, mid, host_sk)
        except Exception:  # noqa: BLE001 — 路由登记尽力而为
            _logger.debug("feishu-streaming: inbound session note skipped", exc_info=True)
        # v2.2.0 插话识别（第 2 轮审计 #7 重写）：入站前对宿主运行中回合拍快照，
        # 基类管线（含同步忙时分流）返回后只认明确的 steer/redirect 接纳证据。
        probe = self._interjection_probe(event, chat_id, host_sk)
        await super()._handle_message_with_guards(event)
        if probe is not None:
            await self._note_interjection_if_folded(event, chat_id, mid, probe)

    def _host_session_key(self, event: Any) -> str | None:
        """v2.2.0 第 2 轮（审计 #2）：宿主会话键（一轮一卡的会话分道绑定键）.

        优先宿主适配器自身的 ``_event_session_key``——它按本平台配置读
        group_sessions_per_user / thread_sessions_per_user，与宿主会话划分、
        忙时分流同一事实源；兼容层 build_session_key 只用默认参数，同群按话题/
        用户分会话的配置下会把不同会话并成一道，仅作回退。取不到 → None。
        """
        try:
            fn = getattr(self, "_event_session_key", None)
            if callable(fn):
                sk = fn(event)
                if sk:
                    return str(sk)
        except Exception:  # noqa: BLE001 — 宿主私有表面跨版本防御
            _logger.debug("feishu-streaming: host session key failed", exc_info=True)
        try:
            from ..compat import build_session_key

            sk = build_session_key(event.source)
            return str(sk) if sk else None
        except Exception:  # noqa: BLE001
            return None

    def _interjection_probe(self, event: Any, chat_id: str, session_key: str | None) -> dict | None:
        """v2.2.0 第 2 轮（审计 #7）：入站前对宿主运行中回合拍快照（插话判定基线）.

        只在「本会话宿主忙（_active_sessions 有守卫）+ 宿主会话状态可读 + 有
        运行中 agent」时返回快照；宿主私有表面一律 getattr 防御，任一缺失即
        不做插话识别（宁可漏记，不可误记）。
        """
        try:
            if not chat_id or session_key is None or _message_kind(event) == "command":
                return None
            active = getattr(self, "_active_sessions", None)
            if active is None or session_key not in active:
                return None
            runner = getattr(self, "gateway_runner", None)
            peek = getattr(runner, "_peek_session_state", None)
            if not callable(peek):
                return None
            turn = getattr(peek(session_key), "turn", None)
            agent = getattr(turn, "agent", None)
            opener = getattr(turn, "event", None)
            if agent is None or opener is None:
                return None
            running_fn = getattr(turn, "running_event", None)
            running = running_fn() if callable(running_fn) else opener
            return {
                "sk": session_key, "runner": runner, "turn": turn, "agent": agent,
                "opener": opener,
                "running_mid": str(getattr(running or opener, "message_id", "") or ""),
                "override": getattr(opener, "reply_anchor_override", None),
                "steer": _steer_buffer(agent),
            }
        except Exception:  # noqa: BLE001 — 插话识别尽力而为
            _logger.debug("feishu-streaming: interjection probe skipped", exc_info=True)
            return None

    async def _note_interjection_if_folded(
        self, event: Any, chat_id: str, mid: str, probe: dict,
    ) -> None:
        """v2.2.0 第 2 轮（审计 #7）：只认明确的 steer/redirect 接纳证据记插话行.

        宿主接纳插话只有两条路（run_busy._resolve_busy_steer_or_redirect）：
        - redirect（interrupt 模式改道）：_redirect_active_turn 把运行中回合的
          开场事件 reply_anchor_override 改成本消息锚点——快照前后由「非本锚」
          变为「本锚」即确证；
        - steer：agent.steer() 把注入文本追加进 agent 的 steer 缓冲
          （_pending_steer；宿主 _steer_text_with_origin 注入文本带本消息
          message_id 与原文）——快照后新增部分的 origin JSON 精确含本消息 id
          即确证（无 origin 的旧宿主才退到正文全等，见 _steer_admits）。
          注意不用 _turn_user_intervened：interrupt()（interrupt_control:201）
          同样置位，普通打断（排队为下一回合）会被误判。
        另须同时满足：宿主仍是同一运行中回合（turn/agent/开场事件同一对象、
        运行事件 id 未变）、本会话待处理槽为空且本消息不在持久 FIFO（排队 =
        下一回合）、composer 活跃卡正属于该运行中回合。授权拒绝/控制回复/文本
        防抖（稍后才分流）/持久 FIFO/普通打断都拿不到上述证据 → 不记。
        agent 在分流返回前就把 steer 缓冲取走（竞态）→ 漏记（可接受）。
        """
        try:
            runner = probe["runner"]
            sk = probe["sk"]
            turn = getattr(runner._peek_session_state(sk), "turn", None)
            if (turn is not probe["turn"] or getattr(turn, "agent", None) is not probe["agent"]
                    or getattr(turn, "event", None) is not probe["opener"]):
                return
            running_fn = getattr(turn, "running_event", None)
            running = running_fn() if callable(running_fn) else probe["opener"]
            if str(getattr(running or probe["opener"], "message_id", "") or "") != probe["running_mid"]:
                return
            pending = getattr(self, "_pending_messages", None)
            if pending is not None and sk in pending:
                return  # 待处理槽有本会话排队消息：无法排除本条被排队
            fifo_fn = getattr(runner, "_overflow_queue", None)
            if callable(fifo_fn):
                try:
                    fifo = fifo_fn(sk)
                    if fifo is not None and any(item is event for item in list(fifo)):
                        return
                except Exception:  # noqa: BLE001 — FIFO 不可读 → 无法排除排队，不记
                    return
            opener = probe["opener"]
            text = str(getattr(event, "text", "") or "")
            redirected = (probe["override"] != mid
                          and str(getattr(opener, "reply_anchor_override", "") or "") == mid)
            steered = False
            before, after = probe["steer"], _steer_buffer(probe["agent"])
            if before is not None and after is not None and after.startswith(before) and len(after) > len(before):
                steered = _steer_admits(after[len(before):], mid, text)
            if not (redirected or steered):
                return
            await self._composer.note_interjection(
                chat_id, text, message_id=mid, session_key=sk, turn_anchor=probe["running_mid"])
        except Exception:  # noqa: BLE001 — 插话记录纯装饰，失败不影响入站管线
            _logger.debug("feishu-streaming: interjection note skipped", exc_info=True)

    async def _native_text_send(
        self, chat_id: str, text: str, *, reply_to: str | None = None, thread_id: str | None = None,
    ) -> Any:
        """v2.2.0 第 2 轮（审计 #1/#4）：composer 收口路径的原生文本投递（内置飞书 send）."""
        metadata = {"thread_id": thread_id} if thread_id else None
        return await super().send(chat_id, text, reply_to=reply_to, metadata=metadata)

    # ── v2.2.0 宿主回合钩子：一轮一卡的回合起点/终点 ─────────────────────
    async def on_processing_start(self, event: Any) -> None:
        """宿主回合起点：先保留基类语义（官方飞书处理中表情），再登记回合.

        composer.begin_turn：同会话旧卡未封口 → turn boundary seal；并启用本
        会话「段尾不封卡、回合终点封卡」语义。
        """
        base = getattr(super(), "on_processing_start", None)
        try:
            if base is not None:
                await base(event)
        finally:
            try:
                source = getattr(event, "source", None)
                chat_id = str(getattr(source, "chat_id", "") or "")
                if chat_id:
                    # v2.2.0 第 2 轮（审计 #2）：回合绑定宿主会话键 + 话题（会话分道）。
                    await self._composer.begin_turn(
                        chat_id, str(getattr(event, "message_id", "") or ""),
                        session_key=self._host_session_key(event),
                        thread_id=str(getattr(source, "thread_id", "") or "") or None)
            except Exception:  # noqa: BLE001 — 回合登记失败维持旧语义（finalize 即封卡）
                _logger.warning("feishu-streaming: begin_turn failed", exc_info=True)

    async def on_processing_complete(self, event: Any, outcome: Any) -> None:
        """宿主回合终点（终值投递后；成功/失败/取消三分支）：先基类，再封卡."""
        base = getattr(super(), "on_processing_complete", None)
        try:
            if base is not None:
                await base(event, outcome)  # super().on_processing_complete：保留宿主原语义
        finally:
            try:
                chat_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
                if chat_id:
                    await self._composer.end_turn(
                        chat_id, str(getattr(event, "message_id", "") or ""), outcome,
                        session_key=self._host_session_key(event))
            except Exception:  # noqa: BLE001 — 封卡失败由看门狗/GC 兜底收口
                _logger.warning("feishu-streaming: end_turn failed", exc_info=True)

    async def send_final_ledgered(self, event: Any, *args: Any, **kwargs: Any) -> Any:
        """v2.2.0 第 3 轮（审计 B）：终值投递携带宿主回合身份进投递层.

        宿主 base.py _send_final_text → send_final_ledgered(event, …) → send()；
        排队链的外层终值以链首 event 投递，但 run_turn.py:222 已把
        ``event.ledger_message_id`` 置为终端回合的入站消息 id。投递期间经
        contextvar 交给 composer（_late_final 只对同一回合已展示正文去重）。
        """
        from ..composer.engine import HOST_FINAL_TURN_ID

        ident = str(getattr(event, "ledger_message_id", None) or getattr(event, "message_id", None) or "").strip()
        token = HOST_FINAL_TURN_ID.set(ident or None)
        try:
            return await super().send_final_ledgered(event, *args, **kwargs)
        finally:
            HOST_FINAL_TURN_ID.reset(token)

    def _resolve_session_model(self, chat_id: str) -> str | None:
        """v2.0.31：页脚 model 字段取会话实际模型（/model override 优先）.

        会话级 /model 切换持久化在 session store（gateway/session.py:1166
        get_model_override），config.yaml 单一事实源看不到它。解析顺序：
        会话 override.model → None（engine 回退 _resolve_gateway_model）。
        """
        sk = getattr(self, "_session_keys", {}).get(chat_id)
        if not sk:
            return None
        try:
            runner = getattr(self, "gateway_runner", None)
            store = getattr(runner, "session_store", None) or getattr(self, "_session_store", None)
            override = store.get_model_override(sk) if store is not None else None
        except Exception:  # noqa: BLE001 — 页脚装饰字段，失败回退 config 值
            _logger.debug("feishu-streaming: session model override lookup failed", exc_info=True)
            return None
        if isinstance(override, dict):
            return str(override.get("model") or "").strip() or None
        return None

    async def send(
        self, chat_id: str, content: str, reply_to: str | None = None, metadata: dict[str, Any] | None = None,
    ) -> Any:
        return await self._send_impl(chat_id, content, reply_to, metadata)

    async def _send_impl(
        self, chat_id: str, content: str, reply_to: str | None = None, metadata: dict[str, Any] | None = None,
    ) -> Any:
        from ..composer.classify import CH_INTERIM, CH_PLAIN, classify_send

        try:
            cls = classify_send(content, metadata)
        except Exception:  # noqa: BLE001 — 分类失败按 plain 走原生，永不阻断
            cls = None
        if cls is not None and cls.channel == CH_INTERIM and cls.meta.get("conversational_commentary"):
            # early-create 只允许显式回合锚：入站锚回退不能证明这是当前 turn，
            # gateway/plugin_messages 的非回合通知不得因此创建孤儿流式卡。
            cls.meta["commentary_anchor_confirmed"] = bool(
                (reply_to or "").strip()
                or (isinstance(metadata, dict) and str(metadata.get("reply_to_message_id") or "").strip())
            )
        if cls is not None and cls.channel == CH_PLAIN:
            # v2.0.1 上下文升格：裸进度气泡吸收进状态面板
            #（详见 _upgrade_plain_to_progress；条件不满足维持原分类）。
            # v2.0.8：透传 metadata——非对话通知/notify 帧永不升格。
            upgraded = _upgrade_plain_to_progress(self._composer, chat_id, content, metadata)
            if upgraded is not None:
                cls = upgraded
                _logger.debug("feishu-streaming: plain send upgraded to progress (progress lane)")
        # commentary 由 classify_send 在精确排除 Hermes 后台模板后标记；
        # 当前网关可能不传 reply_to，不能再以形参作为对话语义判据。
        # 【锚点归一】Hermes 流式消费者把用户触发消息 ID 放在 metadata.reply_to_message_id
        # （见 stream_consumer.py:266，initial_reply_to_id 回路），不是 send() 的 reply_to 形参。
        # 回合建卡 _create_card 只认 reply_to 槽位 —— 从 metadata 回退出来，才能以引用发表卡片。
        if not (reply_to or "").strip() and isinstance(metadata, dict):
            reply_to = str(metadata.get("reply_to_message_id") or "").strip() or None
        # v2.2.0 第 2 轮（审计 #2）：显式锚才可作会话归属证据；下方「最近入站锚」
        # 回退只用于建卡引用，不参与同群多会话的槽位定位。
        anchor_explicit = bool((reply_to or "").strip())
        # 【入站锚回退】进度/流式通道实测无锚（anchor-trace 17:52:55 实锤）：
        # 仅当 send 无显式锚、且 metadata 为空（回合内帧，非 cron/notify 投递）
        # 时回退最近入站用户消息 ID——与内置飞书"回复触发消息"同语义。
        reply_to = self._resolve_outbound_anchor(chat_id, reply_to, metadata)
        # Hermes clarify context is internal prose before the first prompt; do not emit standalone text.
        if _is_unanchored_clarify_context(cls, metadata, self._composer, chat_id, reply_to):
            _logger.debug("feishu-streaming: suppressing pre-clarify context before card")
            return type("_ClarifyContextResult", (), {"success": True, "message_id": None})()

        # 回合外/用户会话定稿 → 一次性静态定稿卡（cron 投递族 /
        # 回合外 final / 主动 plain）。三规则见 _send_oneshot_card；
        # 返回 None（不适用/降级）时维持下方既有路由，消息永不丢。
        # 回合回复带 reply_to=om_ 用户消息锚点时同样走卡：锚点 om_ 在 _send_oneshot_card
        # 里用 reply_card 引用发表；短回复（emoji）无活跃卡时也兜底建卡，
        # 不再被“短文本保持原生”门槛吞掉。
        try:
            oneshot = await self._send_oneshot_card(chat_id, content, metadata, cls, reply_to=reply_to)
        except Exception:  # 降级红线：任何失败走原生路径
            _logger.warning(
                "feishu-streaming: oneshot card failed — native fallback", exc_info=True,
            )
            oneshot = None
        if oneshot is not None:
            return oneshot
        if cls is None or cls.channel == CH_PLAIN:
            return await super().send(
                chat_id, content, reply_to=reply_to, metadata=_strip_internal(metadata),
            )
        try:
            route_kw: dict[str, Any] = {}
            if not anchor_explicit and _kw_supported(self._composer.handle_send, "anchor_explicit"):
                route_kw["anchor_explicit"] = False
            result = await self._composer.handle_send(
                chat_id, content, reply_to, metadata, cls, **route_kw)
        except Exception:
            _logger.warning("feishu-streaming: composer send failed — native fallback", exc_info=True)
            result = None
        if result is None:
            return await super().send(chat_id, content, reply_to=reply_to, metadata=_strip_internal(metadata))
        return result

    async def _send_oneshot_card(
        self,
        chat_id: str,
        content: str,
        metadata: dict[str, Any] | None,
        cls: Any,
        reply_to: str | None = None,
    ) -> Any | None:
        """v2.0.14：回合外正式投递一次性静态定稿卡（无状态，永不参与回合）.

        根因背景（Task 20 取证，2026-10-13 job 967430ee4ab2 事故）：cron 投递
        走 live adapter lane（cron/scheduler_delivery.py:2107 _deliver_via_live_adapter
        → gateway/delivery.py:322 transport.send），metadata 携带官方标记
        ``{"job_id": ..., "notify": True}``（scheduler_delivery.py:1458）。
        classify → CH_FINAL → engine._on_final_send 无活跃卡返回 None →
        super().send() 原生 post 文本（im GET 实锤 om_x100b63e…f570a msg_type=post）。
        V1 曾以 monkey-patch _deliver_result 实现卡片化（patching/gateway.py:853），
        v2 移除补丁层后能力断档——本方法以适配器正式表面恢复，且信号比 V1
        更精确（V1 无条件拦截；V2 按 metadata job_id 精确识别）。

        三规则（按序短路，全部命中才走卡片）：
        R1 cron 投递族：metadata 带 ``job_id``（官方标记，成功/失败/队列
           排水三 lane 同源）→ 无条件卡片，标题取包装头任务名
           （parse_cron_delivery 解析 scheduler_delivery.py:2025 官方格式）。
        R2 回合外定稿：notify=True（CH_FINAL）且无活跃卡 → 卡片
           （有活跃卡 = 回合定稿语义，保持既有 finalize 路径不变）。
        # R3 主动投递：无任何标记（CH_PLAIN）且无活跃卡 → 卡片（send_message 工具族 / 普通回复，与内置飞书同款直发）
        #   内置飞书对消息本身没有字数限制；此前的 ≥200 门槛是插件自创“避免过度卡片化”的阈值，
        #   已按“与内置一致”要求收掉：短回复也卡片化。

        无状态红线：不注册 composer state、不取 per-chat 锁、永不升格、
        永不进面板——一次性卡与回合卡互不干扰（v2.0.11 多卡片根因不涉及）。
        降级红线：CardKit 凭证缺失 / 配置关闭 / thread_id 非法 → None
        （调用方回落原生路径）；发送异常向上抛（send() 捕获后回落），
        内容永不丢失。
        """
        if self._card_config is not None and not bool(
            getattr(self._card_config, "oneshot_cards", True)
        ):
            return None
        meta = metadata if isinstance(metadata, dict) else {}
        # 流式预览/进度帧（expect_edits / _interim_send）永不进一次性卡：
        # 这些是网关正在打字的 previews，要走 composer 状态机建卡/入面板，
        # 进 oneshot 会被静态卡先干一次、后面的 preview 编辑又干一次 → 双贴。
        # 宽门槛后才暴露的回归面（2026-11-07 用户观察）。
        if meta.get("expect_edits") or meta.get("_interim_send"):
            return None
        job_id = str(meta.get("job_id") or "").strip()
        channel = getattr(cls, "channel", "") if cls is not None else ""
        if channel in ("progress", "interim"):
            return None
        try:
            has_active = self._composer.active_state(chat_id) is not None
        except Exception:  # noqa: BLE001 — 状态查询失败按无活跃卡处理
            has_active = False
        if channel == "plain" and getattr(cls, "kind", "") == "background_result":
            gate = "background"  # 独立会话结果：即使有活跃 turn 卡也不得串卡
        elif job_id:
            gate = "cron"
        elif channel == "final" and not has_active:
            # 本地修复：区分「普通回合 final」与「命令/回合外 final」。
            # 普通文本/媒体回合 final（锚点来源为普通消息）不在此转 oneshot——
            # 交给 composer 建 turn 卡并走 _finalize，reasoning 才能折叠进面板。
            # 命令回复（锚点来源为 command）与无锚点回合外通知保持 oneshot。
            anchor = str(reply_to or "").strip()
            kind_entry = getattr(self, "_inbound_event_kind", {}).get(anchor)
            kind = kind_entry[0] if isinstance(kind_entry, tuple) else kind_entry
            if anchor.startswith("om_") and kind != "command":
                return None
            gate = "final"
        elif channel == "plain" and not has_active and (content or "").strip():
            gate = "longform"
        elif channel == "stream" and not has_active and (content or "").strip():
            gate = "final"
        else:
            return None
        client = self._get_card_client()
        if client is None:
            return None
        from ..cardkit import build_cron_card, build_gateway_card
        from ..cardkit.special import parse_cron_delivery

        if gate == "cron":
            title, wrapped_id, body = parse_cron_delivery(content)
            # 本地补丁（2026-12-02，用户需求）：标题/job_id 页脚跟随官方
            # wrap_response——仅当投递内容带官方包装头（title 非空）时显示；
            # wrap_response=off 的任务只出正文卡，不再强补 "Cronjob" 标题与页脚。
            if title:
                card = build_cron_card(body, title=title, job_id=job_id or wrapped_id)
            else:
                from ..cardkit.special import build_cron_pretty_card
                head, foot, failed = _cron_card_meta(job_id or wrapped_id, body)
                if head:
                    card = build_cron_pretty_card(body, title=head, footer=foot, is_error=failed)
                else:
                    card = build_cron_card(body)
        else:
            card = build_gateway_card(content)
        thread_id = str(meta.get("thread_id") or "").strip()
        reply_anchor = str(reply_to or "").strip()
        # UX-3a（审计，2026-11-09）：reply 失败（消息被删/非法锚点等异常）不再
        # 上抛弃卡。镜像 composer.engine._create_card 流式路径的生产实证模式
        # （engine.py _create_card：anchor om_ → reply_card_by_id 失败 → 记
        # warning → 直发群 send_card_by_id_to_chat，内容永不丢红线）——oneshot
        # 两个 reply_card 调用位（thread_id 话题锚 / reply_to 消息锚）同款：
        # 异常仅记日志、message_id 置空，统一落下方直发位。直发再失败才上抛
        # （send() 捕获回落原生路径，降级红线不变）。
        message_id: str | None = None
        # v2.0.36 话题模式群：锚所属话题（入站记录）优先，其次 metadata 的
        # omt_ thread_id；om_ 形 thread_id 走下方 root 消息续投分支（原语义），不视为话题。
        topic: str | None = None
        if not thread_id.startswith("om_"):
            topic = self._thread_for_anchor(reply_anchor)
            if not topic and thread_id.startswith("omt_"):
                topic = thread_id
        if thread_id.startswith("om_"):
            # 话题/线程续投：官方 thread_id 在飞书即 root 消息 id → 线程内回复卡
            try:
                message_id = await client.reply_card(thread_id, card)
            except Exception as exc:
                from ..composer.engine import SendResult
                from ..feishu.client import is_definitive_reply_anchor_error

                if not is_definitive_reply_anchor_error(exc):
                    return SendResult(
                        success=False,
                        error=f"oneshot thread reply outcome unknown: {exc}",
                        retryable=False,
                    )
                _logger.warning(
                    "feishu-streaming: oneshot reply card failed (thread anchor=%s) "
                    "— fallback to direct send",
                    thread_id[:20], exc_info=True,
                )
        elif reply_anchor.startswith("om_"):
            try:
                if topic:
                    message_id = await client.reply_card(reply_anchor, card, reply_in_thread=True)
                else:
                    message_id = await client.reply_card(reply_anchor, card)
            except Exception as exc:
                from ..composer.engine import SendResult
                from ..feishu.client import is_definitive_reply_anchor_error

                if not is_definitive_reply_anchor_error(exc):
                    return SendResult(
                        success=False,
                        error=f"oneshot reply outcome unknown: {exc}",
                        retryable=False,
                    )
                _logger.warning(
                    "feishu-streaming: oneshot reply card failed (anchor=%s) "
                    "— fallback to direct send",
                    reply_anchor[:20], exc_info=True,
                )
        if not message_id:
            try:
                if topic:
                    message_id = await client.send_card_to_chat(chat_id, card, thread_id=topic)
                else:
                    message_id = await client.send_card_to_chat(chat_id, card)
            except Exception as exc:
                from ..composer.engine import SendResult

                return SendResult(
                    success=False,
                    error=f"oneshot direct delivery outcome unknown: {exc}",
                    retryable=False,
                )
        _logger.info(
            "feishu-streaming: oneshot card delivered (%s) chat=%s job=%s msg=%s",
            gate, chat_id[:12], job_id[:12] or "-", str(message_id or "")[:16],
        )
        try:
            from gateway.platforms.base import SendResult

            return SendResult(success=True, message_id=str(message_id) if message_id else None)
        except Exception:  # noqa: BLE001 — 无 hermes 环境（测试/独立使用）最小回退
            class _SendResult:  # 结构镜像官方 SendResult
                def __init__(self, success: bool, message_id: str | None = None) -> None:
                    self.success = success
                    self.message_id = message_id
                    self.error: str | None = None

            return _SendResult(success=True, message_id=str(message_id) if message_id else None)

    def supports_native_streaming(
        self, chat_type: str | None = None, metadata: dict[str, Any] | None = None,
    ) -> bool:
        """官方 native 探测点（每回合 _start_transports 调用，v2.0.13）。

        回退原生流式后一律返回 False（与内置飞书 edit-based 流一致），
        网关走 edit/send 现有链路（transport:399-426 回落），
        最终拼好的全量 response（含推理预影）才能进卡片收口。
        永不抛异常。
        """
        return False

    async def send_stream_frame(
        self,
        text: str,
        *,
        finalize: bool = False,
        chat_id: str | None = None,
        reply_to: str | None = None,
        **kwargs: Any,
    ) -> bool:
        """hermes native streaming 帧（官方契约范例
        plugins/platforms/wecom/streaming.py:261）— v2.0.13.

        官方调用形态（stream_consumer_transport.py:50-52, 66-70）：
        - 种子帧：``send_stream_frame("", chat_id=..., reply_to=..., turn_id=...)``
        - 内容/终帧：``send_stream_frame(text, finalize=..., chat_id=..., ... )``

        帧语义全部由 FrameComposer.handle_stream_frame 承接（种子建卡 /
        快照更新 / 复合帧工具行拆分进面板 / finalize 幂等封卡）。返回 False
        （含任何异常）＝本帧未消费，官方 consumer 自动回落 edit/send 现有
        链路（帧永不丢）。永不抛异常（官方 _try_frame 虽吞异常，这里自吞
        保日志在插件命名空间内）。
        """
        chat = (chat_id or "").strip()
        if not chat:
            return False
        try:
            return await self._composer.handle_stream_frame(
                chat, text or "", finalize=finalize,
                turn_id=str(kwargs.get("turn_id") or "") or None,
                # v2.0.22：种子帧锚点（官方契约种子帧带 reply_to）→ 建卡引用
                # 触发消息（用户验收：卡片回复没引用是哪条消息）。
                reply_to=(reply_to or "").strip() or None,
            )
        except Exception:  # 降级红线：native 帧失败回落（BLE 未启用，noqa 触发 RUF100）
            _logger.warning(
                "feishu-streaming: send_stream_frame failed — native disabled, "
                "consumer falls back to edit/send",
                exc_info=True,
            )
            return False

    async def send_or_update_status(
        self, chat_id: str, status_key: str, content: str, metadata: dict[str, Any] | None = None,
    ) -> Any:
        """网关 status 通道（lifecycle/provider-error 状态通报）语义层（v2.0.10）.

        官方契约：适配器实现 ``send_or_update_status`` 时状态走此入口而非
        ``send()``，且 metadata 仅带 thread 信息、**无 notify/expect_edits/
        _interim_send 标记**。v2.0.10 之前无实现 → 兑底 plain send() →
        v2.0.1 升格启发式把「⏱️ The AI model service is rate-limiting…」
        终态错误通报当进度行 → 无活跃卡时建占位卡（spinner 永不定稿，
        2026-10-12 "卡住了"事故根因）。

        本平台语义：状态通报 = advisory——
        - 活跃卡片期：并入面板（composer._on_interim 同路径，emoji 通报行
          由渲染层挂官方图标）；
        - 无卡片：原生文本气泡（用户立即可见，绝不建卡）；
        - 永不建卡 / 永不升格。
        刻意偏离官方「按 status_key 原地编辑气泡」契约：面板本身就是本平台
        的原地状态面，再编辑一份气泡会双份呈现。
        """
        from ..composer.classify import CH_INTERIM, ClassifyResult

        try:
            cls = ClassifyResult(CH_INTERIM, kind="advisory", raw_content=content or "", meta={})
            result = await self._composer.handle_send(chat_id, content, None, metadata, cls)
        except Exception:  # 降级红线：任何失败走原生
            _logger.warning("feishu-streaming: status advisory failed — native fallback", exc_info=True)
            result = None
        if result is None:
            return await super().send(chat_id, content, metadata=_strip_internal(metadata))
        return result

    async def edit_message(
        self, chat_id: str, message_id: str, content: str, *, finalize: bool = False,
    ) -> Any:
        from ..composer.classify import classify_edit

        try:
            if self._composer.state_by_message(message_id) is not None:
                cls = classify_edit(content, finalize)
                result = await self._composer.handle_edit(chat_id, message_id, content, finalize, cls)
                if result is not None:
                    return result
        except Exception:
            _logger.warning("feishu-streaming: composer edit failed — native fallback", exc_info=True)
        return await super().edit_message(chat_id, message_id, content, finalize=finalize)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        try:
            # v2.0.33（审计 FIX-4b）：身份校验后才 forget——state_by_message 在
            # 状态对象复用（同 chat 连续 turn）+ 旧反查键滞留（FIX-4a 前的历
            # 史数据/任意路径漏驱逐）时可能把「被删的旧卡消息」解析到「当前
            # 活跃卡状态」；无脑 forget(chat_id) 会把进行中的回合状态连根拔掉
            # （正文断流 + 面板蒸发）。只有解析到的状态正是被删的那张卡
            # （card_message_id == message_id）才回收；其余情况一律不动
            # composer 注册表（远端删除本身照常执行）。
            st = self._composer.state_by_message(message_id)
            if st is not None and st.card_message_id == message_id:
                # v2.2.0 第 2 轮：按槽位回收（同群并发会话分道，st.chat_id 即槽位）。
                self._composer.forget(st.chat_id)
        except Exception:
            _logger.debug("feishu-streaming: delete state cleanup failed", exc_info=True)
        return await super().delete_message(chat_id, message_id)

    # ── 网关停机钩子（v2.0.33 FIX-1：在飞卡停机收口）────────────────────
    async def disconnect(self) -> None:
        """基类断连后对本端未落定活跃卡 best-effort 收口（跑马灯永挂根治）.

        取证（agent.log/gateway.log 2026-11-07 13:50:38-39）：gateway.run 停机
        序列「Sent shutdown notification」与 composer 建卡同秒（停机通知本身
        建了新卡），随后 adapter 断连、进程退出、零 finalize → 远端卡
        streaming_mode 永挂（用户需手动删卡）。内置基类的 disconnect
        （'[Feishu] Disconnected' 日志，gateway 停机序列逐 adapter await——
        「✓ feishu-streaming disconnected」）只停自家 WS 长连接，感知不到本
        插件的 composer 状态表；历史上全链路无任何 teardown（rg
        'shutdown|disconnect|unregister' 零命中）。

        顺序：先 super().disconnect()——对齐基类停机语义（先停 WS 入站，
        收口期间不再有新帧进来改变状态表），后收口。卡片 API 走插件自有
        FeishuClient（HTTP 独立通道），不依赖基类 WS 连接，断连后仍可落盘
        定稿。兼容防御：基类 disconnect 跨版本可能为 sync/async（awaitable
        才 await，与 clarify.py 同款防御）；表面缺失时告警一次、收口照常
        （收口是本插件自有职责，不因基类漂移放弃）。
        """
        base_disconnect = getattr(super(), "disconnect", None)
        if base_disconnect is None:
            _logger.warning(
                "feishu-streaming: built-in FeishuAdapter has no disconnect() — "
                "shutdown seal proceeds without base teardown"
            )
        else:
            result = base_disconnect()
            if inspect.isawaitable(result):
                await result
        try:
            await self._composer.seal_all_on_shutdown()
        except Exception:
            _logger.warning("feishu-streaming: shutdown seal failed", exc_info=True)

    # ── 澄清卡片：逻辑归位内置（发卡/状态/回调/retire 全继承）─────────
    # 本插件只做流式卡挂起——composer 是插件自己的状态，内置不知道；
    # 其余一律 super()：与内置 feishu 平台共用同一 clarify 协议
    # （状态存 _clarify_state、token=数字下标/other、同步路由
    # _CARD_ACTION_ROUTES → _handle_clarify_card_action、retire 收尾）。
    # 曾自建的 clarify.py 平行协议（自有状态字典 + select/input_submit
    # token + _handle_card_action_event 旁路入口）与内置同步路由撞键：
    # 点击先被内置 handler 按空状态静默丢弃，插件入口成死代码（2026-11-06 实测）。
    def _clarify_topic_metadata(
        self, chat_id: str, metadata: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        """v2.0.36：clarify 选项卡话题元数据补齐（话题模式群卡片留在原话题）.

        选项卡由内置 _send_interactive_card → _send_raw_message 发出，后者仅凭
        metadata.thread_id 决定 reply_in_thread / 话题直发；hermes 本体不给
        feishu-streaming 补 thread 元数据 → 插件按锚（metadata 锚优先，否则
        最近入站锚，同 _resolve_outbound_anchor）查入站记录的话题补上。
        话题未知 → 原样返回（普通群/私聊零变化）。
        已有 thread_id 时：om_ 形（cron root 消息语义）原样不动；其余仅按显式锚
        （metadata.reply_to_message_id）解析，锚话题已知则以锚为准覆盖冲突值
        （同群双话题不串），未知则保留原值（不回退最近入站锚，防串到别的话题）。
        开放式 clarify（无 choices）走本插件 send()，由 oneshot/composer 按锚解析，
        不在此注入（避免 metadata 非空改变 plain 升格判定）。
        """
        try:
            meta = metadata if isinstance(metadata, dict) else {}
            existing = str(meta.get("thread_id") or "").strip()
            if existing.startswith("om_"):
                return metadata
            anchor = str(meta.get("reply_to_message_id") or "").strip()
            if not anchor and not existing:
                anchor = str(self._resolve_outbound_anchor(chat_id, None, None) or "")
            topic = self._thread_for_anchor(anchor)
            if not topic or topic == existing:
                return metadata
            enriched = dict(meta)
            enriched["thread_id"] = topic
            enriched["reply_to_message_id"] = anchor
            return enriched
        except Exception:  # noqa: BLE001 — 话题补齐尽力而为，失败维持原 metadata
            _logger.debug("feishu-streaming: clarify topic metadata skipped", exc_info=True)
            return metadata

    async def send_clarify(
        self, chat_id: str, question: str, choices: list | None, clarify_id: str,
        session_key: str | None = None, metadata: dict[str, Any] | None = None, **kwargs: Any,
    ) -> Any:
        # v2.0.26（clarify 暂停，用户验收：clarify 期间流式卡应等待回调、
        # 回答后同一张卡续流，而非「先完成 → 回调后开新卡」）：clarify 卡
        # 发出前把活跃流式卡置为等待态——finalize 暂停窗口内到达时确认
        # 边界 finalize（取消落定定时器），面板追加暂停行。失败/无活跃卡
        # （返回 False）不阻断 clarify 卡：回调后建新卡的 v2.0.25 行为
        # 自然承接（内容永不丢）。
        try:
            composer = getattr(self, "_composer", None)
            if composer is not None:
                if _kw_supported(composer.suspend_for_clarify, "session_key"):
                    await composer.suspend_for_clarify(
                        chat_id, question, session_key=session_key, metadata=metadata)
                else:
                    await composer.suspend_for_clarify(chat_id, question)
        except Exception:
            _logger.debug(
                "feishu-streaming: clarify suspend skipped chat=%s", chat_id, exc_info=True)
        # Built-in Feishu renders one button per option and sends open-ended
        # prompts as plain text. Use CardKit 2.0 form components for the two
        # cases the built-in path cannot express: multi-select and free text.
        entry = None
        try:
            # v2.1.0：1.0.0 迁到 approval.clarify_gateway（tools.clarify_gateway 为转发 shim），
            # 兼容层优先新路径、回退旧路径。
            from ..compat import clarify_gateway_module

            entry = clarify_gateway_module().get_pending(clarify_id)
        except Exception:
            _logger.debug("feishu-streaming: clarify entry lookup skipped", exc_info=True)
        if entry is not None and ((entry.multi_select and choices) or not choices):
            # 合并整合（本地话题补丁）：表单卡同经内置 _send_interactive_card 发出，
            # 与选项卡同款补齐话题元数据（话题模式群表单卡留在原话题）。
            return await self._send_clarify_form_card(
                chat_id, question, choices, clarify_id,
                session_key or (entry.session_key if entry else ""),
                self._clarify_topic_metadata(chat_id, metadata),
                multi_select=bool(entry.multi_select and choices),
            )
        if choices:
            metadata = self._clarify_topic_metadata(chat_id, metadata)
        return await super().send_clarify(
            chat_id, question, choices, clarify_id, session_key=session_key,
            metadata=metadata, **kwargs,
        )

    async def _send_clarify_form_card(
        self, chat_id: str, question: str, choices: list | None, clarify_id: str,
        session_key: str | None, metadata: dict[str, Any] | None, *, multi_select: bool,
    ) -> Any:
        from ..plugin.clarify_form import build_clarify_form_card

        card = build_clarify_form_card(
            question, list(choices) if choices else None, clarify_id, multi_select=multi_select,
        )
        return await self._send_interactive_card(
            chat_id, card, metadata, "send_clarify form card failed",
            state_map=self._clarify_state, state_id=clarify_id,
            session_key=session_key or "",
            extra_state={"question": str(question), "form_kind": "multi" if multi_select else "text"},
        )

    def _handle_clarify_card_action(self, *, event: Any, action_value: dict[str, Any], loop: Any) -> Any:
        """Handle form submissions; all button-based prompts keep the built-in path."""
        if str(action_value.get("hermes_clarify_action") or "") != "form_submit":
            return super()._handle_clarify_card_action(
                event=event, action_value=action_value, loop=loop,
            )
        clarify_id = str(action_value.get("clarify_id") or "")
        state = self._clarify_state.get(clarify_id)
        if not state:
            return self._card_response()
        # v2.1.0：0.23.5 / 1.0.0 官方插件均已无实例方法 ``_validate_card_action``——校验
        # 搬到模块函数 ``cards.validate_card_action(adapter, *, event, state, label, ident)``
        # （hermes-official-plugins feishu/cards/authz.py:62，adapter.py:95 再导出到门面模块）。
        # 有旧方法（≤0.23.2）就用方法，否则走门面模块的同名函数，返回值同为 5 元组/None。
        validate = getattr(self, "_validate_card_action", None)
        if callable(validate):
            checked = validate(event=event, state=state, label="clarify", ident=clarify_id)
        else:
            checked = _facade_attr(self, "validate_card_action")(
                self, event=event, state=state, label="clarify", ident=clarify_id,
            )
        if checked is None:
            return self._card_response()
        open_id, _chat_id, user_name, user_id, _union_id = checked
        from gateway.approval_actor import clarify_refusal, refusal_text

        if requester := clarify_refusal(clarify_id, user_id or open_id, extra=self.config.extra):
            return self._card_toast(refusal_text(requester))
        from ..compat import clarify_gateway_module
        from ..plugin.clarify_form import (
            build_settled_form_card,
            extract_form_answer,
            extract_form_value,
        )

        clarify_gateway = clarify_gateway_module()
        entry = clarify_gateway.get_pending(clarify_id)
        if entry is None or entry.session_key != state.get("session_key"):
            self._clarify_state.pop(clarify_id, None)
            return self._card_response(build_settled_form_card(
                str(state.get("question") or ""), "已过期，请重新发起提问。", "grey",
            ))
        form_kind = str(state.get("form_kind") or action_value.get("form_kind") or "text")
        answer = extract_form_answer(form_kind, extract_form_value(event), list(entry.choices or []))
        if answer is None:
            return self._card_toast("请完成必填项后再提交")
        if self._clarify_state.pop(clarify_id, None) is None:
            return self._card_response()
        if not clarify_gateway.resolve_gateway_clarify(clarify_id, answer):
            return self._card_response(build_settled_form_card(
                str(state.get("question") or ""), "已过期，请重新发起提问。", "grey",
            ))
        shown = answer
        if form_kind == "multi":
            try:
                shown = "、".join(json.loads(answer))
            except Exception:
                pass
        _logger.info("Feishu clarify form resolved (id=%s, kind=%s, user=%s)", clarify_id, form_kind, user_id or open_id)
        return self._card_response(build_settled_form_card(
            str(state.get("question") or ""), f"**{user_name}:** {shown}", "green",
        ))

    async def retire_clarify_card(self, clarify_id: str, notice: str) -> None:
        """Retire form cards with a 2.0 settled card (200830: 2.0 cannot become 1.0).

        v2.1.0 修复：先只读判断 ``form_kind``——单选按钮卡（非 multi/text）原样交给
        ``super().retire_clarify_card``，状态保持完整（基类自己 pop 后才能 patch 成结算卡；
        旧实现先 pop 再委托，基类拿到空状态直接 return，单选卡超时永不收口）。只有表单卡
        才由本插件 pop 并 patch（pop 与判断之间无 await，与基类“首个 await 前 pop”同语义）。
        """
        peek = self._clarify_state.get(clarify_id)
        if not peek or peek.get("form_kind") not in {"multi", "text"}:
            return await super().retire_clarify_card(clarify_id, notice)
        state = self._clarify_state.pop(clarify_id, None)
        if not state or not state.get("message_id") or not getattr(self, "_client", None):
            return
        # v2.1.0：门面模块复用基类解析（官方插件 hermes_plugins.feishu[__home_*].adapter
        # 优先、旧内置 plugins.platforms.feishu.adapter 兜底）；官方插件自身同款用法见
        # hermes-official-plugins feishu/adapter_choice_cards.py:146-150。
        # 多 profile：按实例所属类的绑定取本 profile 的门面模块（单 profile 即 _get_builtin()）。
        facade = _bound_module_for(type(self)) or _get_builtin()
        from ..plugin.clarify_form import build_settled_form_card

        card = build_settled_form_card(str(state.get("question") or ""), notice, "grey")
        body = facade._sdk_build(
            facade.PatchMessageRequestBody, content=json.dumps(card, ensure_ascii=False),
        )
        request = facade._sdk_build(
            facade.PatchMessageRequest, message_id=state["message_id"], request_body=body,
        )
        response = await self._run_blocking(self._client.im.v1.message.patch, request)
        if not self._response_succeeded(response):
            _logger.debug(
                "feishu-streaming: retiring form clarify card %s rejected: code=%s",
                clarify_id, getattr(response, "code", None),
            )

    async def _handle_card_action_event(self, data: Any) -> None:
        """卡片动作回调（仅兜底未命中路由的动作）.

        clarify/审批/更新提示/选择器四类动作由内置
        ``_on_card_action_trigger`` 按 ``_CARD_ACTION_ROUTES`` 同步路由
        先行消费，不会到达这里；本方法只负责抑制其余动作的
        ``/card`` 合成命令（网关必然拒绝，留痕即可）。
        """
        event = getattr(data, "event", None)
        # 非路由卡片动作：hermes 会合成 "/card <tag> <value>" 命令，
        # 网关必然拒绝（Unknown command）——抑制并留痕。
        action_tag = str(getattr(getattr(event, "action", None), "tag", "") or "button")
        _logger.debug(
            "feishu-streaming: card action %r suppressed (no /card synthesis)", action_tag,
        )
        return


# 本地补丁（2026-12-02，用户需求）：wrap_response=off 的 cron 卡头尾元数据。
# 尽力而为、永不抛异常：拿不到任务名时返回 ("", "", False)，调用方回落纯正文卡。
def _cron_card_meta(job_id: str, body: str) -> tuple[str, str, bool]:
    try:
        job_id = (job_id or "").strip()
        if not job_id:
            return "", "", False
        job: dict[str, Any] = {}
        try:
            from cron.jobs import get_job  # type: ignore[import-not-found]

            job = get_job(job_id) or {}
        except Exception:  # noqa: BLE001
            job = {}
        name = str(job.get("name") or "").strip()
        if not name:
            return "", "", False
        parts: list[str] = []
        now = time.time()
        parts.append("完成于 " + time.strftime("%m-%d %H:%M", time.localtime(now)))
        try:
            from cron import scheduler as _sch  # type: ignore[import-not-found]

            started = None
            for key, ts in list(getattr(_sch, "_running_since", {}).items()):
                if isinstance(key, tuple) and key and key[-1] == job_id:
                    started = ts
                    break
            if started:
                secs = max(0, int(now - started))
                parts.append(f"耗时 {secs // 60}分{secs % 60:02d}秒" if secs >= 60 else f"耗时 {secs}秒")
        except Exception:  # noqa: BLE001
            pass
        if job.get("no_agent"):
            parts.append("脚本任务")
        else:
            model = str(job.get("model") or "").strip()
            if not model:
                try:
                    from gateway.run import _resolve_gateway_model  # type: ignore[import-not-found]

                    model = str(_resolve_gateway_model() or "").strip()
                except Exception:  # noqa: BLE001
                    model = ""
            if model:
                parts.append(model.split("/")[-1])
        failed = (body or "").lstrip().startswith(("⚠️ Cron ", "❌"))
        return name, " · ".join(parts), failed
    except Exception:  # noqa: BLE001 — 卡片装饰失败绝不影响投递
        return "", "", False


def _strip_internal(metadata: dict[str, Any] | None) -> dict[str, Any] | None:
    """Gateway 内部标记不上线（官方约定：adapters strip it before the wire）."""
    if not metadata:
        return metadata
    clean = {k: v for k, v in metadata.items() if k != "_interim_send"}
    return clean or None


def _is_unanchored_clarify_context(
    cls: Any, metadata: dict[str, Any] | None, composer: Any, chat_id: str,
    reply_to: str | None = None,
) -> bool:
    """Identify Hermes' pre-clarify prose before a turn card exists."""
    if cls is None or getattr(cls, "channel", "") != "interim":
        return False
    if not getattr(cls, "meta", {}).get("conversational_commentary"):
        return False
    if not isinstance(metadata, dict) or not metadata.get("_interim_send"):
        return False
    if (reply_to or "").strip():
        return False
    try:
        return composer.active_state(chat_id) is None
    except Exception:
        return False


def _upgrade_plain_to_progress(
    composer: Any, chat_id: str, content: str, metadata: dict[str, Any] | None = None,
) -> Any | None:
    """v2.0.1 上下文升格：裸 send → CH_PROGRESS（v2.0.4 起不再要求活跃卡片）.

    edit-transport 平台（feishu）的工具进度气泡首条是裸 send —— hermes 只给
    native-stream / 预览路径打 ``expect_edits``，工具进度气泡
    （``run_turn_runner._send_progress_text``）首发不带任何标记。若无此规则，
    气泡会落 CH_PLAIN 成独立纯文本消息，卡片状态面板永远为空。

    升格条件：
      文本命中进度启发式（💬 前缀或 emoji 开头的短行）。

    v2.0.4（s70 回流）：去掉"本 chat 存在活跃流式卡片"前置——工具帧常早于
    答案首帧（卡片尚未建立），必须先升格才能被 engine 暂存并立即建卡；
    无卡片时升格结果只是进入 pending 暂存（TTL 兜底），无副作用。非 turn
    场景（cron / 后台 / 独立投递）带 notify=True → CH_FINAL，不受影响。

    误吸收代价评估：短 emoji 文本只有进度气泡一种生产形态（cron 定时投递
    不落此路径），可接受。

    返回升格后的 ``ClassifyResult``；不满足条件返回 ``None``（维持原分类）。
    永不抛异常（内部全吞，失败维持原分类）。
    """
    try:
        from ..composer.classify import (
            CH_PROGRESS,
            ClassifyResult,
            _EMOJI_RE,
            _is_notice_text,
            is_progress_text,
            parse_progress_line,
        )

        meta = metadata or {}
        # v2.0.8：notify/非对话通知（💾 Self-improvement review 等）永不升格 ——
        # 这类帧在建卡条件不成立时会新建跑马灯卡（用户验收问题4 根因家族）。
        if meta.get("notify") or meta.get("non_conversational"):
            return None
        if not content or _is_notice_text(content):
            return None
        # v2.0.31 回合内宽吸收（双贴修复）：活跃卡片期（回合进行中）的无标记
        # plain 帧一律视为工具进度——启发式（emoji/300字）覆盖不了真实形态
        #（`🔧 Editing C:/...` 带全路径超 300、`💻 terminal\n```长命令``` 超
        # 600，2026-11-07 route-trace 实锤），漏网即落原生文本 → 面板+散文本
        # 双贴。回合内判定 = 无任何 metadata 标记（cron/notify 帧不进来，
        # 上面已拦）+ composer 有活跃卡或暂存。长度 4000 兜底防整页答案误吸收。
        if not is_progress_text(content):
            if meta or len(content) > 4000:
                return None
            # 宽吸收只覆盖已知工具结构（emoji 工具头或 terminal 围栏），
            # 普通独立正文即使很短也不得并入状态面板。
            if not _EMOJI_RE.match(content) and not content.lstrip().startswith("```"):
                return None
            try:
                if composer.active_state(chat_id) is None:
                    return None
            except Exception:  # noqa: BLE001 — 状态查询失败维持原分类
                return None
        # v2.0.4（s70 回流）：不再要求"必须有活跃卡片"——工具帧常早于答案首帧
        #（卡片尚未建立），升格后由 engine._on_progress 暂存并立即建卡。非 turn
        # 场景（cron/standalone/notify 投递）带 notify=True → CH_FINAL，不受影响。
        kind, tool, clean = parse_progress_line(content)
        return ClassifyResult(
            channel=CH_PROGRESS,
            kind=kind,
            tool_name=tool,
            thinking_text=clean if kind == "thinking" else "",
            raw_content=content,
        )
    except Exception:  # noqa: BLE001 — 升格失败维持原分类，永不阻断
        return None


# ── 注册入口 ────────────────────────────────────────────────────────────────
# v2.1.0 多 profile 修正：同一进程内各 profile 的官方插件包互相独立
# （``hermes_plugins.feishu`` / ``hermes_plugins.feishu__home_<digest>``），各有自己的
# ``FeishuAdapter`` 类与模块级状态。register(ctx) 按当前 profile 重新解析基类，
# 每个基类各得一个子类（缓存复用、互不覆盖）。单 profile 时解析结果即导入期绑定，
# 全程 no-op。
_IMPORT_TIME_CLASS: Any = FeishuStreamingAdapter  # 导入期定义的类：所有重建的方法来源
_CLASS_BY_BASE: dict[Any, Any] = {}  # 官方/内置 FeishuAdapter → 本插件子类
_MODULE_BY_CLASS: dict[Any, Any] = {}  # 非默认绑定的子类 → 其基类所在门面模块


def _bound_module_for(cls: Any) -> Any:
    """``cls``（或其 MRO 上的类）登记过的门面模块；未登记（默认绑定）返回 None."""
    for klass in getattr(cls, "__mro__", ()):
        module = _MODULE_BY_CLASS.get(klass)
        if module is not None:
            return module
    return None


def _facade_attr(adapter: Any, name: str) -> Any:
    """实例所属 profile 的门面模块属性；默认绑定走 ``_builtin_attr``（行为不变）."""
    module = _bound_module_for(type(adapter))
    return getattr(module, name) if module is not None else _builtin_attr(name)


def _own_root_package() -> str:
    """本插件根包名（加载器给的 ``hermes_plugins.<slug>[__home_<digest>]``）."""
    suffix = ".plugin.adapter"
    return __name__[: -len(suffix)] if __name__.endswith(suffix) else __name__


def _profile_official_package(ctx: Any) -> str | None:
    """当前 register 所属 profile 的官方 feishu 包名；无法判定返回 None（沿用默认解析）.

    a) ctx：1.0.0 ``PluginContext._manager.scope_key``（hermes_cli/plugins_context.py
       ``_register_scoped_provider`` 同款取法）+ 加载器 ``_BARE_MODULE_SCOPE``，与
       ``_directory_module_name`` 同判定：裸名归属本 scope → 裸名，否则
       ``__home_<sha256(scope_key)[:12]>``。只读 ``sys.modules`` 中已加载的加载器，不 import。
    b) 本插件模块名后缀：同一 profile 下本插件与官方插件后缀相同。
    """
    import hashlib

    scope_key = getattr(getattr(ctx, "_manager", None), "scope_key", None)
    if isinstance(scope_key, str) and scope_key:
        digest = hashlib.sha256(scope_key.encode("utf-8")).hexdigest()[:12]
        suffixed = f"{_OFFICIAL_PKG_BARE}__home_{digest}"
        loader = sys.modules.get("hermes_cli.plugins_loader")
        owners = getattr(loader, "_BARE_MODULE_SCOPE", None)
        if isinstance(owners, dict):
            owner = owners.get(_OFFICIAL_PKG_BARE)
            if owner == scope_key:
                return _OFFICIAL_PKG_BARE
            if owner is not None:
                return suffixed
        if sys.modules.get(suffixed) is not None:
            return suffixed
    root = _own_root_package()
    if not root.startswith("hermes_plugins."):
        return None
    head, sep, tail = root.rpartition("__home_")
    if sep and head and re.fullmatch(r"[0-9a-f]+", tail):
        return f"{_OFFICIAL_PKG_BARE}__home_{tail}"
    return _OFFICIAL_PKG_BARE


def _profile_builtin(ctx: Any) -> Any:
    """当前 profile 的官方门面模块——仅当它**不同于**默认绑定（``_get_builtin()``）时返回.

    同默认 / 无法判定 / 该包未加载 → None（register 走原单 profile 路径，零变化）。
    只复用 ``sys.modules`` 中已加载的官方包，绝不二次加载。
    """
    import importlib

    pkg = _profile_official_package(ctx)
    if pkg is None or sys.modules.get(pkg) is None:
        return None
    try:
        module = importlib.import_module(pkg + ".adapter")
        if getattr(module, "FeishuAdapter", None) is None:
            return None
    except Exception:  # noqa: BLE001 — 本 profile 包异常：沿用默认解析
        _logger.debug("feishu-streaming: profile package %s.adapter unusable", pkg, exc_info=True)
        return None
    try:
        default = _get_builtin()
    except ImportError:
        default = None
    return None if module is default else module


def _export_class(cls: Any) -> None:
    """同步本模块与根包 ``__init__`` 对外导出的 ``FeishuStreamingAdapter``."""
    globals()["FeishuStreamingAdapter"] = cls
    pkg = sys.modules.get(_own_root_package())
    if pkg is not None and getattr(pkg, "FeishuStreamingAdapter", cls) is not cls:
        pkg.FeishuStreamingAdapter = cls


def _rebuild_class_with_real_base(module: Any = None) -> Any:
    """返回绑定在 ``module``（默认 ``_get_builtin()``）的 ``FeishuAdapter`` 上的子类.

    正常生产路径（单 profile）**不重建**：模块导入期的 try 绑定（见模块头注释）在
    hermes 进程内直接把 ``_FeishuAdapter`` 绑到真实基类，本函数检测到当前类的
    ``__bases__[0]`` 就是目标基类时直接原样返回（no-op，身份零变化）。

    重建覆盖两类场景，用 ``type()`` 以导入期类为模板生成：
    ① "导入时基类不可用、register() 时可用"（Hermes 1.0.0 下即“本模块导入时官方
       feishu 插件尚未加载”，类仍挂占位基类）；
    ② 多 profile：register(ctx) 解析到的本 profile 基类与当前绑定不同。每个基类的
       子类缓存于 ``_CLASS_BY_BASE``，各 profile 互不覆盖；模块全局与根包导出指向
       最近一次 register 的类。
    v2.1.0：重建不再借用旧类的方法函数对象——凡闭包含 ``__class__`` cell 的方法
    都克隆一份，cell 换成指向新类的新 cell（staticmethod/classmethod/property
    同样处理），零参 super() 在新类上身份正确；旧类对象保持原样不被改写。
    """
    import types

    explicit = module is not None
    if module is None:
        module = _get_builtin()
    base = module.FeishuAdapter
    cls = FeishuStreamingAdapter
    if cls.__bases__ and cls.__bases__[0] is base:
        _CLASS_BY_BASE.setdefault(base, cls)
        if explicit:
            _MODULE_BY_CLASS.setdefault(cls, module)
        return cls
    cached = _CLASS_BY_BASE.get(base)
    if cached is None:
        old = _IMPORT_TIME_CLASS
        if old.__bases__ and old.__bases__[0] is base:
            cached = old
        else:
            new_cell = types.CellType()
            ns = {
                k: _retarget_class_cell(v, old, new_cell) for k, v in vars(old).items()
                if k not in ("__dict__", "__weakref__", "__module__", "__qualname__", "__doc__")
            }
            cached = type(
                "FeishuStreamingAdapter", (base,),
                {"__module__": __name__, "__qualname__": "FeishuStreamingAdapter",
                 "__doc__": old.__doc__, **ns},
            )
            new_cell.cell_contents = cached
            _logger.info(
                "feishu-streaming: adapter class rebuilt on real base %s.%s at register()",
                getattr(base, "__module__", "?"), getattr(base, "__qualname__", "?"),
            )
        _CLASS_BY_BASE[base] = cached
    if explicit:
        _MODULE_BY_CLASS.setdefault(cached, module)
    _export_class(cached)
    return cached


def _retarget_class_cell(value: Any, old: type, new_cell: Any) -> Any:
    """返回 ``value`` 的副本，其 ``__class__`` 自由变量改指 ``new_cell``；无需改动原样返回."""
    import types

    if isinstance(value, staticmethod):
        return staticmethod(_retarget_class_cell(value.__func__, old, new_cell))
    if isinstance(value, classmethod):
        return classmethod(_retarget_class_cell(value.__func__, old, new_cell))
    if isinstance(value, property):
        return property(
            *(_retarget_class_cell(f, old, new_cell) if f is not None else None
              for f in (value.fget, value.fset, value.fdel)),
            value.__doc__,
        )
    if not isinstance(value, types.FunctionType):
        return value
    code = value.__code__
    if "__class__" not in code.co_freevars or not value.__closure__:
        return value

    def _is_old(cell: Any) -> bool:
        try:
            return cell.cell_contents is old
        except ValueError:  # 空 cell
            return False

    closure = tuple(
        new_cell if name == "__class__" and _is_old(cell) else cell
        for name, cell in zip(code.co_freevars, value.__closure__)
    )
    clone = types.FunctionType(code, value.__globals__, value.__name__, value.__defaults__, closure)
    clone.__kwdefaults__ = value.__kwdefaults__
    clone.__qualname__ = value.__qualname__
    clone.__doc__ = value.__doc__
    clone.__module__ = value.__module__
    clone.__dict__.update(value.__dict__)
    try:
        clone.__annotations__ = dict(value.__annotations__)
    except Exception:  # noqa: BLE001 — 注解仅元数据，复制失败不影响调用
        pass
    return clone


def _env_registration() -> tuple[tuple[Any, ...], tuple[str, str]]:
    """与内置飞书同语的 profile-scoped env → platform 配置桥接。"""
    credentials = ("FEISHU_APP_ID", "FEISHU_APP_SECRET")

    def apply_env(config: Any) -> None:
        # 动态 Platform 只有在 register() 后才存在；Hermes 应用 overrides 时再创建。
        from gateway.config import Platform
        from ..compat import env_cred_class

        EnvCred = env_cred_class()
        EnvCred(
            Platform(PLATFORM_NAME), credentials,
            fixed=(
                ("app_id", "FEISHU_APP_ID"),
                ("app_secret", "FEISHU_APP_SECRET"),
                ("domain", "FEISHU_DOMAIN", "feishu"),
                ("connection_mode", "FEISHU_CONNECTION_MODE", "websocket"),
            ),
            optional=(
                ("encrypt_key", "FEISHU_ENCRYPT_KEY"),
                ("verification_token", "FEISHU_VERIFICATION_TOKEN"),
            ),
            home="FEISHU_HOME_CHANNEL",
        )(config)

    return (apply_env,), credentials


def _default_adapter_class() -> Any:
    """默认绑定（``_get_builtin()``）的子类.

    单 profile：即模块全局 ``FeishuStreamingAdapter``。多 profile 下模块全局可能已
    指向其他 profile 的子类（最近一次 register），此时按默认基类取回缓存子类。
    """
    cls = FeishuStreamingAdapter
    base = getattr(_builtin, "FeishuAdapter", None)
    if base is not None and isinstance(cls, type) and base not in cls.__mro__:
        return _CLASS_BY_BASE.get(base, cls)
    return cls


def _standalone_sender_for(module: Any, adapter_cls: Any) -> Any:
    """非默认 profile 的独立发送器：签名同 ``_standalone_send``，绑定本 profile 门面与子类."""

    async def _profile_standalone_send(
        pconfig: Any,
        chat_id: str,
        message: str,
        *,
        thread_id: str | None = None,
        media_files: list[tuple[str, bool]] | None = None,
        force_document: bool = False,
    ) -> Any:
        return await _standalone_send(
            pconfig, chat_id, message, thread_id=thread_id, media_files=media_files,
            force_document=force_document, _binding=(module, adapter_cls),
        )

    return _profile_standalone_send


async def _standalone_send(
    pconfig: Any,
    chat_id: str,
    message: str,
    *,
    thread_id: str | None = None,
    media_files: list[tuple[str, bool]] | None = None,
    force_document: bool = False,
    _binding: tuple[Any, Any] | None = None,
) -> Any:
    """无常驻网关时仍经本插件卡片层投递，而非绕回内置纯文本适配器。

    ``_binding``（内部用，Hermes 不传）：多 profile 时 ``(门面模块, 子类)``，由
    ``_standalone_sender_for`` 绑定；缺省走默认绑定（单 profile 行为不变）。
    """
    if _binding is not None:
        facade_module, adapter_cls = _binding

        def attr(name: str) -> Any:
            return getattr(facade_module, name)
    else:
        adapter_cls, attr = _default_adapter_class(), _builtin_attr
    if not await asyncio.to_thread(attr("_load_lark_oapi")):
        return attr("send_error")(
            "Feishu dependencies not installed. Run `hermes setup` to install Feishu support."
        )
    try:
        adapter = adapter_cls(pconfig)
        adapter._client = adapter._build_lark_client(
            attr("_sdk_domain")(getattr(adapter, "_domain_name", "feishu"))
        )
        metadata = {
            "thread_id": thread_id,
            "non_conversational": True,
        } if thread_id else {"non_conversational": True}
        last_result = None
        if message.strip():
            last_result = await adapter.send(chat_id, message, metadata=metadata)
            if not last_result.success:
                return attr("send_error")(
                    f"Feishu streaming send failed: {last_result.error}"
                )
        for media_path, is_voice in media_files or []:
            if not os.path.exists(media_path):
                return attr("send_error")(f"Media file not found: {media_path}")
            ext = os.path.splitext(media_path)[1].lower()
            if ext in attr("_MIGRATION_IMAGE_EXTS"):
                sender = adapter.send_image_file
            elif ext in attr("_MIGRATION_VIDEO_EXTS"):
                sender = adapter.send_video
            elif ext in attr("_MIGRATION_AUDIO_EXTS"):
                sender = adapter.send_voice
            else:
                sender = adapter.send_document
            last_result = await sender(chat_id, media_path, metadata=metadata)
            if not last_result.success:
                return attr("send_error")(
                    f"Feishu streaming media send failed: {last_result.error}"
                )
        if last_result is None:
            return attr("send_error")(
                "No deliverable text or media remained after processing MEDIA tags"
            )
        return {
            "success": True,
            "platform": PLATFORM_NAME,
            "chat_id": chat_id,
            "message_id": last_result.message_id,
        }
    except Exception as exc:
        redactor = attr("describe_proxy_error")
        proxy_args = attr("env_proxy_for_redaction")(
            *attr("_ONBOARD_OPEN_URLS").values()
        )
        return attr("send_error")(
            f"Feishu streaming send failed: {redactor(exc, proxy_args) or exc}"
        )


def register(ctx: Any) -> None:
    """平台插件注册（hermes 官方协议）."""
    # v2.1.0 运行时自检（Hermes ≥0.23.6）：requires_plugins 只影响加载顺序、缺失仅警告
    # （hermes_cli/plugins_manifest.py resolve_plugin_load_order），故以 ctx.has_plugin
    # （hermes_cli/plugins_context.py:59）探测官方 feishu 插件；旧 ctx 无该方法时跳过。
    official_enabled = _ctx_has_official_plugin(ctx)
    if official_enabled is False:
        try:
            _import_legacy_builtin()
        except ImportError as exc:
            raise RuntimeError(
                "feishu-streaming: cannot register — official 'feishu' plugin is not loaded/enabled "
                f"and no built-in Feishu adapter exists in this Hermes. {_INSTALL_GUIDE}\n"
                f"Original error:\n{exc}"
            ) from exc
    # v2.1.0 多 profile：按当前 profile 重新解析官方基类；与默认绑定相同时 profile_module
    # 为 None，走原单 profile 路径（导入期绑定 no-op、门面 _builtin_attr、_standalone_send）。
    profile_module = _profile_builtin(ctx)
    try:
        if profile_module is None:
            adapter_cls = _rebuild_class_with_real_base()
        else:
            adapter_cls = _rebuild_class_with_real_base(profile_module)
    except ImportError as exc:
        raise RuntimeError(
            "feishu-streaming: cannot register — Feishu base adapter (FeishuAdapter) unavailable. "
            f"{_INSTALL_GUIDE}\nOriginal error:\n{exc}"
        ) from exc
    if profile_module is None:
        facade_attr, standalone_sender = _builtin_attr, _standalone_send
    else:
        def facade_attr(name: str) -> Any:
            return getattr(profile_module, name)

        standalone_sender = _standalone_sender_for(profile_module, adapter_cls)
        _logger.info(
            "feishu-streaming: profile-scoped base adapter %s (profile package differs from default)",
            getattr(profile_module, "__name__", "?"),
        )
    if official_enabled or _base_is_official(profile_module):
        _warn_if_official_feishu_platform_enabled()
    _prewarm_config()
    # v2.0.9 P2-9 可观测性：网关默认日志级别 WARNING 会吞掉插件 INFO 生命周期
    # 日志（card created / finalized / sequence 自愈预警——生产排障的关键证据链，
    # gateway19 审计实证缺口）。插件 logger 树显式提到 INFO：自有命名空间不受
    # 网关全局级别影响，第三方日志零污染。
    logging.getLogger("hermes_lark_streaming").setLevel(logging.INFO)
    env_overrides, env_enable_credentials = _env_registration()

    ctx.register_platform(
        name=PLATFORM_NAME,
        label=adapter_cls.PLATFORM_LABEL,
        adapter_factory=adapter_cls,
        check_fn=facade_attr("feishu_deps_present"),
        ensure_deps_fn=facade_attr("check_feishu_requirements"),
        is_connected=facade_attr("_is_connected"),
        validate_config=facade_attr("_is_connected"),
        required_env=["FEISHU_APP_ID", "FEISHU_APP_SECRET"],
        # v2.1.0：1.0.0 官方插件的 check_feishu_requirements 只报告不安装（飞书依赖随
        # `hermes plugins install feishu` 安装，official feishu/register.py:_INSTALL_HINT），
        # 提示语同时覆盖新旧两代 Hermes。
        install_hint=(
            "Run `hermes setup` (Hermes ≤0.23.5) or `hermes plugins install feishu` "
            "(Hermes ≥0.23.6) to install Feishu support."
        ),
        setup_fn=facade_attr("interactive_setup"),
        apply_yaml_config_fn=facade_attr("_apply_yaml_config"),
        allowed_users_env="FEISHU_ALLOWED_USERS",
        allow_all_env="FEISHU_ALLOW_ALL_USERS",
        cron_deliver_env_var="FEISHU_HOME_CHANNEL",
        standalone_sender_fn=standalone_sender,
        max_message_length=8000,
        emoji="🪽",
        allow_update_command=True,
        env_overrides=env_overrides,
        env_enable_credentials=env_enable_credentials,
        allow_bots_env="FEISHU_ALLOW_BOTS",
        allowlist_suppresses_pairing=True,
        # v2.0.1：显式声明 display tier。TIER_HIGH = streaming 跟随全局开关 +
        # tool_progress "all"（进度行必须到达适配器才能进卡片状态面板）+
        # interim_assistant_messages 开（commentary → CH_INTERIM → 面板）。
        # 不声明时插件平台落 ""（全局默认），行为等价但受未来默认漂移影响；
        # 显式声明把流式卡片体验所需的显示基线固化下来。
        display_tier="high",
        platform_hint=(
            "Clarify on this Feishu/Lark surface: ask ONE question per clarify call "
            "(never batch multiple questions). Set multi_select only with explicit "
            "choices; omit choices only for a free-text question."
        ),
    )
    _logger.info("feishu-streaming: platform registered (zero monkey-patch)")


def _ctx_has_official_plugin(ctx: Any) -> bool | None:
    """``ctx.has_plugin("feishu")``；ctx 无该方法或探测异常时返回 None（不判定）."""
    has_plugin = getattr(ctx, "has_plugin", None)
    if not callable(has_plugin):
        return None
    try:
        return bool(has_plugin(_OFFICIAL_PLUGIN_ID))
    except Exception:  # noqa: BLE001 — 探测失败不阻断注册
        _logger.debug("feishu-streaming: ctx.has_plugin probe failed", exc_info=True)
        return None


def _base_is_official(module: Any = None) -> bool:
    """当前解析到的基类模块是否来自官方 feishu 插件（hermes_plugins.feishu[__home_*].adapter）."""
    try:
        name = str(getattr(module if module is not None else _get_builtin(), "__name__", "") or "")
    except Exception:  # noqa: BLE001
        return False
    return bool(_OFFICIAL_PKG_RE.match(name.rpartition(".")[0]))


def _official_feishu_platform_enabled() -> bool | None:
    """只读判断 ``platforms.feishu`` 是否会被启用（官方插件与本平台重复连接风险）.

    判定（镜像 1.0.0 gateway/config_env.py：显式 ``enabled: false`` 永远胜出；未声明时
    官方插件凭 FEISHU_APP_ID/SECRET 的 env_enablement_fn 或 extra.app_id 自动启用）：
    显式 enabled → 其布尔值；未声明 → extra.app_id 或两项 env 凭据齐全即视为启用。
    读不到配置/任何异常 → None（不告警）。绝不写配置。
    """
    try:
        import yaml

        from ..config.reader import _get_hermes_config_path, _to_bool, get_scoped_secret

        path = _get_hermes_config_path()
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) if path.exists() else {}
        platforms = raw.get("platforms") if isinstance(raw, dict) else None
        block = platforms.get(_OFFICIAL_PLUGIN_ID) if isinstance(platforms, dict) else None
        if isinstance(block, dict) and "enabled" in block:
            return _to_bool(block.get("enabled"))
        extra = block.get("extra") if isinstance(block, dict) else None
        if isinstance(extra, dict) and str(extra.get("app_id") or "").strip():
            return True
        return bool(
            get_scoped_secret("FEISHU_APP_ID", None) and get_scoped_secret("FEISHU_APP_SECRET", None)
        )
    except Exception:  # noqa: BLE001 — 告警装饰，失败不阻断注册
        _logger.debug("feishu-streaming: platforms.feishu probe skipped", exc_info=True)
        return None


def _warn_if_official_feishu_platform_enabled() -> None:
    if _official_feishu_platform_enabled():
        _logger.warning(
            "feishu-streaming: official 'feishu' plugin is active and platforms.feishu is (or will be) "
            "enabled — both platforms would connect with the same Feishu app (duplicate WebSocket / "
            "double replies). Set `platforms.feishu.enabled: false` in config.yaml to keep only "
            "feishu-streaming. (Config not modified.)"
        )



def _prewarm_config() -> None:
    """注册期只做依赖门槛检查；配置读取和迁移均由显式入口负责。"""
    try:
        from . import check_lark_oapi_floor

        check_lark_oapi_floor()
    except Exception:
        _logger.debug("feishu-streaming: dependency preflight skipped", exc_info=True)
