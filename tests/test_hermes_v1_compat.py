"""v2.1.0：Hermes 1.0.0 适配回归（不依赖真实 Hermes 安装，全部用 stub 模块）.

背景：Hermes ≥0.23.6 把飞书移出核心改为官方 ``feishu`` 插件，1.0.0 加载器把它导入为
``hermes_plugins.feishu``（其他 profile 带 ``__home_<digest>`` 后缀）。本插件基类解析改为
“已加载的官方插件优先、旧内置 ``plugins.platforms.feishu.adapter`` 兜底”。

覆盖：
- ``_import_builtin()`` 的官方包选择规则（当前 profile 后缀 → 裸名 → 字母序）与旧路径兜底；
- 两者都缺失时的报错指引、``register()`` 的 RuntimeError，ctx 无 ``has_plugin`` 不崩；
- ``register_platform`` kwargs ⊆ v1.0.0 ``PlatformEntry`` 字段（ast 解析 _ref 源码）；
- plugin.yaml ``requires_plugins`` 与版本一致性；
- ``approval.clarify_gateway`` 优先、``tools.clarify_gateway`` 回退；
- ``platforms.feishu`` 重复连接告警判定；
- 子进程：导入期绑定官方 stub 基类 / register 期重建后零参 ``super()`` 身份正确 /
  表单提交校验走官方 ``validate_card_action`` 模块函数。

隔离：进程内用例只经 ``monkeypatch`` 改 ``sys.modules`` 与模块全局（teardown 自动还原）；
涉及类绑定/重建的用例在子进程中运行（``HERMES_HOME`` 指向临时目录）。
"""

from __future__ import annotations

import ast
import hashlib
import logging
import os
import subprocess
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import hermes_lark_streaming
from hermes_lark_streaming.plugin import adapter as A

_REPO_ROOT = Path(__file__).resolve().parent.parent
_REF_V1 = Path(os.environ.get("HERMES_V1_REF", "C:/Users/98521/Projects/_ref/hermes-v1.0.0"))
_LEGACY_PATHS = A._BUILTIN_CANDIDATES


# ── stub 工具 ────────────────────────────────────────────────────────────────
class _StubBase:
    """最小 FeishuAdapter 替身。"""

    _CARD_ACTION_ROUTES = ()

    def __init__(self, config):
        self.config = config


def _stub_adapter_module(name: str) -> types.ModuleType:
    mod = types.ModuleType(name)
    mod.FeishuAdapter = type("FeishuAdapter", (_StubBase,), {"__module__": name})
    for sym in ("feishu_deps_present", "check_feishu_requirements", "_is_connected",
                "interactive_setup", "_apply_yaml_config", "_sdk_build", "_sdk_domain",
                "_load_lark_oapi", "send_error", "describe_proxy_error", "env_proxy_for_redaction",
                "validate_card_action"):
        setattr(mod, sym, lambda *a, **k: None)
    mod.PatchMessageRequest = object
    mod.PatchMessageRequestBody = object
    mod._MIGRATION_IMAGE_EXTS = mod._MIGRATION_VIDEO_EXTS = mod._MIGRATION_AUDIO_EXTS = set()
    mod._ONBOARD_OPEN_URLS = {"feishu": "https://open.feishu.cn"}
    return mod


def _inject_package(monkeypatch: pytest.MonkeyPatch, pkg_name: str) -> types.ModuleType:
    """注入 ``pkg_name`` 包及其 ``.adapter`` 子模块（含父包链）。返回 adapter 模块。"""
    parts = pkg_name.split(".")
    for i in range(1, len(parts)):
        parent = ".".join(parts[:i])
        if not isinstance(sys.modules.get(parent), types.ModuleType):
            ns = types.ModuleType(parent)
            ns.__path__ = []  # type: ignore[attr-defined]
            monkeypatch.setitem(sys.modules, parent, ns)
    pkg = types.ModuleType(pkg_name)
    pkg.__path__ = []  # type: ignore[attr-defined]
    adapter_mod = _stub_adapter_module(pkg_name + ".adapter")
    pkg.adapter = adapter_mod  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, pkg_name, pkg)
    monkeypatch.setitem(sys.modules, pkg_name + ".adapter", adapter_mod)
    return adapter_mod


def _clear_official(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(sys.modules):
        if name == "hermes_plugins.feishu" or name.startswith("hermes_plugins.feishu__home_") \
                or name.startswith("hermes_plugins.feishu."):
            monkeypatch.delitem(sys.modules, name, raising=False)


def _block_legacy(monkeypatch: pytest.MonkeyPatch) -> None:
    for path in _LEGACY_PATHS:
        monkeypatch.setitem(sys.modules, path, None)  # None → import 抛 ModuleNotFoundError


def _inject_legacy(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    return _inject_package(monkeypatch, "plugins.platforms.feishu")


# ── 1. 基类解析：官方插件优先 ────────────────────────────────────────────────
def test_import_builtin_selects_loaded_official_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    official = _inject_package(monkeypatch, "hermes_plugins.feishu")
    assert A._import_builtin() is official


def test_official_preferred_over_legacy_when_both_present(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    for path in _LEGACY_PATHS:
        monkeypatch.delitem(sys.modules, path, raising=False)
    _inject_legacy(monkeypatch)
    official = _inject_package(monkeypatch, "hermes_plugins.feishu")
    assert A._import_builtin() is official


def test_current_profile_suffix_wins_over_bare(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    digest = hashlib.sha256(b"profile-b").hexdigest()[:12]
    _inject_package(monkeypatch, "hermes_plugins.feishu")
    _inject_package(monkeypatch, "hermes_plugins.feishu__home_000000000000")
    own = _inject_package(monkeypatch, f"hermes_plugins.feishu__home_{digest}")
    monkeypatch.setattr(A, "_current_scope_digest", lambda: digest)
    assert A._import_builtin() is own


def test_bare_name_wins_when_profile_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    bare = _inject_package(monkeypatch, "hermes_plugins.feishu")
    _inject_package(monkeypatch, "hermes_plugins.feishu__home_aaaaaaaaaaaa")
    monkeypatch.setattr(A, "_current_scope_digest", lambda: None)
    assert A._import_builtin() is bare


def test_alphabetical_when_only_suffixed_and_profile_unmatched(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    _inject_package(monkeypatch, "hermes_plugins.feishu__home_bbbbbbbbbbbb")
    first = _inject_package(monkeypatch, "hermes_plugins.feishu__home_aaaaaaaaaaaa")
    monkeypatch.setattr(A, "_current_scope_digest", lambda: "cccccccccccc")
    assert A._import_builtin() is first


def test_candidate_pattern_ignores_unrelated_modules(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    for name in ("hermes_plugins.feishu_streaming_platform", "hermes_plugins.platforms__feishu",
                 "hermes_plugins.feishu__home_xyz"):  # 非十六进制摘要也不认
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    _inject_package(monkeypatch, "hermes_plugins.feishu")
    assert A._official_package_names() == ["hermes_plugins.feishu"]


def test_current_scope_digest_matches_v1_loader_algorithm(monkeypatch: pytest.MonkeyPatch) -> None:
    consts = types.ModuleType("hermes_constants")
    consts.hermes_home_key = lambda: "c:\\users\\x\\appdata\\local\\hermes\\profiles\\b"
    monkeypatch.setitem(sys.modules, "hermes_constants", consts)
    expected = hashlib.sha256(consts.hermes_home_key().encode("utf-8")).hexdigest()[:12]
    assert A._current_scope_digest() == expected


# ── 2. 旧内置兜底 / 全缺失报错 ───────────────────────────────────────────────
def test_legacy_builtin_fallback_when_no_official(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    for path in _LEGACY_PATHS:
        monkeypatch.delitem(sys.modules, path, raising=False)
    legacy = _inject_legacy(monkeypatch)
    assert A._import_builtin() is legacy


def test_import_error_carries_install_guide(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    with pytest.raises(ImportError) as info:
        A._import_builtin()
    text = str(info.value)
    assert "hermes plugins install feishu" in text
    assert "platforms.feishu.enabled: false" in text


class _RecordingCtx:
    def __init__(self, has_plugin=None):
        self.kwargs = None
        if has_plugin is not None:
            self.has_plugin = has_plugin

    def register_platform(self, **kwargs):
        self.kwargs = kwargs


def _reset_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(A, "_builtin", None)
    monkeypatch.setattr(A, "_BUILTIN_IMPORT_ERROR", A._BUILTIN_IMPORT_ERROR)


def test_register_raises_with_guide_when_official_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    _reset_resolution(monkeypatch)
    ctx = _RecordingCtx(has_plugin=lambda pid: False)
    with pytest.raises(RuntimeError) as info:
        A.register(ctx)
    text = str(info.value)
    assert "feishu" in text and "hermes plugins install feishu" in text
    assert "platforms.feishu.enabled: false" in text
    assert ctx.kwargs is None


def test_register_without_has_plugin_does_not_crash_differently(monkeypatch: pytest.MonkeyPatch) -> None:
    """旧 ctx 无 has_plugin：不得 AttributeError，基类缺失仍是带指引的 RuntimeError。"""
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    _reset_resolution(monkeypatch)
    ctx = _RecordingCtx()
    assert not hasattr(ctx, "has_plugin")
    with pytest.raises(RuntimeError) as info:
        A.register(ctx)
    assert "hermes plugins install feishu" in str(info.value)
    assert ctx.kwargs is None


def test_register_with_has_plugin_false_but_legacy_available(monkeypatch: pytest.MonkeyPatch) -> None:
    """0.23.5：官方插件不在、旧内置在 → 正常注册（has_plugin False 不误杀）。"""
    _clear_official(monkeypatch)
    for path in _LEGACY_PATHS:
        monkeypatch.delitem(sys.modules, path, raising=False)
    legacy = _inject_legacy(monkeypatch)
    _reset_resolution(monkeypatch)
    monkeypatch.setattr(A, "_rebuild_class_with_real_base", lambda: A.FeishuStreamingAdapter)
    monkeypatch.setattr(A, "_prewarm_config", lambda: None)
    monkeypatch.setattr(logging.getLogger("hermes_lark_streaming"), "level", logging.getLogger("hermes_lark_streaming").level)
    ctx = _RecordingCtx(has_plugin=lambda pid: False)
    A.register(ctx)
    assert ctx.kwargs["name"] == "feishu-streaming"
    assert ctx.kwargs["check_fn"] is legacy.feishu_deps_present


# ── 3. PlatformEntry 字段契约（v1.0.0 源码 ast 解析）──────────────────────────
def _v1_platform_entry_fields() -> set[str]:
    src = _REF_V1 / "gateway" / "platform_registry.py"
    if not src.exists():
        pytest.skip(f"Hermes v1.0.0 reference source not found: {src}")
    tree = ast.parse(src.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "PlatformEntry":
            return {
                stmt.target.id for stmt in node.body
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name)
            }
    raise AssertionError("PlatformEntry not found")


def test_register_kwargs_subset_of_v1_platform_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    fields = _v1_platform_entry_fields()
    _clear_official(monkeypatch)
    _block_legacy(monkeypatch)
    _inject_package(monkeypatch, "hermes_plugins.feishu")
    _reset_resolution(monkeypatch)
    monkeypatch.setattr(A, "_rebuild_class_with_real_base", lambda: A.FeishuStreamingAdapter)
    monkeypatch.setattr(A, "_prewarm_config", lambda: None)
    monkeypatch.setattr(A, "_warn_if_official_feishu_platform_enabled", lambda: None)
    monkeypatch.setattr(logging.getLogger("hermes_lark_streaming"), "level", logging.getLogger("hermes_lark_streaming").level)
    ctx = _RecordingCtx(has_plugin=lambda pid: pid == "feishu")
    A.register(ctx)
    assert ctx.kwargs, "register_platform not called"
    unknown = set(ctx.kwargs) - fields
    assert not unknown, f"kwargs unknown to v1.0.0 PlatformEntry: {sorted(unknown)}"


# ── 4. manifest / 版本一致性 ─────────────────────────────────────────────────
def test_plugin_yaml_requires_official_feishu_and_version_consistent() -> None:
    manifest = yaml.safe_load((_REPO_ROOT / "plugin.yaml").read_text(encoding="utf-8"))
    deps = manifest.get("requires_plugins")
    assert isinstance(deps, list) and len(deps) == 1
    dep = deps[0]
    dep_id = dep if isinstance(dep, str) else dep.get("id")
    assert dep_id == "feishu"
    assert not (isinstance(dep, dict) and dep.get("version_range")), "不得声明 version_range"
    assert manifest["requires_hermes"] == ">=0.23"
    version = str(manifest["version"])
    assert hermes_lark_streaming.__version__ == version
    assert tuple(int(p) for p in version.split(".")[:2]) >= (2, 1)
    import tomllib

    project = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project.get("dynamic") == ["version"] and "version" not in project
    changelog = (_REPO_ROOT / "docs" / "CHANGELOG.md").read_text(encoding="utf-8")
    assert f"## v{version}" in changelog


# ── 5. clarify gateway 导入迁移 ──────────────────────────────────────────────
def _pkg(monkeypatch: pytest.MonkeyPatch, name: str) -> types.ModuleType:
    mod = types.ModuleType(name)
    mod.__path__ = []  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, name, mod)
    return mod


def test_clarify_gateway_prefers_approval(monkeypatch: pytest.MonkeyPatch) -> None:
    from hermes_lark_streaming.compat import clarify_gateway_module

    _pkg(monkeypatch, "approval")
    _pkg(monkeypatch, "tools")
    new = types.ModuleType("approval.clarify_gateway")
    old = types.ModuleType("tools.clarify_gateway")
    monkeypatch.setitem(sys.modules, "approval.clarify_gateway", new)
    monkeypatch.setitem(sys.modules, "tools.clarify_gateway", old)
    assert clarify_gateway_module() is new


def test_clarify_gateway_falls_back_to_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    from hermes_lark_streaming.compat import clarify_gateway_module

    monkeypatch.setitem(sys.modules, "approval.clarify_gateway", None)  # 新路径不可导入
    _pkg(monkeypatch, "tools")
    old = types.ModuleType("tools.clarify_gateway")
    monkeypatch.setitem(sys.modules, "tools.clarify_gateway", old)
    assert clarify_gateway_module() is old


# ── 6. platforms.feishu 重复连接告警（只读判定，不改配置）────────────────────
@pytest.mark.parametrize(
    ("config_text", "env", "expected"),
    [
        ("platforms:\n  feishu:\n    enabled: false\n", {"FEISHU_APP_ID": "a", "FEISHU_APP_SECRET": "s"}, False),
        ("platforms:\n  feishu:\n    enabled: true\n", {}, True),
        ("platforms:\n  feishu-streaming:\n    enabled: true\n", {"FEISHU_APP_ID": "a", "FEISHU_APP_SECRET": "s"}, True),
        ("platforms:\n  feishu-streaming:\n    enabled: true\n", {}, False),
    ],
)
def test_official_feishu_platform_enabled_probe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config_text: str, env: dict, expected: bool,
) -> None:
    from hermes_lark_streaming.config import reader

    cfg = tmp_path / "config.yaml"
    cfg.write_text(config_text, encoding="utf-8")
    before = cfg.read_bytes()
    monkeypatch.setattr(reader, "_get_hermes_config_path", lambda: cfg)
    monkeypatch.setattr(reader, "get_scoped_secret", lambda name, default=None, **_: env.get(name, default))
    assert A._official_feishu_platform_enabled() is expected
    assert cfg.read_bytes() == before  # 只读


def test_duplicate_connection_warning_logged(monkeypatch: pytest.MonkeyPatch, caplog) -> None:
    monkeypatch.setattr(A, "_official_feishu_platform_enabled", lambda: True)
    with caplog.at_level(logging.WARNING, logger="hermes_lark_streaming"):
        A._warn_if_official_feishu_platform_enabled()
    assert any("platforms.feishu.enabled: false" in r.getMessage() for r in caplog.records)


# ── 7. 子进程：类绑定 / 重建 / 零参 super() ──────────────────────────────────
_SUBPROCESS_PRELUDE = r"""
import asyncio, importlib.util, os, sys, types

REPO = __REPO_ROOT__

class StubBase:
    _CARD_ACTION_ROUTES = (("hermes_clarify_action", "_handle_clarify_card_action"),)
    def __init__(self, config):
        self.config = config
        self.init_calls = getattr(self, "init_calls", 0) + 1
    async def send(self, *a, **k):
        return "BASE_SEND"
    async def edit_message(self, *a, **k):
        return "BASE_EDIT"
    async def send_clarify(self, *a, **k):
        return "BASE_CLARIFY"
    async def delete_message(self, chat_id, message_id):
        return ("BASE_DELETE", chat_id, message_id)
    async def retire_clarify_card(self, clarify_id, notice):
        return ("BASE_RETIRE", clarify_id)
    def _card_response(self, card=None):
        return ("CARD_RESPONSE", card)

VALIDATE_CALLS = []

def make_official(pkg_name):
    pkg = types.ModuleType(pkg_name); pkg.__path__ = []
    mod = types.ModuleType(pkg_name + ".adapter")
    mod.FeishuAdapter = type("FeishuAdapter", (StubBase,), {"__module__": mod.__name__})
    for sym in ("feishu_deps_present", "check_feishu_requirements", "_is_connected",
                "interactive_setup", "_apply_yaml_config"):
        setattr(mod, sym, lambda *a, **k: None)
    def validate_card_action(adapter, *, event, state, label, ident):
        VALIDATE_CALLS.append((adapter, label, ident))
        return None
    mod.validate_card_action = validate_card_action
    pkg.adapter = mod
    sys.modules[pkg_name] = pkg
    sys.modules[pkg_name + ".adapter"] = mod
    return mod

# 阻断旧内置路径（子进程解释器可能装有旧版 Hermes）
for path in ("plugins.platforms.feishu.adapter", "hermes.plugins.platforms.feishu.adapter",
             "hermes_plugins.platforms.feishu.adapter"):
    sys.modules[path] = None
ns = types.ModuleType("hermes_plugins"); ns.__path__ = []; ns.__package__ = "hermes_plugins"
sys.modules["hermes_plugins"] = ns

def load_plugin():
    # 与 1.0.0 加载器同款：hermes_plugins.<slug>
    name = "hermes_plugins.feishu_streaming_platform"
    spec = importlib.util.spec_from_file_location(
        name, os.path.join(REPO, "__init__.py"), submodule_search_locations=[REPO])
    pkg = importlib.util.module_from_spec(spec)
    pkg.__package__ = name
    pkg.__path__ = [REPO]
    sys.modules[name] = pkg
    spec.loader.exec_module(pkg)
    return pkg, sys.modules[name + ".plugin.adapter"]

class Ctx:
    def __init__(self):
        self.kwargs = None
    def has_plugin(self, pid):
        return pid == "feishu"
    def register_platform(self, **kw):
        self.kwargs = kw
""".replace("__REPO_ROOT__", repr(str(_REPO_ROOT)))


def _run_subprocess(body: str, tmp_path: Path) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("FEISHU_")}
    env["HERMES_HOME"] = str(tmp_path)
    proc = subprocess.run(
        [sys.executable, "-c", _SUBPROCESS_PRELUDE + body],
        capture_output=True, text=True, timeout=120, env=env, cwd=str(tmp_path),
    )
    assert proc.returncode == 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    return proc.stdout


def test_subprocess_official_only_import_time_binding_and_super(tmp_path: Path) -> None:
    out = _run_subprocess(r"""
official = make_official("hermes_plugins.feishu")
pkg, A = load_plugin()
cls = A.FeishuStreamingAdapter
assert cls.__bases__ == (official.FeishuAdapter,), cls.__bases__   # 导入期绑定
ctx = Ctx()
pkg.register(ctx)
factory = ctx.kwargs["adapter_factory"]
assert factory is cls, "import-time binding → register no-op"
assert official.FeishuAdapter in factory.__mro__ and StubBase in factory.__mro__
inst = factory(types.SimpleNamespace(extra={}, enabled=True))
assert inst.init_calls == 1                                      # super().__init__ 生效
assert asyncio.run(inst.delete_message("oc_x", "om_y")) == ("BASE_DELETE", "oc_x", "om_y")
# 表单提交：官方插件已无 _validate_card_action 方法 → 走门面模块 validate_card_action
inst._clarify_state = {"c1": {"chat_id": "oc_x", "session_key": "s"}}
resp = inst._handle_clarify_card_action(
    event=types.SimpleNamespace(), action_value={"hermes_clarify_action": "form_submit", "clarify_id": "c1"},
    loop=None)
assert resp == ("CARD_RESPONSE", None), resp
assert VALIDATE_CALLS and VALIDATE_CALLS[0][0] is inst and VALIDATE_CALLS[0][1:] == ("clarify", "c1")
print("OFFICIAL_OK")
""", tmp_path)
    assert "OFFICIAL_OK" in out


def test_subprocess_rebuild_at_register_keeps_zero_arg_super(tmp_path: Path) -> None:
    """导入期官方插件未加载（占位基类）→ register() 时官方已在 → 重建类且 super() 身份正确。"""
    out = _run_subprocess(r"""
pkg, A = load_plugin()
old = A.FeishuStreamingAdapter
assert old.__bases__[0] is A._MissingBuiltin, old.__bases__
official = make_official("hermes_plugins.feishu")                 # 依赖插件此刻才加载
ctx = Ctx()
pkg.register(ctx)
factory = ctx.kwargs["adapter_factory"]
assert factory is not old and factory.__bases__ == (official.FeishuAdapter,), factory.__bases__
assert A.FeishuStreamingAdapter is factory
# 所有带 __class__ cell 的方法都指向新类
for name, value in vars(factory).items():
    fn = getattr(value, "__func__", value)
    code = getattr(fn, "__code__", None)
    if code is not None and "__class__" in code.co_freevars:
        cell = fn.__closure__[code.co_freevars.index("__class__")]
        assert cell.cell_contents is factory, name
# 旧类未被改写（其方法 cell 仍指向旧类）
code = old.__init__.__code__
assert old.__init__.__closure__[code.co_freevars.index("__class__")].cell_contents is old
inst = factory(types.SimpleNamespace(extra={}, enabled=True))
assert inst.init_calls == 1
inst._clarify_state = {}
assert asyncio.run(inst.delete_message("oc_1", "om_2")) == ("BASE_DELETE", "oc_1", "om_2")
assert asyncio.run(inst.retire_clarify_card("cid", "expired")) == ("BASE_RETIRE", "cid")
assert asyncio.run(inst.send_clarify("oc_1", "Q?", ["a", "b"], "cid", session_key="s")) == "BASE_CLARIFY"
print("REBUILD_OK")
""", tmp_path)
    assert "REBUILD_OK" in out


def test_subprocess_register_fails_cleanly_without_any_base(tmp_path: Path) -> None:
    out = _run_subprocess(r"""
pkg, A = load_plugin()
class OldCtx:
    called = False
    def register_platform(self, **kw):
        self.called = True
ctx = OldCtx()
try:
    pkg.register(ctx)
except RuntimeError as exc:
    assert "hermes plugins install feishu" in str(exc), exc
    assert not ctx.called
    print("NOBASE_OK")
""", tmp_path)
    assert "NOBASE_OK" in out
