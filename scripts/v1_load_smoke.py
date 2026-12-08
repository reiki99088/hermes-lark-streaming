#!/usr/bin/env python3
"""Hermes 1.0.0 真实加载冒烟（v2.1.0 适配验收，可重复运行）.

按 1.0.0 插件加载器的方式（hermes_cli/plugins_loader.py ``_load_directory_module``：
``spec_from_file_location`` + ``submodule_search_locations``，模块名
``hermes_plugins.<slug>``）在同一进程里依次：

  1. import 官方飞书插件为 ``hermes_plugins.feishu`` → ``register(ctx)``
  2. import 本仓库为 ``hermes_plugins.feishu_streaming_platform`` → ``register(ctx)``
     （与 1.0.0 ``requires_plugins`` 依赖顺序下的真实时序一致：被依赖者先 import + register）

``ctx`` 是记录型替身：记录 kwargs，并像 1.0.0 ``PluginContext.register_platform``
（hermes_cli/plugins_context.py:670）一样用**真实** ``PlatformEntry`` 构造条目、登记进
**真实** ``gateway.platform_registry``（未知 kwarg → TypeError；``Platform("feishu")``
动态成员因此可解析）。1.0.0 自身模块一律不 stub。

断言：
  - 本插件导入期即绑定官方 ``FeishuAdapter``（不走 register 期重建）；
  - ``adapter_factory`` 是官方 ``FeishuAdapter`` 的子类；
  - 本插件 register_platform 的 kwargs ⊆ ``PlatformEntry`` 字段（ast 解析源码 + 运行时 dataclass 双核）；
  - 用无凭据的假 ``PlatformConfig`` 实例化：成功（零参 super() 链路走通）或在明确的
    “缺凭据”处失败；lark-oapi 不可用时只接受“依赖缺失”类错误，绝不接受导入路径错误。

隔离：``HERMES_HOME``（以及 Windows 默认目录基准 ``LOCALAPPDATA``）指向
``tempfile.mkdtemp()``，进程内移除已安装 Hermes 的 editable finder，确保只用
``--hermes-dir`` 的 1.0.0 源码，不读写真实 Hermes 目录。退出码 0 = 通过。

用法：
  python scripts/v1_load_smoke.py [--hermes-dir DIR] [--feishu-plugin-dir DIR]
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import dataclasses
import importlib
import importlib.util
import os
import shutil
import sys
import tempfile
import traceback
import types
from pathlib import Path
from types import SimpleNamespace
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_REF = Path("C:/Users/98521/Projects/_ref")
_DEFAULT_HERMES = _DEFAULT_REF / "hermes-v1.0.0"
_DEFAULT_FEISHU = _DEFAULT_REF / "hermes-official-plugins" / "feishu"

_OFFICIAL_MODULE = "hermes_plugins.feishu"
_PLUGIN_MODULE = "hermes_plugins.feishu_streaming_platform"

_failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        _failures.append(name)
    return ok


def _isolate(hermes_dir: Path, home: str) -> None:
    """只用 1.0.0 源码：去掉已安装 Hermes 的 editable 查找器 / path hook，前置 1.0.0。"""
    os.environ["HERMES_HOME"] = home
    os.environ["LOCALAPPDATA"] = home  # Windows 默认 hermes 目录基准也指向临时目录
    for name in [k for k in os.environ if k.startswith("FEISHU_")]:
        os.environ.pop(name, None)  # 本进程内无凭据（不影响父进程）
    sys.meta_path[:] = [
        f for f in sys.meta_path
        if "editable" not in (getattr(f, "__module__", "") or "").lower()
    ]
    sys.path_hooks[:] = [
        h for h in sys.path_hooks
        if "editable" not in (getattr(h, "__module__", "") or repr(h)).lower()
    ]
    sys.path[:] = [p for p in sys.path if "__editable__" not in str(p)]
    sys.path_importer_cache.clear()
    sys.path.insert(0, str(hermes_dir))


def _load_directory_module(module_name: str, plugin_dir: Path) -> types.ModuleType:
    """镜像 1.0.0 ``PluginLoaderMixin._load_directory_module``（plugins_loader.py:898-933）。"""
    if "hermes_plugins" not in sys.modules:
        ns_pkg = types.ModuleType("hermes_plugins")
        ns_pkg.__path__ = []  # type: ignore[attr-defined]
        ns_pkg.__package__ = "hermes_plugins"
        sys.modules["hermes_plugins"] = ns_pkg
    init_file = plugin_dir / "__init__.py"
    spec = importlib.util.spec_from_file_location(
        module_name, init_file, submodule_search_locations=[str(plugin_dir)])
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot create module spec for {init_file}")
    module = importlib.util.module_from_spec(spec)
    module.__package__ = module_name
    module.__path__ = [str(plugin_dir)]  # type: ignore[attr-defined]
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        for name in [n for n in sys.modules if n == module_name or n.startswith(module_name + ".")]:
            sys.modules.pop(name, None)
        raise
    return module


class RecordingCtx:
    """记录型 ctx：register_platform 走真实 PlatformEntry + platform_registry，其余登记只记录。"""

    def __init__(self, manifest_name: str, loaded_plugins: set[str]) -> None:
        self.manifest = SimpleNamespace(name=manifest_name, source="user")
        self._loaded = loaded_plugins
        self.platform_kwargs: dict[str, Any] | None = None
        self.other_calls: list[str] = []

    def has_plugin(self, plugin_id: str) -> bool:
        return plugin_id in self._loaded

    def register_platform(self, **kwargs: Any) -> None:
        from gateway.platform_registry import PlatformEntry, platform_registry
        from hermes_constants import hermes_home_key

        self.platform_kwargs = dict(kwargs)
        entry_kwargs = dict(kwargs)
        entry_kwargs.setdefault("plugin_name", self.manifest.name)
        entry_kwargs.setdefault("required_env", [])
        entry = PlatformEntry(source="plugin", **entry_kwargs)  # 未知 kwarg → TypeError
        platform_registry.register(entry, scope=hermes_home_key())

    def __getattr__(self, name: str) -> Any:
        if name.startswith(("register_", "on_", "subscribe")):
            return lambda *a, **k: self.other_calls.append(name)
        raise AttributeError(name)


def _platform_entry_fields_from_source(hermes_dir: Path) -> set[str]:
    tree = ast.parse((hermes_dir / "gateway" / "platform_registry.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "PlatformEntry":
            return {
                stmt.target.id for stmt in node.body
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name)
            }
    raise RuntimeError("PlatformEntry not found in platform_registry.py")


_CREDENTIAL_MARKERS = ("app_id", "app_secret", "credential", "FEISHU_APP")
_DEPENDENCY_MARKERS = ("lark", "lark_oapi", "lark-oapi", "dependenc")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--hermes-dir", default=str(_DEFAULT_HERMES))
    parser.add_argument("--feishu-plugin-dir", default=str(_DEFAULT_FEISHU))
    args = parser.parse_args()
    hermes_dir = Path(args.hermes_dir).resolve()
    feishu_dir = Path(args.feishu_plugin_dir).resolve()
    if not (hermes_dir / "gateway" / "platform_registry.py").exists():
        print(f"hermes 1.0.0 源码目录无效: {hermes_dir}", file=sys.stderr)
        return 2
    if not (feishu_dir / "register.py").exists():
        print(f"官方 feishu 插件目录无效: {feishu_dir}", file=sys.stderr)
        return 2

    home = tempfile.mkdtemp(prefix="hls-v1-smoke-")
    print(f"HERMES_HOME={home}")
    try:
        _isolate(hermes_dir, home)
        return _run(hermes_dir, feishu_dir)
    finally:
        shutil.rmtree(home, ignore_errors=True)


def _run(hermes_dir: Path, feishu_dir: Path) -> int:
    lark_available = importlib.util.find_spec("lark_oapi") is not None
    print(f"lark-oapi available: {lark_available}")

    # 1) 官方插件：import + register（1.0.0 依赖顺序：被依赖者先）
    try:
        official = _load_directory_module(_OFFICIAL_MODULE, feishu_dir)
    except Exception as exc:  # noqa: BLE001
        check("official feishu plugin import", False, f"{type(exc).__name__}: {exc}")
        traceback.print_exc()
        return 1
    gw = sys.modules.get("gateway")
    check("gateway resolved from 1.0.0 source",
          bool(gw) and str(Path(gw.__file__).resolve()).startswith(str(hermes_dir)),
          str(getattr(gw, "__file__", None)))
    official_adapter = sys.modules[_OFFICIAL_MODULE + ".adapter"]
    check("official plugin import", True, official_adapter.__name__)
    ctx_official = RecordingCtx("feishu", set())
    try:
        official.register(ctx_official)
    except Exception as exc:  # noqa: BLE001
        check("official register(ctx)", False, f"{type(exc).__name__}: {exc}")
        traceback.print_exc()
        return 1
    check("official register(ctx) registered platform 'feishu'",
          bool(ctx_official.platform_kwargs) and ctx_official.platform_kwargs.get("name") == "feishu",
          "core_ships_feishu() 为真时官方插件不注册" if not ctx_official.platform_kwargs else "")

    # 2) 本插件：import（导入期绑定）+ register
    try:
        plugin = _load_directory_module(_PLUGIN_MODULE, REPO_ROOT)
    except Exception as exc:  # noqa: BLE001
        check("feishu-streaming import", False, f"{type(exc).__name__}: {exc}")
        traceback.print_exc()
        return 1
    pa = sys.modules[_PLUGIN_MODULE + ".plugin.adapter"]
    check("import-time binding to official FeishuAdapter",
          pa.FeishuStreamingAdapter.__bases__[0] is official_adapter.FeishuAdapter,
          f"bases={pa.FeishuStreamingAdapter.__bases__!r}")
    check("resolved base module", pa._builtin is official_adapter, getattr(pa._builtin, "__name__", None))
    ctx_plugin = RecordingCtx("feishu-streaming-platform", {"feishu"})
    try:
        plugin.register(ctx_plugin)
    except Exception as exc:  # noqa: BLE001
        check("feishu-streaming register(ctx)", False, f"{type(exc).__name__}: {exc}")
        traceback.print_exc()
        return 1
    kwargs = ctx_plugin.platform_kwargs or {}
    check("feishu-streaming register(ctx)", kwargs.get("name") == "feishu-streaming", kwargs.get("name"))
    factory = kwargs.get("adapter_factory")
    check("adapter_factory subclasses official FeishuAdapter",
          isinstance(factory, type) and issubclass(factory, official_adapter.FeishuAdapter),
          " -> ".join(f"{c.__module__}.{c.__qualname__}" for c in getattr(factory, "__mro__", ())[:4]))

    src_fields = _platform_entry_fields_from_source(hermes_dir)
    from gateway.platform_registry import PlatformEntry
    rt_fields = {f.name for f in dataclasses.fields(PlatformEntry)}
    extra_src = set(kwargs) - src_fields
    extra_rt = set(kwargs) - rt_fields
    check("kwargs ⊆ PlatformEntry fields (ast)", not extra_src, f"unknown={sorted(extra_src)}")
    check("kwargs ⊆ PlatformEntry fields (runtime)", not extra_rt, f"unknown={sorted(extra_rt)}")

    # 3) 无凭据实例化
    from gateway.config import Platform, PlatformConfig

    check("Platform('feishu') resolves", Platform("feishu").value == "feishu")
    check("Platform('feishu-streaming') resolves", Platform("feishu-streaming").value == "feishu-streaming")
    cfg = PlatformConfig(enabled=True, extra={})
    check("is_connected(no creds) is False", kwargs["is_connected"](cfg) is False)
    try:
        adapter = factory(cfg)
    except Exception as exc:  # noqa: BLE001
        text = f"{type(exc).__name__}: {exc}"
        is_import_path = isinstance(exc, ImportError) and not any(m in text for m in _DEPENDENCY_MARKERS)
        if not lark_available and any(m in text for m in _DEPENDENCY_MARKERS):
            check("instantiate without credentials", True, f"失败于依赖缺失（预期）: {text}")
        elif any(m in text for m in _CREDENTIAL_MARKERS) and not is_import_path:
            check("instantiate without credentials", True, f"失败于缺凭据（预期）: {text}")
        else:
            check("instantiate without credentials", False, text)
            traceback.print_exc()
    else:
        check("instantiate without credentials", True,
              f"实例化成功（无凭据不连接）：{type(adapter).__name__}, platform={adapter.platform.value}, "
              f"app_id={getattr(adapter, '_app_id', None)!r}")
        check("zero-arg super() chain (instance of official base)",
              isinstance(adapter, official_adapter.FeishuAdapter))
        check("adapter platform identity", adapter.platform.value == "feishu-streaming")
        check("card client unavailable without credentials", adapter._get_card_client() is None)
        # retire_clarify_card：未知 id → 交基类（基类 pop None 直接返回），不联网
        try:
            asyncio.run(adapter.retire_clarify_card("cid-missing", "expired"))
            check("retire_clarify_card(unknown id) delegates to base", True)
        except Exception as exc:  # noqa: BLE001
            check("retire_clarify_card(unknown id) delegates to base", False, f"{type(exc).__name__}: {exc}")

    check("legacy built-in path never imported", "plugins.platforms.feishu.adapter" not in sys.modules)
    hermes_like = ("gateway", "hermes_cli", "hermes_constants", "agent", "tools", "approval", "plugins", "cron")
    foreign = sorted(
        name for name, mod in list(sys.modules.items())
        if name.split(".")[0] in hermes_like and getattr(mod, "__file__", None)
        and not str(Path(mod.__file__).resolve()).lower().startswith(str(hermes_dir).lower())
    )
    check("all Hermes modules come from --hermes-dir", not foreign, f"foreign={foreign[:5]}")

    print()
    if _failures:
        print(f"SMOKE FAILED: {_failures}")
        return 1
    print("SMOKE OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
