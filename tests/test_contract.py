from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import yaml
from astrbot.core.platform.manager import PlatformManager
from astrbot_plugin_yuanmei import __version__


def test_metadata_yaml_has_required_fields():
    root = Path(__file__).resolve().parents[1]
    metadata = yaml.safe_load((root / "metadata.yaml").read_text(encoding="utf-8"))
    assert metadata["name"] == "astrbot_plugin_yuanmei"
    assert metadata["author"] == "APETD"
    assert metadata["repo"] == "https://github.com/APETD/astrbot_plugin_yuanmei"
    assert metadata["version"] == __version__ == "0.1.3"
    assert metadata["desc"]
    assert metadata["category"] == "platform_adapter"
    assert metadata["astrbot_version"] == ">=4.30.5,<5"


def test_root_requirements_declares_httpx():
    root = Path(__file__).resolve().parents[1]
    requirements = (root / "requirements.txt").read_text(encoding="utf-8")
    assert "httpx>=0.28.1" in requirements.splitlines()


async def test_active_star_registers_yuanmei_platform():
    from asyncio import Queue

    from astrbot.core.platform.register import platform_cls_map, platform_registry
    from astrbot_plugin_yuanmei.main import YuanmeiBridgePlugin
    from astrbot_plugin_yuanmei.yuanmei_adapter import (
        ADAPTER_NAME,
        YUANMEI_CONFIG_METADATA,
        YUANMEI_DEFAULT_CONFIG,
        YuanmeiPlatformAdapter,
    )

    manager = PlatformManager({"platform": [], "platform_settings": {}}, Queue())
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=manager))
    assert ADAPTER_NAME not in platform_cls_map
    await plugin.initialize()
    try:
        assert platform_cls_map[ADAPTER_NAME] is YuanmeiPlatformAdapter
        metadata = next(item for item in platform_registry if item.name == ADAPTER_NAME)
        assert metadata.support_streaming_message is False
        assert metadata.default_config_tmpl["unified_webhook_mode"] is True
        assert metadata.config_metadata == YUANMEI_CONFIG_METADATA
        assert "webhook_uuid" in YUANMEI_DEFAULT_CONFIG
    finally:
        await plugin.terminate()
    assert ADAPTER_NAME not in platform_cls_map


def test_state_database_paths_do_not_collide_after_sanitizing_ids():
    from astrbot_plugin_yuanmei.yuanmei_adapter import (
        PLUGIN_DATA_SUBDIR,
        YuanmeiPlatformAdapter,
    )

    paths = []
    for instance_id in ("客户/一", "客户_一", "客户 一"):
        instance = object.__new__(YuanmeiPlatformAdapter)
        instance.config = {}
        instance._instance_id = instance_id
        path = instance._state_db_path()
        assert path.parent.name == PLUGIN_DATA_SUBDIR
        paths.append(path.name)
    assert len(set(paths)) == 3


def test_every_custom_config_option_has_ui_metadata():
    from astrbot_plugin_yuanmei.yuanmei_adapter import (
        YUANMEI_CONFIG_METADATA,
        YUANMEI_DEFAULT_CONFIG,
    )

    builtin_keys = {
        "type",
        "id",
        "enable",
        "unified_webhook_mode",
        "webhook_uuid",
        "_yuanmei_state_db",
    }
    custom_keys = set(YUANMEI_DEFAULT_CONFIG) - builtin_keys
    assert custom_keys <= set(YUANMEI_CONFIG_METADATA)
    for key in custom_keys:
        meta = YUANMEI_CONFIG_METADATA[key]
        assert meta["description"]
        assert meta["type"] in {"string", "bool", "int", "list", "text"}
