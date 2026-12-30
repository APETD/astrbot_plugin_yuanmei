from __future__ import annotations

import asyncio
from copy import deepcopy
from types import SimpleNamespace

import pytest_asyncio
from astrbot.core.platform.manager import PlatformManager
from astrbot.core.platform.register import (
    platform_cls_map,
    platform_registry,
    unregister_platform_adapters_by_module,
)
from astrbot.core.star.star_handler import EventType, star_handlers_registry, star_map
from astrbot_plugin_yuanmei.main import YuanmeiBridgePlugin
from astrbot_plugin_yuanmei.yuanmei_adapter import (
    ADAPTER_NAME,
    YuanmeiPlatformAdapter,
    register_yuanmei_adapter,
)


class PreviousYuanmeiAdapter(YuanmeiPlatformAdapter):
    """Model an adapter instance created before the plugin entry was reloaded."""


@pytest_asyncio.fixture
async def platform_manager(tmp_path):
    configs = [
        {
            "type": ADAPTER_NAME,
            "id": bot_id,
            "enable": enabled,
            "webhook_uuid": f"kept-webhook-{bot_id}",
            "unified_webhook_mode": True,
            "yuanmei_api_base_url": "https://chatbot.example.test",
            "yuanmei_api_token": "test-token",
            "yuanmei_webhook_secret": "test-secret",
            "_yuanmei_state_db": str(tmp_path / f"{bot_id}.sqlite3"),
        }
        for bot_id, enabled in (("bot-a", True), ("bot-b", True), ("bot-off", False))
    ]
    manager = PlatformManager(
        {"platform": configs, "platform_settings": {}}, asyncio.Queue()
    )
    try:
        yield manager
    finally:
        await manager.terminate()
        registered = platform_cls_map.get(ADAPTER_NAME)
        if registered is not None:
            unregister_platform_adapters_by_module(registered.__module__)


def live_platforms(manager):
    return {instance.meta().id: instance for instance in manager.get_insts()}


async def test_cold_start_leaves_adapter_creation_to_astrbot(platform_manager):
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=platform_manager))

    await plugin.initialize()
    assert platform_cls_map[ADAPTER_NAME] is YuanmeiPlatformAdapter
    assert plugin._startup_task is None
    assert platform_manager.get_insts() == []

    await platform_manager.initialize()
    live = live_platforms(platform_manager)
    assert set(live) == {"bot-a", "bot-b", "webchat"}

    await plugin.initialize()
    await asyncio.wait_for(plugin._startup_task, timeout=3)
    assert live_platforms(platform_manager) == live
    assert len(platform_manager.get_insts()) == len(live)
    assert sum(item.name == ADAPTER_NAME for item in platform_registry) == 1


async def test_hot_upgrade_recreates_old_instances_and_disable_preserves_configs(
    platform_manager,
):
    register_yuanmei_adapter(PreviousYuanmeiAdapter)
    expected_configs = deepcopy(platform_manager.platforms_config)
    await platform_manager.initialize()
    old = live_platforms(platform_manager)
    assert type(old["bot-a"]) is PreviousYuanmeiAdapter

    # AstrBot purges the old module's registration when reloading the Star.
    unregister_platform_adapters_by_module(PreviousYuanmeiAdapter.__module__)
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=platform_manager))
    await plugin.initialize()
    await asyncio.wait_for(plugin._startup_task, timeout=3)
    upgraded = live_platforms(platform_manager)
    for bot_id in ("bot-a", "bot-b"):
        assert old[bot_id]._closed
        assert type(upgraded[bot_id]) is YuanmeiPlatformAdapter
        assert upgraded[bot_id].config["webhook_uuid"] == f"kept-webhook-{bot_id}"
    assert upgraded["webchat"] is old["webchat"]
    assert platform_manager.platforms_config == expected_configs

    await plugin.terminate()
    assert ADAPTER_NAME not in platform_cls_map
    assert all(item.name != ADAPTER_NAME for item in platform_registry)
    assert upgraded["bot-a"]._closed and upgraded["bot-b"]._closed
    assert live_platforms(platform_manager) == {"webchat": old["webchat"]}
    # Bot-level configuration actions also cannot start a disabled plugin.
    await platform_manager.load_platform(platform_manager.platforms_config[0])
    assert live_platforms(platform_manager) == {"webchat": old["webchat"]}

    # AstrBot reuses the imported entry module when re-enabling a disabled Star.
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=platform_manager))
    await plugin.initialize()
    await asyncio.wait_for(plugin._startup_task, timeout=3)
    enabled = live_platforms(platform_manager)
    assert set(enabled) == {"bot-a", "bot-b", "webchat"}
    assert enabled["bot-a"] is not upgraded["bot-a"]
    assert platform_manager.platforms_config == expected_configs


async def test_disabling_before_queued_start_does_not_load_any_bot(platform_manager):
    await platform_manager.initialize()
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=platform_manager))

    await plugin.initialize()
    start = plugin._startup_task
    await plugin.terminate()

    assert start.cancelled()
    assert set(live_platforms(platform_manager)) == {"webchat"}


async def test_platform_loaded_hook_can_disable_plugin_during_hot_start(
    platform_manager, monkeypatch
):
    await platform_manager.initialize()
    plugin = YuanmeiBridgePlugin(SimpleNamespace(platform_manager=platform_manager))
    loaded = []

    async def platform_loaded():
        loaded.append(live_platforms(platform_manager)["bot-a"])
        await asyncio.create_task(plugin.terminate())

    handler = SimpleNamespace(
        handler_module_path=__name__,
        handler_name="platform_loaded",
        handler=platform_loaded,
    )
    monkeypatch.setitem(star_map, __name__, SimpleNamespace(name="test-lifecycle"))
    monkeypatch.setattr(
        star_handlers_registry,
        "get_handlers_by_event_type",
        lambda event_type: (
            [handler] if event_type is EventType.OnPlatformLoadedEvent else []
        ),
    )

    await plugin.initialize()
    await asyncio.wait_for(plugin._startup_task, timeout=3)

    assert len(loaded) == 1 and loaded[0]._closed
    assert set(live_platforms(platform_manager)) == {"webchat"}
    assert ADAPTER_NAME not in platform_cls_map
