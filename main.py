"""Manage Yuanmei registration and live adapters through AstrBot's lifecycle."""

import asyncio
from contextlib import suppress
from contextvars import Context as TaskContext
from typing import cast

from astrbot.api.star import Context, Star
from astrbot.core.platform.manager import PlatformManager
from astrbot.core.platform.register import (
    platform_cls_map,
    unregister_platform_adapters_by_module,
)

from .yuanmei_adapter import (
    ADAPTER_NAME,
    YuanmeiPlatformAdapter,
    register_yuanmei_adapter,
)


class YuanmeiBridgePlugin(Star):
    """Register Yuanmei while the Star is active and manage hot starts."""

    def __init__(self, context: Context) -> None:
        super().__init__(context)
        self._platforms = cast(PlatformManager, context.platform_manager)
        self._startup_task: asyncio.Task[None] | None = None
        self._startup_started = False

    async def initialize(self) -> None:
        if platform_cls_map.get(ADAPTER_NAME) is not YuanmeiPlatformAdapter:
            register_yuanmei_adapter(YuanmeiPlatformAdapter)

        instances = self._platforms.get_insts()
        # Older releases left live instances behind during an upgrade.
        for instance in tuple(instances):
            meta = instance.meta()
            if (
                meta.name == ADAPTER_NAME
                and type(instance) is not YuanmeiPlatformAdapter
            ):
                await self._platforms.terminate_platform(meta.id)

        # Core loads plugins before initializing PlatformManager. WebChat is
        # appended at the end of that initialization, even with no configured bots.
        if not any(instance.meta().name == "webchat" for instance in instances):
            return
        if self._startup_task is not None and not self._startup_task.done():
            return

        # load_platform awaits other plugins' on_platform_loaded hooks. Starting
        # it independently allows those hooks to acquire the plugin manager lock.
        self._startup_started = False
        self._startup_task = asyncio.create_task(
            self._start_configured_platforms(),
            name="yuanmei-start-configured-platforms",
            context=TaskContext(),
        )

    async def _start_configured_platforms(self) -> None:
        self._startup_started = True
        task = asyncio.current_task()
        for config in tuple(self._platforms.platforms_config):
            # A platform-loaded hook can disable this plugin while load_platform
            # is awaiting the hook. Stop this pass before loading another bot.
            if self._startup_task is not task:
                return
            if config.get("type") != ADAPTER_NAME or not config.get("enable"):
                continue
            if config not in self._platforms.platforms_config:
                continue
            platform_id = config.get("id")
            if any(
                inst.meta().id == platform_id for inst in self._platforms.get_insts()
            ):
                continue
            try:
                await self._platforms.load_platform(config)
            except Exception:
                self.logger.exception("Failed to load Yuanmei platform %r", platform_id)

    async def terminate(self) -> None:
        if platform_cls_map.get(ADAPTER_NAME) is YuanmeiPlatformAdapter:
            unregister_platform_adapters_by_module(YuanmeiPlatformAdapter.__module__)

        task, self._startup_task = self._startup_task, None
        # Cancel a queued pass. Once running, let its current load hook finish:
        # that hook may be awaiting this very plugin disable in another task.
        if task is not None and not self._startup_started:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

        for instance in tuple(self._platforms.get_insts()):
            meta = instance.meta()
            if meta.name == ADAPTER_NAME:
                await self._platforms.terminate_platform(meta.id)
