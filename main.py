"""AstrBot plugin entry point.

Importing the adapter module registers the ``yuanmei`` platform adapter through
AstrBot's ``@register_platform_adapter`` decorator.  The decorator runs at
import time, so the plugin class itself does not need any event handlers.
"""

from astrbot.api.star import Context, Star

from .yuanmei_adapter import YuanmeiPlatformAdapter  # noqa: F401


class YuanmeiBridgePlugin(Star):
    """Plugin shell that exposes the Yuanmei platform adapter."""

    def __init__(self, context: Context) -> None:
        super().__init__(context)
