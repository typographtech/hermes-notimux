"""Hermes Agent platform plugin for notimux MCP Events.

The plugin consumes notimux occurrences over outbound stream or poll transport
and delivers them to explicit, subscription-chosen Hermes targets. It is
content-blind and routing-neutral by design.
"""

from __future__ import annotations

from . import adapter as _adapter_module


def register(ctx, *, include_tools: bool = True):
    """Hermes plugin entry point.

    Directory-plugin discovery calls the root ``register`` for the platform and
    the root ``tools.register_tools`` separately. Pip/entry-point discovery has
    only this function, so tools are included by default there.
    """

    _adapter_module.set_plugin_ctx(ctx)
    _adapter_module.register_platform(ctx)
    if include_tools:
        from .tools import register_tools

        register_tools(ctx)
