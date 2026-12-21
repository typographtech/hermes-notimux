"""Hermes Agent platform plugin for notimux MCP Events.

This root package is the Hermes directory-plugin entry point. The
implementation lives in the installable ``notimux`` package beside it.
Directory-plugin discovery loads ``tools.py`` separately for declared
``provides_tools``, so this entry point registers only the platform there.
"""

from __future__ import annotations

if __package__:
    from .notimux.adapter import register_platform, set_plugin_ctx
else:  # Direct pytest/import-path loading, where the root is not a package.
    from notimux.adapter import register_platform, set_plugin_ctx

__all__ = ["register", "register_platform", "set_plugin_ctx"]


def register(ctx):
    """Hermes directory-plugin entry point."""

    set_plugin_ctx(ctx)
    register_platform(ctx)
