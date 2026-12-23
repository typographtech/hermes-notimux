"""Hermes directory-plugin entry point for the notimux bridge.

The bridge registers exactly one platform and no tools. Hermes imports are
kept inside ``notimux.adapter``, loaded lazily from ``register`` so the rest
of the package stays importable without a Hermes process.
"""

from __future__ import annotations

if __package__:
    from .notimux.adapter import register_platform
else:  # Direct pytest/import-path loading, where the root is not a package.
    from notimux.adapter import register_platform

__all__ = ["register", "register_platform"]


def register(ctx):
    """Hermes directory-plugin entry point."""

    register_platform(ctx)
