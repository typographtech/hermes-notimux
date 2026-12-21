"""Hermes directory-plugin tools entry point.

Hermes discovers ``provides_tools`` plugins through a root ``tools.py``. The
implementation lives in the installable ``notimux`` package beside it.
"""

from __future__ import annotations

if __package__:
    from .notimux.tools import register_tools
else:  # Direct pytest/import-path loading, where the root is not a package.
    from notimux.tools import register_tools

__all__ = ["register_tools"]
