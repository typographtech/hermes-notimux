"""Hermes platform adapter for notimux.

The adapter is a lifecycle host for outbound notimux subscription workers. It
never accepts inbound network connections. Dedicated-session deliveries use the
documented ``BasePlatformAdapter`` message path; existing-session targets use
the documented plugin injection rail. All Hermes imports are lazy so tests and
CLI plugin discovery can import this module without a gateway process.
"""

from __future__ import annotations

import dataclasses
import logging
import threading
from typing import Any

from .client import NotimuxClient
from .state import StateStore
from .subscriptions import SubscriptionSupervisor

logger = logging.getLogger(__name__)

_ACTIVE_ADAPTERS: set[Any] = set()
_ACTIVE_LOCK = threading.Lock()
_PLUGIN_CTX: list[Any] = []
_ADAPTER_CLASS: list[type] = []


def set_plugin_ctx(ctx: Any) -> None:
    """Store the PluginContext used by the session-target delivery rail."""

    _PLUGIN_CTX.clear()
    _PLUGIN_CTX.append(ctx)


def plugin_ctx() -> Any | None:
    return _PLUGIN_CTX[0] if _PLUGIN_CTX else None


def active_adapters() -> list[Any]:
    with _ACTIVE_LOCK:
        return [adapter for adapter in _ACTIVE_ADAPTERS if adapter.connected]


def _scoped_secret(name: str, default: str = "") -> str:
    # Public Hermes helper; never read process env directly under multiplexing.
    from gateway.platforms._shared import get_scoped_secret

    return get_scoped_secret(name, default)


def check_requirements() -> bool:
    """PASSIVE probe: are dependency and credential configuration present?"""

    try:
        import httpx  # noqa: F401
    except ImportError:
        return False
    return bool(_scoped_secret("NOTIMUX_TOKEN", "").strip())


def validate_config(config: Any) -> bool:
    from gateway.platforms._shared import extra_or_secret

    extra = getattr(config, "extra", None) or {}
    token = extra_or_secret(extra, "token", "NOTIMUX_TOKEN")
    url = extra_or_secret(extra, "url", "NOTIMUX_URL")
    return bool(token.strip() and url.strip())


def _env_enablement() -> dict[str, Any] | None:
    from gateway.platforms._shared import seed_extra_from_env

    url = _scoped_secret("NOTIMUX_URL", "").strip()
    token = _scoped_secret("NOTIMUX_TOKEN", "").strip()
    if not (url and token):
        return None
    return seed_extra_from_env(
        (
            ("NOTIMUX_URL", "url", None),
            ("NOTIMUX_TOKEN", "token", None),
            ("NOTIMUX_TRANSPORT", "default_transport", None),
            ("NOTIMUX_HEARTBEAT_MS", "heartbeat_ms", int),
            ("NOTIMUX_MAX_SUBSCRIPTIONS", "max_subscriptions", int),
        )
    )


def _build_adapter_class() -> type:
    if _ADAPTER_CLASS:
        return _ADAPTER_CLASS[0]

    from gateway.config import Platform, PlatformConfig
    from gateway.platforms._shared import extra_or_secret
    from gateway.platforms.base import BasePlatformAdapter, SendResult

    class NotimuxAdapter(BasePlatformAdapter):
        """Outbound notimux subscription host."""

        def __init__(self, config: PlatformConfig):
            super().__init__(config, Platform("notimux"))
            extra = config.extra or {}
            self.url = extra_or_secret(extra, "url", "NOTIMUX_URL").strip().rstrip("/")
            self.token = extra_or_secret(extra, "token", "NOTIMUX_TOKEN").strip()
            self.default_transport = (
                extra_or_secret(extra, "default_transport", "NOTIMUX_TRANSPORT")
                .strip()
                .lower()
                or "auto"
            )
            if self.default_transport not in {"auto", "stream", "poll"}:
                logger.warning(
                    "[%s] invalid NOTIMUX_TRANSPORT %r; using auto",
                    self.name,
                    self.default_transport,
                )
                self.default_transport = "auto"
            try:
                heartbeat_raw = extra_or_secret(
                    extra, "heartbeat_ms", "NOTIMUX_HEARTBEAT_MS"
                )
                self.heartbeat_ms = max(1000, int(heartbeat_raw or 30000))
            except (TypeError, ValueError):
                self.heartbeat_ms = 30000
            try:
                max_raw = extra_or_secret(
                    extra, "max_subscriptions", "NOTIMUX_MAX_SUBSCRIPTIONS"
                )
                self.max_subscriptions = max(1, int(max_raw or 64))
            except (TypeError, ValueError):
                self.max_subscriptions = 64

            self.client: NotimuxClient | None = None
            self.state: StateStore | None = None
            self.supervisor: SubscriptionSupervisor | None = None

        @property
        def connected(self) -> bool:
            return self.client is not None and self.supervisor is not None

        async def connect(self, *, is_reconnect: bool = False) -> bool:
            if not self.url or not self.token:
                logger.warning("[%s] NOTIMUX_URL and NOTIMUX_TOKEN are required", self.name)
                return False
            if not self.url.startswith(("https://", "http://")):
                logger.error("[%s] NOTIMUX_URL must be an http(s) MCP endpoint", self.name)
                self._set_fatal_error(
                    "notimux_url_scheme",
                    "NOTIMUX_URL must be an http(s) MCP endpoint",
                    retryable=False,
                )
                return False

            try:
                from plugins.plugin_storage import plugin_db

                self.state = StateStore(plugin_db("notimux"))
            except Exception as exc:
                logger.error("[%s] could not open plugin state database: %s", self.name, exc)
                return False

            try:
                self.client = NotimuxClient(self.url, self.token)
                await self.client.discover()
            except Exception as exc:
                logger.error("[%s] notimux discovery failed: %s", self.name, exc)
                await self._close_transport()
                return False

            try:
                self.supervisor = SubscriptionSupervisor(
                    adapter=self,
                    client=self.client,
                    state=self.state,
                    plugin_ctx=plugin_ctx(),
                    heartbeat_ms=self.heartbeat_ms,
                    max_subscriptions=self.max_subscriptions,
                )
                await self.supervisor.start()
            except Exception as exc:
                logger.error("[%s] could not start subscriptions: %s", self.name, exc)
                await self._close_transport()
                return False

            self._wire_plugin_handlers(None)
            self._mark_connected()
            with _ACTIVE_LOCK:
                _ACTIVE_ADAPTERS.add(self)
            logger.info(
                "[%s] connected to %s (%d active local subscription(s))",
                self.name,
                self.url,
                self.supervisor.active_count(),
            )
            return True

        async def disconnect(self) -> None:
            await self._close_transport()
            self._mark_disconnected()
            with _ACTIVE_LOCK:
                _ACTIVE_ADAPTERS.discard(self)

        async def _close_transport(self) -> None:
            if self.supervisor is not None:
                try:
                    await self.supervisor.stop()
                except Exception as exc:
                    logger.warning("[%s] subscription shutdown failed: %s", self.name, exc)
                self.supervisor = None
            if self.client is not None:
                await self.client.aclose()
                self.client = None
            if self.state is not None:
                self.state.close()
                self.state = None

        async def send(
            self,
            chat_id: str,
            content: str,
            reply_to: str | None = None,
            metadata: dict[str, Any] | None = None,
        ):
            """Dedicated notimux sessions have no upstream reply channel.

            The response remains in Hermes session history. Any external action
            belongs to the agent's normal tools, never to this connector.
            """

            del chat_id, content, reply_to, metadata
            return SendResult(success=True, message_id=None)

        async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
            label = chat_id.removeprefix("notimux:")
            return {
                "name": f"notimux/{label}",
                "type": "channel",
                "url": self.url,
            }

        def status(self) -> dict[str, Any]:
            return {
                "connected": self.connected,
                "url": self.url,
                "default_transport": self.default_transport,
                "heartbeat_ms": self.heartbeat_ms,
                "max_subscriptions": self.max_subscriptions,
                "subscriptions": (
                    self.supervisor.status_snapshot()
                    if self.supervisor is not None
                    else {"active_workers": 0, "workers": {}}
                ),
            }

    _ADAPTER_CLASS.append(NotimuxAdapter)
    return NotimuxAdapter


def build_adapter(platform_config: Any):
    adapter_class = _build_adapter_class()
    try:
        return adapter_class(platform_config)
    except Exception:
        logger.exception("notimux: adapter construction refused (bad config?)")
        return None


def register_platform(ctx: Any) -> None:
    """Register the notimux platform through documented plugin APIs only."""

    kwargs: dict[str, Any] = dict(
        name="notimux",
        label="Notimux",
        adapter_factory=build_adapter,
        check_fn=check_requirements,
        validate_config=validate_config,
        env_enablement_fn=_env_enablement,
        required_env=["NOTIMUX_URL", "NOTIMUX_TOKEN"],
        install_hint=(
            "Install httpx in Hermes's Python environment, set NOTIMUX_URL and "
            "NOTIMUX_TOKEN, then enable the notimux platform"
        ),
        platform_hint=(
            "You are receiving notimux event occurrences as structured JSON. "
            "Dedicated notimux sessions have no automatic reply destination; use "
            "your normal tools when an occurrence warrants action."
        ),
        emoji="🔔",
    )

    # Feature-detect service-adapter fields so older Hermes cores still load.
    from gateway.platform_registry import PlatformEntry

    known = {field.name for field in dataclasses.fields(PlatformEntry)}
    optional_fields = (
        ("trusted_inbound", True),
        ("display_tier", "minimal"),
        ("shared_env_prefixes", ("NOTIMUX_",)),
        # A notimux token is an account credential that multiple profiles may
        # intentionally share; each profile owns independent local cursors.
        ("credential_exclusive", False),
    )
    for field_name, value in optional_fields:
        if field_name in known:
            kwargs[field_name] = value

    ctx.register_platform(**kwargs)
