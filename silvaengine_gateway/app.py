# -*- coding: utf-8 -*-
"""
SilvaEngine Gateway - FastAPI app factory.

Creates the FastAPI app, loads route manifest, initializes auth + rate limit
middleware, mounts health/auth routes, and dynamically registers module
dispatch routes from the manifest.

Banyan hosting (built-in): the gateway can host the Banyan 12 engines,
which were built for the AWS Lambda chain (API Gateway → perm_engine
Lambda authorizer → engine Lambda, settings from the ``se-configdata``
DynamoDB table, cross-engine calls over httpx pools pointed at the cloud
API Gateway). Four pieces adapt the gateway to that contract with zero
changes on the engine side: the se-configdata setting overlay
(setting_builder), the framework pool bootstrap
(``_bootstrap_framework_pools`` below), the Banyan path normalizer
(middleware.path_normalizer), and the PermAuthorizer auth bridge
(auth.middleware). The auth bridge is selected PER MODULE via a generic
``ModuleSpec.auth_bridge`` label (not a single gateway-wide endpoint_id
switch) — any module with ``auth_bridge: banyan`` in its route manifest
entry gets real PermAuthorizer checking for every tenant (see
``router_builder.route_templates_for_auth_bridge``). Everything is inert
unless at least one module opts in — a gateway whose manifest has no
``auth_bridge: banyan`` modules behaves exactly as before.
"""

from __future__ import print_function

__author__ = "silvaengine"

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI

from .config import GatewayConfig
from .manifest import load_route_manifest
from .middleware.rate_limit import RateLimitMiddleware
from .router_builder import (
    ModuleSpec,
    build_router_from_manifest,
    validate_manifest,
    resolve_dispatch,
    route_templates_for_auth_bridge,
)
from .setting_builder import build_setting_from_env
from .websocket_manager import ConnectionManager

logger = logging.getLogger(__name__)

# Registry mapping an ``auth_bridge`` label (ModuleSpec.auth_bridge in the
# route manifest) to the middleware that implements it. Resolved through
# resolve_dispatch (the same "package.module:Class" convention used for
# config_class/dispatch/on_startup elsewhere in the manifest) — adding a new
# bridge means registering it here, not adding another branch in
# create_app(). "banyan" is the only one that ships today.
#
# A registered bridge middleware must accept ``(app, route_templates:
# List[List[str]], setting: Dict[str, Any])`` — the common contract for
# "gate a fixed set of path templates with a custom authorizer, using the
# shared gateway setting dict" (see auth.middleware.BanyanAuthorizerBridge).
# ``path_normalizer`` is optional — only bridges whose frontend uses a
# different URL-prefix contract than the gateway's native
# ``/{endpoint_id}/{function}`` need one.
_AUTH_BRIDGES: Dict[str, Dict[str, str]] = {
    "banyan": {
        "middleware": "silvaengine_gateway.auth.middleware:BanyanAuthorizerBridge",
        "path_normalizer": "silvaengine_gateway.middleware.path_normalizer:BanyanPathNormalizer",
    },
}

# Re-exported for backward compatibility: callers (run_daemon, gen_token, tests)
# import these from silvaengine_gateway.app. They now live in dedicated modules.
__all__ = [
    "create_app",
    "create_app_from_env",
    "run_gateway",
    "build_setting_from_env",
    "load_route_manifest",
]


# ---------------------------------------------------------------------------
# Fix editable-install namespace shadowing
# ---------------------------------------------------------------------------
# When running from a project monorepo (cwd = .../silvaengine/), Python's
# PathFinder discovers silvaengine_* directories (project roots without
# __init__.py) and creates namespace packages - overriding the correct
# SourceFileLoader specs from pip's editable finders.  Moving all
# _EditableFinder instances above PathFinder ensures they resolve first.
# ---------------------------------------------------------------------------


def _promote_editable_finders() -> None:
    """Move all _EditableFinder entries above PathFinder in sys.meta_path.

    When running from a monorepo (cwd = .../silvaengine/), PathFinder
    discovers silvaengine_* project-root directories and creates namespace
    packages - shadowing the correct SourceFileLoader specs from pip's
    editable finders.  This fix ensures editable installs resolve first.
    """
    import sys as _sys
    from importlib.machinery import PathFinder as _PathFinder

    meta_path = _sys.meta_path
    # Editable finders are class objects (not instances), so we check
    # f.__name__ rather than type(f).__name__.
    editable = [
        f
        for f in meta_path
        if hasattr(f, "__name__") and f.__name__ == "_EditableFinder"
    ]
    if not editable:
        return

    pf_index = None
    for i, finder in enumerate(meta_path):
        if finder is _PathFinder:
            pf_index = i
            break

    if pf_index is None:
        return

    # Check if any editable finder is already above PathFinder
    editable_indices = [meta_path.index(f) for f in editable]
    if all(idx < pf_index for idx in editable_indices):
        return  # Already in correct order

    # Remove editable finders and re-insert above PathFinder
    for f in editable:
        meta_path.remove(f)
    # PathFinder may have shifted; find its new index
    for i, finder in enumerate(meta_path):
        if finder is _PathFinder:
            pf_index = i
            break
    for f in reversed(editable):
        meta_path.insert(pf_index, f)

    logger.debug(
        f"Promoted {len(editable)} editable finder(s) above PathFinder "
        f"in sys.meta_path"
    )


_promote_editable_finders()


# ---------------------------------------------------------------------------
# Shared-store backend selection (multi-process support)
# ---------------------------------------------------------------------------


def _aws_creds(setting: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "region_name": setting.get("region_name") or os.getenv("region_name"),
        "aws_access_key_id": setting.get("aws_access_key_id")
        or os.getenv("aws_access_key_id"),
        "aws_secret_access_key": setting.get("aws_secret_access_key")
        or os.getenv("aws_secret_access_key"),
    }


def _configure_task_backend(setting: Dict[str, Any], gw_logger: logging.Logger) -> str:
    """Select and install the process-wide task backend. Returns its kind."""
    from .tasks.backend import (
        DEFAULT_TASK_TTL_SECONDS,
        InMemoryTaskBackend,
        make_dynamodb_task_backend,
        set_task_backend,
    )

    kind = str(
        setting.get("task_backend") or os.getenv("GATEWAY_TASK_BACKEND", "memory")
    ).lower()
    # setting dict values are Any; the ``or`` chain keeps a spurious None
    # in the inferred union even though the getenv default makes None
    # unreachable — annotate the intermediates to state that.
    ttl_raw: Any = setting.get("task_ttl") or os.getenv(
        "GATEWAY_TASK_TTL", str(DEFAULT_TASK_TTL_SECONDS)
    )
    ttl = int(ttl_raw)

    if kind == "dynamodb":
        table: Any = setting.get("task_table") or os.getenv(
            "GATEWAY_TASK_TABLE", "silvaengine-gateway-tasks"
        )
        set_task_backend(
            make_dynamodb_task_backend(table, ttl_seconds=ttl, **_aws_creds(setting))
        )
        gw_logger.info(f"Task backend: DynamoDB table '{table}' (ttl={ttl}s)")
    else:
        set_task_backend(InMemoryTaskBackend(ttl_seconds=ttl))
        gw_logger.info(f"Task backend: in-memory (ttl={ttl}s)")
    return kind


def _make_rate_limit_store(setting: Dict[str, Any], gw_logger: logging.Logger):
    """Build the rate-limit store. Returns ``(store, kind)``."""
    from .middleware.rate_limit import (
        InMemoryRateLimitStore,
        make_dynamodb_rate_limit_store,
    )

    kind = str(
        setting.get("rate_limit_backend")
        or os.getenv("GATEWAY_RATE_LIMIT_BACKEND", "memory")
    ).lower()

    if kind == "dynamodb":
        table: Any = setting.get("rate_limit_table") or os.getenv(
            "GATEWAY_RATE_LIMIT_TABLE", "silvaengine-gateway-ratelimit"
        )
        gw_logger.info(f"Rate-limit backend: DynamoDB table '{table}'")
        return make_dynamodb_rate_limit_store(table, **_aws_creds(setting)), kind

    gw_logger.info("Rate-limit backend: in-memory")
    return InMemoryRateLimitStore(), kind


# ---------------------------------------------------------------------------
# Banyan hosting — framework connection pool bootstrap
# ---------------------------------------------------------------------------
# In the Lambda chain, ``silvaengine_base`` attempts pool initialization at
# cold start via its ``PluginInitializer`` (``resources.py
# pre_initialize_plugins``). That path, however, expects plugin entries of
# the shape ``[{"type": ..., "module_name": ...}]`` — the se-configdata
# record's ``plugins`` variable is a *pool bundle*
# (``[{"config": {pool: settings}}]``, verified against the staging record
# via ``scripts/probe_seconfig.py``), so the PluginManager extracts zero
# plugins from it and only logs "Skipping plugin config without 'type'
# field" (non-blocking, by design).
#
# This bootstrap closes the gap on the gateway transport by registering the
# pools directly through the framework's own ``ConnectionPoolManager``:
#
#     extract pools from the record shape → derive each pool's connection
#     type (explicit ``type`` field wins, else a name-prefix map) →
#     ``register_connection_type`` (public API, same call the engines use) →
#     ``create_pools_from_config`` (synchronous; per-pool failures are
#     logged by the framework and do not abort the rest).
#
# It must run BEFORE ``init_module_configs``: every Banyan engine's Config
# skips its own ``postgres_main`` registration when that pool name already
# exists, so pre-created pools win and engines do no duplicate work — the
# exact reuse contract the engines implement against this manager singleton.
#
# Fail-fast: when the plugins config yields pools but none could be created
# (hard configuration errors), ``create_pools_from_config`` raises — the
# startup fails loudly instead of serving traffic with no pools.
#
# No-op when the setting carries no ``plugins`` key (non-Banyan deployments
# keep today's behavior).

# Connection-type derivation: explicit per-pool ``type`` wins; otherwise the
# first matching name prefix decides. Unknown pools are skipped with a
# warning (safe default — an unregistered type would fail every request
# routed through it; better to leave those to their owning engines).
_POOL_TYPE_PREFIXES: Tuple[Tuple[str, str], ...] = (
    ("postgres", "postgresql"),
    ("httpx", "httpx"),
    ("neo4j", "neo4j"),
    ("boto3", "boto3"),
)


def _extract_pools(plugins: Any) -> Dict[str, Dict[str, Any]]:
    """Extract ``{pool_name: config}`` from the record's plugins variable.

    Supports both observed shapes:
    - bundle:  ``[{"config": {pool: {...}}}, ...]`` (staging record / seed)
    - flat:    ``[{pool: {...}}, ...]`` or a bare ``{pool: {...}}`` dict

    A pool entry is a dict carrying ``settings`` (the connections layer's
    per-connection config) and/or an explicit ``type``/``pool`` block.
    """
    entries: List[Any]
    if isinstance(plugins, list):
        entries = plugins
    else:
        entries = [plugins]

    pools: Dict[str, Dict[str, Any]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        bundle = entry.get("config")
        source: Dict[str, Any] = bundle if isinstance(bundle, dict) else entry
        for name, cfg in source.items():
            if not isinstance(cfg, dict):
                continue
            if "settings" in cfg or "type" in cfg or "pool" in cfg:
                pools[str(name)] = cfg
    return pools


def _derive_pool_type(name: str, cfg: Dict[str, Any]) -> str:
    """Derive the connection type for a pool (explicit ``type`` wins)."""
    explicit = cfg.get("type")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip().lower()
    lowered = name.lower()
    for prefix, type_name in _POOL_TYPE_PREFIXES:
        if lowered.startswith(prefix):
            return type_name
    return ""


def _build_managed_httpx_classes(
    connection_cls: Any, pool_cls: Any
) -> Tuple[Any, Any]:
    """Return Banyan HTTPX pool classes that avoid per-acquire network probes.

    ``silvaengine_connections.BaseConnectionPool`` validates every released
    HTTPX client by calling ``is_healthy()``; the stock implementation sends a
    synchronous ``HEAD base_url`` while holding the pool lock. Banyan rewrites
    all httpx base URLs to the gateway loopback, so each cross-engine call
    generated two extra HEAD requests (commonly 401) and could block a whole
    pool for up to the 5s probe timeout while the gateway was busy/restarting.
    The httpx/httpcore transport already owns keepalive and reconnection; the
    managed wrapper therefore reports liveness from local client state only
    and marks the connection as driver-managed so acquire/release skip the
    redundant probe. Non-class test doubles (plain strings in unit tests) are
    returned unchanged.
    """
    if not (isinstance(connection_cls, type) and isinstance(pool_cls, type)):
        return pool_cls, connection_cls

    class BanyanHTTPXConnection(connection_cls):  # type: ignore[misc, valid-type]
        _has_driver_pre_ping = True

        def is_healthy(self) -> bool:
            return bool(
                getattr(self, "_client", None) is not None
                and not getattr(self, "_is_closed", False)
            )

    class BanyanHTTPXConnectionPool(pool_cls):  # type: ignore[misc, valid-type]
        def _create_connection(self) -> Any:
            connection = BanyanHTTPXConnection(self._config)
            connection.connect()
            return connection

    return BanyanHTTPXConnectionPool, BanyanHTTPXConnection


def _register_connection_types(
    mgr: Any, types_needed: List[str], gw_logger: logging.Logger
) -> None:
    """Register the framework's built-in connection types on demand.

    Uses the same public ``register_connection_type`` API the engines use
    (e.g. setting_engine's self-build path), so registration semantics
    cannot drift. Optional drivers are import-guarded exactly like
    ``silvaengine_connections.connections.__init__``.
    """
    classes: Dict[str, Any] = {}
    try:
        from silvaengine_connections.connections.postgresql import (
            PostgreSQLConnection,
            PostgreSQLConnectionPool,
        )

        classes["postgresql"] = (PostgreSQLConnectionPool, PostgreSQLConnection)
    except ImportError:
        gw_logger.warning("Pool bootstrap: postgresql driver not importable")
    try:
        from silvaengine_connections.connections.httpx import (
            HTTPXConnection,
            HTTPXConnectionPool,
        )

        classes["httpx"] = _build_managed_httpx_classes(
            HTTPXConnection, HTTPXConnectionPool
        )
    except ImportError:
        gw_logger.warning("Pool bootstrap: httpx driver not importable")
    try:
        from silvaengine_connections.connections.neo4j import (
            Neo4jConnection,
            Neo4jConnectionPool,
        )

        classes["neo4j"] = (Neo4jConnectionPool, Neo4jConnection)
    except ImportError:
        gw_logger.warning("Pool bootstrap: neo4j driver not importable")
    try:
        from silvaengine_connections.connections.boto3 import (
            Boto3Connection,
            Boto3ConnectionPool,
        )

        classes["boto3"] = (Boto3ConnectionPool, Boto3Connection)
    except ImportError:
        gw_logger.warning("Pool bootstrap: boto3 driver not importable")

    registered = mgr.get_connection_types()
    for type_name in types_needed:
        if type_name in registered:
            continue
        if type_name not in classes:
            continue  # unknown type — extraction already warned per pool
        pool_cls, conn_cls = classes[type_name]
        mgr.register_connection_type(type_name, pool_cls, conn_cls)
        gw_logger.info("Pool bootstrap: registered connection type %r", type_name)


def _bootstrap_framework_pools(
    setting: Dict[str, Any], gw_logger: logging.Logger
) -> bool:
    """Create framework connection pools from ``setting["plugins"]``.

    Args:
        setting: The merged gateway setting dict (se-configdata overlay
            included).
        gw_logger: Gateway logger for pool bootstrap diagnostics.

    Returns:
        True when pools were created, False when there was nothing to do
        (no ``plugins`` key — e.g. non-Banyan deployments).

    Raises:
        Whatever ``create_pools_from_config`` propagates when the plugins
        config yields pools but none could be created — fail fast at
        startup rather than serving requests with missing pools.
    """
    plugins = setting.get("plugins")
    if not plugins:
        gw_logger.debug(
            "Pool bootstrap: no 'plugins' in setting — nothing to do"
        )
        return False

    pools = _extract_pools(plugins)
    if not pools:
        gw_logger.warning(
            "Pool bootstrap: 'plugins' present but no pool entries found "
            "(expected [{config: {pool: {settings: ...}}}])"
        )
        return False

    typed: Dict[str, Dict[str, Any]] = {}
    skipped: List[str] = []
    types_needed: List[str] = []
    for name, cfg in pools.items():
        type_name = _derive_pool_type(name, cfg)
        if not type_name:
            skipped.append(name)
            gw_logger.warning(
                "Pool bootstrap: cannot derive connection type for pool "
                "%r — skipping (add an explicit 'type' field or extend the "
                "prefix map)",
                name,
            )
            continue
        typed[name] = dict(cfg)
        typed[name]["type"] = type_name
        if type_name not in types_needed:
            types_needed.append(type_name)
    if skipped:
        gw_logger.warning("Pool bootstrap: skipped pools: %s", ", ".join(skipped))

    from silvaengine_connections import ConnectionPoolManager

    mgr = ConnectionPoolManager()
    _register_connection_types(mgr, types_needed, gw_logger)

    created = mgr.create_pools_from_config(typed)
    gw_logger.info(
        "Pool bootstrap: framework pools created from 'plugins' setting "
        "(%d/%d pools: %s)",
        len(created),
        len(typed),
        ", ".join(sorted(created)) if created else "none",
    )
    return bool(created)


def _warn_multiprocess_compat(
    setting: Dict[str, Any],
    manifest: List[ModuleSpec],
    task_kind: str,
    rl_kind: str,
    gw_logger: logging.Logger,
) -> None:
    """Warn loudly when in-memory state is used with more than one worker."""
    try:
        workers = int(setting.get("workers") or os.getenv("GATEWAY_WORKERS", "1") or 1)
    except (TypeError, ValueError):
        workers = 1
    if workers <= 1:
        return

    if task_kind != "dynamodb":
        gw_logger.warning(
            "workers=%d but task_backend is in-memory - background task status is "
            "per-process; a poll may hit a different worker than the one that ran "
            "the job. Set GATEWAY_TASK_BACKEND=dynamodb.",
            workers,
        )
    if rl_kind != "dynamodb":
        gw_logger.warning(
            "workers=%d but rate_limit_backend is in-memory - the effective limit "
            "is max_requests*workers. Set GATEWAY_RATE_LIMIT_BACKEND=dynamodb.",
            workers,
        )
    if any(r.handler_type == "sse" for m in manifest for r in m.routes):
        gw_logger.warning(
            "workers=%d with SSE routes - the SSE registry is per-process. Use "
            "sticky sessions so each client's GET stream and POST land on the same "
            "worker; cross-user broadcast across workers needs a pub/sub backplane.",
            workers,
        )
    if any(r.handler_type == "websocket" for m in manifest for r in m.routes):
        gw_logger.warning(
            "workers=%d with WebSocket routes - the ConnectionManager registry is "
            "per-process. A client may connect to worker A, but a sync dispatch "
            "thread on worker B cannot deliver to A's socket. Use a single worker "
            "for WebSocket MVP, or implement a Redis-backed broker for multi-worker.",
            workers,
        )


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------


def create_app(setting: Optional[Dict[str, Any]] = None) -> FastAPI:
    """
    Create and configure the FastAPI gateway application.

    Args:
        setting: Optional dict of settings to initialize GatewayConfig.
                 If not provided, reads from environment variables.

    Returns:
        Configured FastAPI app instance.
    """
    setting = setting or {}

    # Initialize gateway config
    gw_logger = logging.getLogger("silvaengine_gateway")
    GatewayConfig.initialize(gw_logger, setting)

    # auth_provider="module": fail fast on a misconfigured auth_module_dispatch
    # at startup rather than only discovering it on the first /auth/token call.
    # Not hardcoded to any specific engine (see routes/auth.py::
    # _get_module_auth_token) — resolved the same importlib-based way as every
    # other dispatch/config_class/on_startup ref in the route manifest.
    if GatewayConfig.auth_provider == "module":
        try:
            resolve_dispatch(GatewayConfig.auth_module_dispatch)
            gw_logger.info(
                f"auth_provider=module: auth_module_dispatch "
                f"'{GatewayConfig.auth_module_dispatch}' resolved successfully."
            )
        except (ImportError, AttributeError, TypeError) as e:
            gw_logger.warning(
                f"auth_provider=module: auth_module_dispatch "
                f"'{GatewayConfig.auth_module_dispatch}' failed to resolve "
                f"({e}) — /auth/token will 500 until this is fixed."
            )

    # Load route manifest
    manifest = load_route_manifest(GatewayConfig)

    # Banyan: framework connection pools (postgres_main/audit/telemetry,
    # httpx loopback pools, redis, ...) must exist BEFORE engine Configs
    # initialize — each engine reuses a pool when the name already exists
    # instead of building its own. Registered directly through the
    # framework's ConnectionPoolManager public API; no-op without
    # setting["plugins"].
    _bootstrap_framework_pools(setting, gw_logger)

    # Auto-initialize module Config classes declared in manifest
    from .router_builder import init_module_configs

    init_module_configs(manifest, setting)

    # Create the WebSocket ConnectionManager (single-process MVP)
    connection_manager = ConnectionManager()

    # Shared HTTP client for handler_type: "proxy" routes (silvaengine_gateway ->
    # another silvaengine_gateway instance). One pooled client per app process,
    # closed during lifespan shutdown below. Redirects are not followed
    # automatically — a redirect across gateway instances should be explicit,
    # not silently chased.
    proxy_http_client = httpx.AsyncClient(follow_redirects=False)

    # GATEWAY_PROXY_ALLOWLIST is optional: when unset, derive it from the
    # hosts already present in GATEWAY_PROXY_TARGETS so operators don't have
    # to keep two env vars in sync to add a remote gateway. Set it explicitly
    # only to enforce a narrower list than the configured targets.
    proxy_allowlist = [
        h.strip()
        for h in (setting.get("GATEWAY_PROXY_ALLOWLIST") or "").split(",")
        if h.strip()
    ]
    if not proxy_allowlist:
        proxy_targets_setting = setting.get("GATEWAY_PROXY_TARGETS") or {}
        if isinstance(proxy_targets_setting, dict):
            proxy_allowlist = sorted(
                {
                    httpx.URL(base_url).host
                    for base_url in proxy_targets_setting.values()
                    if base_url
                }
            )

    # GraphQL subscriptions (silvaengine_utility WebSocketStreamer) deliver
    # their events through this manager instead of AWS post_to_connection.
    try:
        from silvaengine_utility import streaming as _streaming

        if hasattr(_streaming, "set_local_connection_manager"):
            _streaming.set_local_connection_manager(connection_manager)
            gw_logger.info("Registered ConnectionManager for GraphQL subscriptions")
    except ImportError:
        pass

    # Inject the ConnectionManager into module Config classes that support it
    # (e.g. ai_agent_core_engine.handlers.config:Config.set_connection_manager)
    for mod in manifest:
        if not mod.config_class:
            continue
        try:
            config_cls = resolve_dispatch(mod.config_class)
            if hasattr(config_cls, "set_connection_manager"):
                config_cls.set_connection_manager(connection_manager)
                gw_logger.info(f"Injected ConnectionManager into {mod.name} Config")
        except (ImportError, AttributeError, TypeError):
            pass  # Module does not support connection manager - skip

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        gw_logger.info("Starting SilvaEngine Gateway...")

        # Bind the running event loop to the ConnectionManager
        import asyncio

        connection_manager.set_event_loop(asyncio.get_running_loop())

        # Call module on_startup hooks (e.g. scheduler start)
        for mod in manifest:
            if mod.on_startup:
                try:
                    startup_fn = resolve_dispatch(mod.on_startup)
                    if asyncio.iscoroutinefunction(startup_fn):
                        await startup_fn()
                    else:
                        startup_fn()
                    gw_logger.info(f"Module '{mod.name}' startup hook completed")
                except Exception as e:
                    gw_logger.warning(f"Module '{mod.name}' startup hook failed: {e}")

        yield
        gw_logger.info("Shutting down SilvaEngine Gateway...")

        # Close active WebSocket connections
        await connection_manager.shutdown()

        # Close the shared proxy HTTP client
        await proxy_http_client.aclose()

        # Cleanup Cognito HTTP client if needed
        if GatewayConfig.auth_provider == "cognito":
            try:
                from .auth.jwt_cognito import cleanup_http_client

                await cleanup_http_client()
            except Exception:
                pass

        # Call module on_shutdown hooks (e.g. SSEManager cleanup)
        for mod in manifest:
            if mod.on_shutdown:
                try:
                    shutdown_fn = resolve_dispatch(mod.on_shutdown)

                    if asyncio.iscoroutinefunction(shutdown_fn):
                        await shutdown_fn()
                    else:
                        shutdown_fn()
                    gw_logger.info(f"Module '{mod.name}' shutdown hook completed")
                except Exception as e:
                    gw_logger.warning(f"Module '{mod.name}' shutdown hook failed: {e}")

        # Close framework pools last (after module shutdown hooks may still
        # need them) so an image update/restart does not leave pooled clients
        # and their sockets dangling until the process is killed.
        try:
            from silvaengine_connections import ConnectionPoolManager

            ConnectionPoolManager().shutdown_all()
        except Exception as e:
            gw_logger.warning(f"Framework pools shutdown skipped: {e}")

    app = FastAPI(
        title="SilvaEngine Gateway",
        description="FastAPI gateway with auth, module routing, and dispatch",
        lifespan=lifespan,
    )

    # NOTE: CORS is added LAST (below), after rate-limit and auth, so it is the
    # OUTERMOST middleware. Starlette runs the last-added middleware first, so
    # this lets CORS answer preflight OPTIONS (which carry no Authorization
    # header) and stamp Access-Control-* headers onto every response — including
    # auth 401s — instead of the auth middleware rejecting the preflight first.

    # Task + rate-limit backends (shared stores when configured for multi-process)
    task_kind = _configure_task_backend(setting, gw_logger)
    rate_limit_store, rl_kind = _make_rate_limit_store(setting, gw_logger)
    _warn_multiprocess_compat(setting, manifest, task_kind, rl_kind, gw_logger)

    # Rate limiting (global)
    rate_limit = setting.get("rate_limit") or int(os.environ.get("GATEWAY_RATE_LIMIT", "100"))
    rate_window = setting.get("rate_limit_window") or int(os.environ.get("GATEWAY_RATE_WINDOW", "60"))
    rate_exempt_loopback = setting.get("rate_limit_exempt_loopback")
    if rate_exempt_loopback is None:
        rate_exempt_loopback = os.environ.get(
            "GATEWAY_RATE_LIMIT_EXEMPT_LOOPBACK", "true"
        ).strip().lower() not in ("0", "false", "no")
    rate_limit_authenticated = setting.get("rate_limit_authenticated") or int(
        os.environ.get("GATEWAY_RATE_LIMIT_AUTHENTICATED", "600")
    )
    app.add_middleware(
        RateLimitMiddleware,
        max_requests=rate_limit,
        window_seconds=rate_window,
        store=rate_limit_store,
        exempt_loopback=bool(rate_exempt_loopback),
        authenticated_max_requests=int(rate_limit_authenticated),
    )

    # Auth middleware.
    # Public paths: /, /favicon.ico, /health, /auth, plus the A2A Agent Card
    # discovery endpoint (/{endpoint_id}/.well-known/agent-card.json), which
    # the A2A spec requires to be reachable WITHOUT authentication so clients
    # can discover agents. The middleware matches public paths by
    # exact/segment prefix; the agent card path is matched by suffix below.
    from .auth.middleware import FlexJWTMiddleware

    app.add_middleware(
        FlexJWTMiddleware,
        public_paths=["/", "/favicon.ico", "/health", "/auth"],
        public_suffixes=["/.well-known/agent-card.json"],
    )

    # Auth bridges: an optional authorizer bridge (+ matching path
    # normalizer) per distinct ``auth_bridge`` label used in the manifest —
    # resolved via _AUTH_BRIDGES above, not hardcoded by name here. Added
    # after FlexJWT, so at RUNTIME each wraps it:
    #   CORS → Normalizer → Bridge → FlexJWT → RateLimit → routes
    # A bridge must sit OUTSIDE FlexJWT: its own tokens are verified by its
    # own authorizer, whose marker lets FlexJWT hand off instead of
    # re-rejecting. Selected PER MODULE (ModuleSpec.auth_bridge), not per
    # tenant — a module with auth_bridge: "banyan" gets real PermAuthorizer
    # checking regardless of which endpoint_id/tenant appears in the URL.
    # Mounted only for labels at least one module actually uses —
    # deployments with none see zero change. endpoint_id/part_id are never
    # passed in as fixed values; each bridge reads them per-request from the
    # proxy event's own path/Part-Id header.
    for bridge_name in {mod.auth_bridge for mod in manifest if mod.auth_bridge}:
        bridge_cfg = _AUTH_BRIDGES.get(bridge_name)
        if not bridge_cfg:
            gw_logger.warning(
                f"auth_bridge '{bridge_name}' has no registered middleware "
                f"(see app.py::_AUTH_BRIDGES) — its modules get no auth "
                f"beyond FlexJWT."
            )
            continue

        templates = route_templates_for_auth_bridge(manifest, bridge_name)
        if not templates:
            continue

        bridge_cls = resolve_dispatch(bridge_cfg["middleware"])
        app.add_middleware(bridge_cls, route_templates=templates, setting=setting)

        if bridge_cfg.get("path_normalizer"):
            normalizer_cls = resolve_dispatch(bridge_cfg["path_normalizer"])
            app.add_middleware(
                normalizer_cls,
                stage=os.getenv("ADAPTER_STAGE", "beta"),
                area=os.getenv("ADAPTER_AREA", "core"),
            )

    # CORS — added LAST so it is the OUTERMOST middleware (see note above).
    from fastapi.middleware.cors import CORSMiddleware

    # A wildcard origin and credentialed requests are mutually exclusive per the
    # CORS spec - browsers reject "Access-Control-Allow-Origin: *" alongside
    # credentials, and Starlette will not echo the wildcard in that case. Read an
    # explicit allowlist from GATEWAY_CORS_ORIGINS (comma-separated) to enable
    # credentials; otherwise fall back to a wildcard with credentials disabled.
    cors_env = os.environ.get("GATEWAY_CORS_ORIGINS", "").strip()
    if cors_env and cors_env != "*":
        allow_origins = [o.strip() for o in cors_env.split(",") if o.strip()]
        allow_credentials = True
    else:
        allow_origins = ["*"]
        allow_credentials = False

    app.add_middleware(
        CORSMiddleware,
        allow_origins=allow_origins,
        allow_credentials=allow_credentials,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Auth routes
    from .routes.auth import router as auth_router

    app.include_router(auth_router)

    # Health routes
    from .routes.health import router as health_router

    app.include_router(health_router)

    # Register domain exception handlers from manifest modules
    from fastapi.responses import JSONResponse

    for mod in manifest:
        for exc_spec in mod.exception_handlers:
            try:
                # The resolved reference is an exception CLASS (a type),
                # not a callable — annotate as Any for the registration
                # below.
                exc_cls: Any = resolve_dispatch(exc_spec["exception_class"])
                status_code = exc_spec.get("status_code", 500)

                # Closure captures status_code; FastAPI calls handler(request, exc)
                async def _domain_exc_handler(request, exc, _status_code=status_code):
                    msg = getattr(exc, "message", str(exc))
                    return JSONResponse(
                        status_code=_status_code, content={"detail": msg}
                    )

                app.add_exception_handler(exc_cls, _domain_exc_handler)
                gw_logger.info(
                    f"Registered exception handler: {exc_cls.__name__} -> {status_code}"
                )
            except (ImportError, AttributeError, TypeError) as e:
                gw_logger.warning(
                    f"Module '{mod.name}': exception_class "
                    f"'{exc_spec.get('exception_class')}' could not be resolved - "
                    f"skipping: {e}"
                )

    # Validate and build dynamic routes from manifest (already loaded above)
    warnings = validate_manifest(manifest)
    for w in warnings:
        gw_logger.warning(f"Route manifest warning: {w}")

    # Build dynamic routes from manifest
    from .auth.middleware import get_current_user

    router = build_router_from_manifest(
        manifest,
        config=GatewayConfig,
        auth_dependency=get_current_user,
        connection_manager=connection_manager,
        auth_provider=GatewayConfig.auth_provider,
        http_client=proxy_http_client,
        proxy_allowlist=proxy_allowlist,
        setting=setting,
    )
    app.include_router(router)

    return app


def create_app_from_env() -> FastAPI:
    """App factory for uvicorn import-string / multi-worker launches.

    Uvicorn spawns each worker as a fresh process and re-imports the app, so the
    app must be built from environment, not passed as an object.
    """
    from dotenv import load_dotenv

    load_dotenv()

    # Match run_gateway (__main__ entry): configure INFO-level logging on the
    # root logger. Without this, uvicorn --factory leaves the root logger at
    # WARNING and every gateway-module INFO line (se-configdata overlay, pool
    # bootstrap, route registration, …) is silently swallowed — the container
    # looks healthy but the deploy-time verification log markers never appear.
    # basicConfig is a no-op when a root handler already exists (e.g. tests or
    # future uvicorn --log-config setups), so this cannot double-configure.
    logging.basicConfig(
        stream=__import__("sys").stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    return create_app(build_setting_from_env())


def run_gateway() -> None:
    """Run the gateway as a daemon process (entry point for __main__)."""
    import uvicorn
    from dotenv import load_dotenv

    load_dotenv()

    logging.basicConfig(
        stream=__import__("sys").stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    host = os.getenv("GATEWAY_HOST", "0.0.0.0")
    port = int(os.getenv("GATEWAY_PORT", "8000"))
    try:
        workers = int(os.getenv("GATEWAY_WORKERS", "1"))
    except (TypeError, ValueError):
        workers = 1

    if workers > 1:
        # Multi-worker requires an import string + factory so uvicorn can build
        # the app inside each spawned worker process.
        uvicorn.run(
            "silvaengine_gateway.app:create_app_from_env",
            factory=True,
            host=host,
            port=port,
            workers=workers,
        )
    else:
        app = create_app(build_setting_from_env())
        uvicorn.run(app, host=host, port=port)
