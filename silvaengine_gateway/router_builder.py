# -*- coding: utf-8 -*-
"""
Dynamic router builder from route manifest.

Validates module specifications, resolves dispatch targets via importlib,
and generates FastAPI APIRouter routes at startup.

The builder auto-wraps each dispatch function with gateway cross-cutting
concerns: partition key extraction, user context injection, and background
task submission. No adapter layer is needed — routes.yaml points directly
at core dispatch functions (e.g. knowledge_graph_engine.main:dispatch_graphql).
"""

from __future__ import print_function

__author__ = "silvaengine"

import asyncio
import importlib
import json
import logging
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Union

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field, model_validator

from .tasks.backend import generate_task_id, get_task_backend

logger = logging.getLogger(__name__)

# Shared thread pool for sync dispatch execution
_executor = ThreadPoolExecutor(
    max_workers=int(__import__("os").environ.get("GATEWAY_DISPATCH_WORKERS", "32")),
    thread_name_prefix="gw-dispatch",
)

# ---------------------------------------------------------------------------
# Pydantic models for manifest validation
# ---------------------------------------------------------------------------


class RouteSpec(BaseModel):
    """A single route within a module."""

    path: str
    handler_type: str = (
        "graphql"  # "graphql" | "rest" | "background" | "task_status" | "sse" | "websocket" | "proxy"
    )
    dispatch: Optional[str] = None  # "knowledge_graph_engine.main:dispatch_graphql"
    methods: List[str] = Field(default_factory=lambda: ["POST"])
    auth: bool = True
    name: Optional[str] = None

    # WebSocket only: dispatch used to answer a "ping" message by invoking the
    # module's GraphQL ping (e.g. "ai_agent_core_engine.main:dispatch_graphql").
    # When set, the gateway runs `{ ping }` through it and returns the result;
    # when unset, ping is answered with a lightweight gateway-level pong.
    ping_dispatch: Optional[str] = None

    # WebSocket only: handshake auth for this route. ``auth_provider``
    # overrides the gateway default ("local" | "cognito" | "authorizer");
    # ``authorizer`` holds options for the "authorizer" provider
    # (class / method / partition_claim / admin_claim), each falling back to
    # the ws_* gateway settings — see auth/websocket.py.
    auth_provider: Optional[str] = None
    authorizer: Optional[Dict[str, Any]] = None

    @model_validator(mode="after")
    def _check_dispatch_required(self) -> "RouteSpec":
        # WebSocket routes may omit dispatch (the handler manages its own loop).
        # task_status and sse routes also don't need dispatch.
        if (
            self.handler_type
            in ("graphql", "rest", "background")
            and not self.dispatch
        ):
            raise ValueError(
                f"Route '{self.path}' with handler_type='{self.handler_type}' "
                f"requires a 'dispatch' field"
            )
        return self


class ModuleSpec(BaseModel):
    """A module registered in the route manifest."""

    name: str
    package: str  # e.g. "knowledge_graph_engine"
    transport: str = "graphql"  # "graphql" | "rest" | "hybrid"

    auth_bridge: Optional[str] = None
    # Selects the AUTH MECHANISM for every route in this module, regardless
    # of which tenant/endpoint_id appears in the URL — not tied to any one
    # bridge implementation: the value is a label (e.g. "banyan") that
    # app.py::_AUTH_BRIDGES maps to a concrete middleware class (resolved
    # via resolve_dispatch, same "package.module:Class" convention as
    # config_class/on_startup/etc.). route_templates_for_auth_bridge() below
    # only extracts the path templates for a given label — the label→class
    # mapping itself lives in app.py, not here. Unset (default) leaves the
    # module on the gateway's own lighter FlexJWTMiddleware (signature-only,
    # no DB role lookup). Currently only "banyan" is registered (→
    # BanyanAuthorizerBridge, real perm_engine.PermAuthorizer — Postgres-
    # backed role lookup per request), but neither this field nor the
    # registry hardcode that. Orthogonal to RouteSpec.auth, which only
    # toggles whether FastAPI attaches Depends(get_current_user) to a
    # route — it doesn't select which middleware authenticates it.

    routes: List[RouteSpec] = Field(default_factory=list)
    config: Dict[str, Any] = Field(default_factory=dict)
    invoker_class_name: Optional[str] = None
    # Concrete class name used in generated functs_on_local entries.

    # Module Config auto-initialization
    config_class: Optional[str] = None
    # "package.module:ClassName" — resolved via importlib at startup
    # e.g. "knowledge_graph_engine.handlers.config:Config"

    config_init_style: str = "dict"
    # "dict"   → Config.initialize(logger, setting)     (KGE pattern)
    # "kwargs" → Config.initialize(logger, **setting)     (rfq_engine pattern)

    config_exclude_keys: List[str] = Field(
        default_factory=lambda: [
            # Gateway-only keys never passed to module configs
            "auth_provider",
            "ws_authorizer",
            "ws_authorizer_method",
            "ws_partition_claim",
            "ws_admin_claim",
            "jwt_secret_key",
            "jwt_algorithm",
            "access_token_exp",
            "admin_username",
            "admin_password",
            "admin_static_token",
            "cognito_user_pool_id",
            "cognito_app_client_id",
            "cognito_app_secret",
            "cognito_jwks_url",
            "jwks_cache_ttl",
            "local_user_file",
            "host",
            "port",
            "workers",
            "routes_config_path",
            "task_backend",
            "task_table",
            "task_ttl",
            "rate_limit_backend",
            "rate_limit_table",
        ]
    )

    config_overrides: Dict[str, Any] = Field(default_factory=dict)
    # Per-module setting overrides applied after exclude filtering.
    # e.g. {"pg_table_prefix": "rfq_"} to give rfq_engine a different
    # table prefix than the global PG_TABLE_PREFIX.

    # Lifecycle hooks — "package.module:function" resolved via importlib
    on_startup: Optional[str] = None
    # Called after Config.initialize(); receives (logger, setting) dict-style.
    on_shutdown: Optional[str] = None
    # Called during FastAPI lifespan shutdown; async or sync, receives no args.

    # Exception handlers — "package.module:ExceptionClass" resolved via importlib
    # Maps domain exception classes to HTTP status codes.
    # The gateway registers FastAPI exception handlers at startup.
    exception_handlers: List[Dict[str, Any]] = Field(default_factory=list)
    # Example:
    #   - exception_class: "mcp_daemon_engine.utils.exceptions:AuthenticationError"
    #     status_code: 401
    #   - exception_class: "mcp_daemon_engine.utils.exceptions:InvalidRequestError"
    #     status_code: 400

    # SSE manager — "package.module:sse_manager_instance" resolved via importlib
    # Used by handler_type: "sse" routes to connect/disconnect clients.
    # If not specified, SSE routes will use a built-in in-memory manager.
    sse_manager: Optional[str] = None
    # e.g. "mcp_daemon_engine.handlers.sse_manager:sse_manager"

    # Reverse-proxy targets — used by handler_type: "proxy" routes to forward
    # a request to another SilvaEngine Gateway instance instead of dispatching
    # in-process. Keyed by the route's {target_id} path parameter, values are
    # base URLs. Two forms:
    #   - a single "{setting:KEY}" string pointing at one setting that holds
    #     the whole target_id -> base_url map (recommended — see
    #     GATEWAY_PROXY_TARGETS in settings.yaml, `type: json`). Adding or
    #     removing a remote gateway is then a one-line env var change, no
    #     YAML/code changes.
    #   - a literal dict, optionally with per-value "{setting:KEY}"
    #     indirection — kept for tests / small static deployments.
    proxy_targets: Union[Dict[str, str], str] = Field(default_factory=dict)

    # Per-module proxy request timeout in seconds. A literal number or a
    # "{setting:KEY}" indirection (e.g. "{setting:GATEWAY_PROXY_TIMEOUT}").
    proxy_timeout: Any = 30.0


# ---------------------------------------------------------------------------
# Dispatch resolution
# ---------------------------------------------------------------------------


def _resolve_ref(ref_path: str, *, require_callable: bool = True) -> Any:
    """Resolve a dotted path to a module attribute.

    Format: ``"package.module:function"`` or ``"package.module.function"``.

    When *require_callable* is True (default) the resolved object must be
    callable — used for dispatch functions.  When False, any object is
    accepted — used for SSE manager *instances* which are not callable.
    """
    if ":" in ref_path:
        module_path, attr_name = ref_path.rsplit(":", 1)
    else:
        module_path, attr_name = ref_path.rsplit(".", 1)

    try:
        module = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(
            f"Cannot import module '{module_path}' for '{ref_path}': {e}"
        ) from e

    obj = getattr(module, attr_name, None)
    if obj is None:
        raise AttributeError(
            f"Module '{module_path}' has no attribute '{attr_name}' (from '{ref_path}')"
        )

    if require_callable and not callable(obj):
        raise TypeError(
            f"Ref '{ref_path}' resolved to {type(obj).__name__}, expected callable"
        )

    return obj


def resolve_dispatch(dispatch_path: str) -> Callable:
    """
    Resolve a dotted dispatch path to a callable.
    Format: "package.module:function" or "package.module.function"

    Examples:
        "knowledge_graph_engine.main:dispatch_graphql"
        "knowledge_graph_engine.handlers.extraction.handler:dispatch_extract"
    """
    return _resolve_ref(dispatch_path, require_callable=True)


def _resolve_setting_ref(value: Any, setting: Dict[str, Any]) -> Any:
    """Resolve a ``"{setting:KEY}"`` indirection against *setting*.

    A plain (non ``"{setting:...}"``) value is returned unchanged. A
    ``"{setting:KEY}"`` reference resolves to ``setting.get(KEY)``, which is
    ``None`` if that key was never set (no env var and no ``default:`` in
    settings.yaml). Shared by ``config_overrides`` and ``proxy_targets``
    resolution so both use identical indirection semantics.

    Dicts and lists are resolved recursively, so an override can assemble a
    nested setting a module expects from flat keys, e.g.
    ``neo4j: {uri: "{setting:neo4j_uri}", ...}``.
    """
    if isinstance(value, str) and value.startswith("{setting:") and value.endswith("}"):
        ref_key = value[len("{setting:"):-1]
        return setting.get(ref_key)
    if isinstance(value, dict):
        return {k: _resolve_setting_ref(v, setting) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_setting_ref(v, setting) for v in value]
    return value


def _resolve_timeout(value: Any, setting: Dict[str, Any], default: float = 30.0) -> float:
    """Resolve a proxy_timeout value (literal or ``"{setting:KEY}"``) to a float."""
    resolved = _resolve_setting_ref(value, setting)
    try:
        return float(resolved)
    except (TypeError, ValueError):
        return default


def route_templates_for_auth_bridge(
    manifest: List[ModuleSpec], bridge: str
) -> List[List[str]]:
    """Path-template segments for every route whose module opted into the
    given ``auth_bridge`` label (e.g. ``"banyan"``), for a bridge
    middleware's own lightweight per-request path matching (such middleware
    runs before FastAPI's own router resolves a match, so it can't rely on
    normal route resolution).

    Each ``route.path`` (e.g. ``"/{endpoint_id}/capability_engine_graphql"``)
    is split on ``"/"``; the result is a list of segment-lists where any
    ``"{...}"`` segment (``{endpoint_id}``, ``{task_id}``, ...) is a
    wildcard — matched positionally, never compared literally, so
    endpoint_id/part_id are read from the actual request (path/``Part-Id``
    header) at auth time, never baked in as a fixed constructor value.
    """
    return [
        [seg for seg in route.path.split("/") if seg]
        for mod in manifest
        if mod.auth_bridge == bridge
        for route in mod.routes
    ]


def validate_manifest(modules: List[ModuleSpec]) -> List[str]:
    """
    Validate the route manifest for common issues.
    Returns a list of warning strings (empty if valid).

    Checks:
    - Duplicate route paths
    - Invalid transport values
    - Unresolvable dispatch paths (logs warnings, doesn't fail)
    """
    warnings: list = []
    seen_paths: set = set()

    for module in modules:
        if module.transport not in ("graphql", "rest", "hybrid"):
            warnings.append(
                f"Module '{module.name}' has invalid transport '{module.transport}' "
                f"(expected: graphql, rest, hybrid)"
            )

        for route in module.routes:
            route_key = (route.path, tuple(sorted(route.methods)))
            if route_key in seen_paths:
                warnings.append(
                    f"Duplicate route path/methods '{route.path}' {route.methods} in module '{module.name}'"
                )
            seen_paths.add(route_key)

            if route.handler_type == "proxy" and not module.proxy_targets:
                warnings.append(
                    f"Module '{module.name}' route '{route.path}': "
                    f"handler_type='proxy' but module has no proxy_targets configured"
                )

            # Try to resolve the dispatch — log a warning if it fails
            # (websocket routes may omit dispatch)
            if route.dispatch and route.handler_type != "websocket":
                try:
                    resolve_dispatch(route.dispatch)
                except (ImportError, AttributeError, TypeError) as e:
                    warnings.append(
                        f"Module '{module.name}' route '{route.path}': "
                        f"dispatch '{route.dispatch}' cannot be resolved: {e}"
                    )

    return warnings


# ---------------------------------------------------------------------------
# Partition key extraction from request headers
# ---------------------------------------------------------------------------


#: Deployment default partition (the setting's ``part_id``, e.g. Banyan's
#: se-configdata record). Set by :func:`build_router_from_manifest`.
_DEFAULT_PART_ID: Optional[str] = None


def _claims_tenant_id(request: Request) -> Optional[str]:
    """``tenant_id`` of the authenticated caller, if the auth layer set one."""
    user = getattr(request.state, "user", None)
    if isinstance(user, dict):
        tenant_id = user.get("tenant_id")
        return str(tenant_id) if tenant_id else None
    return None


def _require_partition_allowed(request: Request, part_id: str) -> None:
    """Refuse a partition other than the authenticated caller's own tenant.

    HTTP counterpart of the partition binding in ``auth/websocket.py``:

    - token with a ``tenant_id`` claim: only that partition, else 403;
    - ``is_admin`` caller: any partition. Only the boolean ``True`` set in the
      verified claims counts — role names are not consulted, because a tenant
      can have its own role called "admin";
    - token without the claim (local admin, users-file, Cognito): there is
      nothing to compare, so the requested partition is kept.
    """
    claimed = _claims_tenant_id(request)
    if not claimed or part_id == claimed:
        return
    if request.state.user.get("is_admin") is True:
        return
    logger.warning(
        "Partition refused: Part-Id does not match the token's tenant_id claim "
        "(path=%s)",
        request.url.path,
    )
    raise HTTPException(status_code=403, detail="Partition not allowed")


def _extract_partition_key(request: Request) -> tuple:
    """Extract partition_key from the endpoint path and the Part-Id header.

    Returns (partition_key, endpoint_id, part_id). ``endpoint_id`` comes from the
    URL path; ``part_id`` is supplied by the ``Part-Id`` header (the ``part_id``
    path parameter remains a legacy fallback for any older route templates).

    When the request names no partition, it falls back to:

    1. the authenticated caller's ``tenant_id`` claim (set on
       ``request.state.user`` by the auth bridge) — Banyan uses the tenant as
       the partition, so engine-to-engine loopback calls, which authenticate
       with a service token carrying the tenant but send no ``Part-Id``,
       land in the caller's tenant;
    2. the deployment's configured ``part_id`` (setting) for callers without a
       tenant (e.g. platform admins) — the same fallback the engines apply
       (``params.get("part_id", setting["part_id"])``).

    With neither available the request is still rejected with 400. A partition
    the caller's token does not allow is rejected with 403 (see
    :func:`_require_partition_allowed`).
    """
    endpoint_id = request.path_params.get("endpoint_id", "")
    part_id = (
        request.headers.get("Part-Id")
        or request.headers.get("Part-ID")
        # Banyan frontend convention (underscore). Header matching is
        # case-insensitive, but hyphen vs underscore are distinct names.
        or request.headers.get("part_id")
        or request.path_params.get("part_id")
        or _claims_tenant_id(request)
        or _DEFAULT_PART_ID
    )

    if not part_id:
        raise HTTPException(
            status_code=400,
            detail="Part-Id header is required to construct partition_key",
        )
    _require_partition_allowed(request, part_id)
    partition_key = f"{endpoint_id}#{part_id}"
    return partition_key, endpoint_id, part_id


def _inject_user_claims(params: Dict[str, Any], user: Any) -> None:
    """Promote authenticated claims to top-level context keys (Lambda parity).

    The Lambda chain's framework ``_get_metadata`` lifts user_id / is_admin /
    roles / tenant_id / merchant_id from ``requestContext.authorizer`` into
    the same top-level context keys the resolvers read
    (``info.context["user_id"]`` ...). The BanyanAuthorizerBridge stores the
    authorizer's claims dict on ``request.state.user``; promoting them here
    reproduces the chain without touching the framework.

    Anti-spoofing: auth-injected values OVERWRITE client-supplied body
    context values — Graphql.execute merges ``params["context"]`` last
    (highest priority), so a caller cannot forge ``user_id`` / ``is_admin``
    by embedding them in the request body.
    """
    if not isinstance(user, dict):
        # Legacy verbatim behaviour for unexpected user shapes.
        params.setdefault("context", {})["user"] = user
        return
    context = params.setdefault("context", {})
    context["user"] = user
    context.pop("user_id", None)
    context.pop("sub", None)
    for key in ("user_id", "is_admin", "roles", "tenant_id", "merchant_id"):
        if user.get(key) is not None:
            context[key] = user[key]


def _dispatch_label(params: Dict[str, Any]) -> str:
    """Human-readable summary of a dispatch payload for request logging.

    Surfaces the MCP JSON-RPC method (and tool name for ``tools/call``) so MCP
    activity is visible in the gateway log; falls back to a GraphQL hint.
    """
    method = params.get("method")
    if method:
        if method == "tools/call":
            name = (params.get("params") or {}).get("name")
            return f"jsonrpc:tools/call tool={name}" if name else "jsonrpc:tools/call"
        return f"jsonrpc:{method}"
    if params.get("query"):
        return "graphql"
    return ""


# ---------------------------------------------------------------------------
# Route handler factories
# ---------------------------------------------------------------------------


def _make_sync_handler(dispatch_fn: Callable) -> Callable:
    """Create an async route handler that runs dispatch_fn in a thread pool.

    The handler:
    1. Reads JSON body from request
    2. Extracts partition_key from path params + Part-Id header
    3. Injects context (partition_key, part_id, user) into params
    4. Runs dispatch_fn(**params) in thread pool
    5. Returns the result
    """

    async def handler(request: Request) -> Union[Dict[str, Any], JSONResponse]:
        # Safely read JSON body — GET/DELETE requests may have no body
        try:
            params = await request.json()
        except Exception:
            params = {}

        if not isinstance(params, dict):
            params = {}

        partition_key, endpoint_id, part_id = _extract_partition_key(request)

        # Build params dict
        if not params.get("context"):
            params["context"] = {}
        params["context"]["partition_key"] = partition_key
        params["context"]["part_id"] = part_id
        params["partition_key"] = partition_key
        params["endpoint_id"] = endpoint_id
        params["part_id"] = part_id

        # Inject authenticated user (+ authorizer claims, Lambda parity)
        user = getattr(request.state, "user", None)
        if user:
            _inject_user_claims(params, user)

        # Forward request headers so a dispatch can read transport-level
        # metadata that has no place in the payload — an Idempotency-Key is
        # request identity, not data, and a caller that re-serializes its body
        # on retry must still be recognized as retrying. Keys are lowercased
        # because HTTP header names are case-insensitive and clients differ.
        params["headers"] = {k.lower(): v for k, v in request.headers.items()}

        # Execute dispatch in thread pool (sync dispatch functions)
        label = _dispatch_label(params)
        logger.info(
            ">> %s %s [%s%s]",
            request.method,
            request.url.path,
            dispatch_fn.__name__,
            f" {label}" if label else "",
        )
        started = time.perf_counter()
        loop = asyncio.get_running_loop()
        try:
            response = await loop.run_in_executor(
                _executor,
                lambda: dispatch_fn(**params),
            )
        except HTTPException:
            raise
        except Exception:
            logger.error(
                f"Dispatch error [{dispatch_fn.__name__}]: {traceback.format_exc()}"
            )
            raise

        logger.info(
            "<< %s %s [%s%s] %.0f ms",
            request.method,
            request.url.path,
            dispatch_fn.__name__,
            f" {label}" if label else "",
            (time.perf_counter() - started) * 1000,
        )

        # Normalize response — KGE returns {"body": json_string} or a dict
        try:
            body = (
                response.get("body", response)
                if isinstance(response, dict)
                else response
            )
            result = json.loads(body) if isinstance(body, str) else body
        except (json.JSONDecodeError, TypeError):
            result = response

        # Honour an explicit status code when a dispatch returns the Lambda-proxy
        # envelope {"statusCode": int, "body": ...}. Without this the envelope's
        # body was returned with a blanket 200, so a dispatch could not express
        # 202 Accepted, 404, or 409 — statuses whose whole purpose is to be
        # machine-readable by the caller.
        #
        # Narrow on purpose: it triggers only when both keys are present and
        # statusCode is an int, so a payload that merely happens to contain a
        # "body" key (KGE) keeps its current behaviour.
        if (
            isinstance(response, dict)
            and "body" in response
            and isinstance(response.get("statusCode"), int)
        ):
            return JSONResponse(status_code=response["statusCode"], content=result)

        return result

    return handler


def _make_background_handler(dispatch_fn: Callable) -> Callable:
    """Create an async route handler that submits dispatch_fn as a background task.

    Returns immediately with a task_id. Client polls for status.
    """

    async def handler(request: Request) -> Dict[str, Any]:
        # Safely read JSON body — may be empty for some request types
        try:
            params = await request.json()
        except Exception:
            params = {}

        if not isinstance(params, dict):
            params = {}

        partition_key, endpoint_id, part_id = _extract_partition_key(request)

        if not params.get("context"):
            params["context"] = {}
        params["context"]["partition_key"] = partition_key
        params["context"]["part_id"] = part_id
        params["partition_key"] = partition_key
        params["endpoint_id"] = endpoint_id
        params["part_id"] = part_id

        user = getattr(request.state, "user", None)
        if user:
            _inject_user_claims(params, user)

        params["headers"] = {k.lower(): v for k, v in request.headers.items()}

        task_id = generate_task_id()
        task_backend = get_task_backend()
        task_backend.create(
            task_id,
            {
                "partition_key": partition_key,
                "document_external_id": params.get("document_external_id"),
            },
        )

        label = _dispatch_label(params)
        logger.info(
            ">> %s %s [%s%s] background task=%s",
            request.method,
            request.url.path,
            dispatch_fn.__name__,
            f" {label}" if label else "",
            task_id,
        )

        loop = asyncio.get_running_loop()
        loop.run_in_executor(
            _executor,
            _run_background_dispatch,
            task_id,
            dispatch_fn,
            params,
        )

        return {
            "task_id": task_id,
            "status": "pending",
            "message": f"Job submitted. Poll GET /{endpoint_id}/extract/status/{task_id} (with Part-Id header) for status.",
        }

    return handler


def _run_background_dispatch(
    task_id: str, dispatch_fn: Callable, params: Dict[str, Any]
) -> None:
    """Execute a dispatch function in background and update task state."""
    task_backend = get_task_backend()
    try:
        task_backend.update(task_id, "running")
        result = dispatch_fn(**params)
        task_backend.update(task_id, "completed", result=result)
        logger.info(f"Background task {task_id} completed via {dispatch_fn.__name__}")
    except Exception as e:
        task_backend.update(task_id, "failed", error=str(e))
        logger.error(f"Background task {task_id} failed: {traceback.format_exc()}")


def _make_task_status_handler() -> Callable:
    """Create a handler that returns the status of a background task."""

    async def handler(task_id: str) -> Dict[str, Any]:
        task_backend = get_task_backend()
        task = task_backend.get(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"Task {task_id} not found")

        response = {
            "task_id": task_id,
            "status": task["status"],
            "partition_key": task.get("partition_key"),
            "document_external_id": task.get("document_external_id"),
        }

        if task["status"] == "completed":
            response["result"] = task.get("result")
            task_backend.delete(task_id)
        elif task["status"] == "failed":
            response["error"] = task.get("error")
            task_backend.delete(task_id)
        elif task["status"] == "pending":
            import time

            elapsed = time.time() - task.get("created_at", time.time())
            response["elapsed_seconds"] = round(elapsed, 1)

        return response

    return handler


def _make_sse_handler(sse_manager_ref: Optional[str] = None) -> Callable:
    """Create a GET endpoint that returns an SSE StreamingResponse.

    The handler connects the client to an SSEManager queue and streams
    events (messages + heartbeats) until the client disconnects.
    SSE is unidirectional (server → client). Clients send messages
    via a separate POST endpoint (handler_type: rest, dispatch: ...sse_message).

    Replay cursor: every message that carries a daemon SSEManager message
    id is framed with an SSE ``id:`` line, so a client can reconnect with
    ``Last-Event-ID`` and have the gateway ask the manager for the messages
    after that cursor. The ``connected`` and ``heartbeat`` frames carry no
    ``id:`` line — they are not replayable messages and must not advance the
    client's cursor.

    Args:
        sse_manager_ref: Dotted path to the SSE manager instance
            (e.g. "mcp_daemon_engine.handlers.sse_manager:sse_manager").
            If None, raises 503 when an SSE route is hit.
    """
    # Resolve the SSE manager at handler-creation time, not per-request
    _sse_manager = None
    if sse_manager_ref:
        try:
            _sse_manager = _resolve_ref(sse_manager_ref, require_callable=False)
        except (ImportError, AttributeError, TypeError) as e:
            logger.warning(
                f"SSE manager '{sse_manager_ref}' could not be resolved: {e}"
            )

    def _message_cursor(message: Any) -> Optional[str]:
        """Return the replay cursor carried by *message*, if any.

        The daemon SSEManager stamps every broadcast message with a
        monotonic integer ``id``; that value is the replay cursor used with
        the ``Last-Event-ID`` request header. Messages without a usable
        numeric id (e.g. the local ``mcp_activity`` metadata frame) simply
        have no cursor.
        """
        if not isinstance(message, dict):
            return None
        raw = message.get("id")
        if isinstance(raw, bool):
            return None
        if isinstance(raw, int):
            return str(raw)
        if isinstance(raw, str) and raw.isdigit():
            return raw
        return None

    def _format_message_frame(message: Any) -> str:
        """Render *message* as an SSE frame, adding ``id:`` when it has a cursor."""
        import json as _json

        payload = _json.dumps(message, default=str)
        cursor = _message_cursor(message)
        if cursor is None:
            return f"data: {payload}\n\n"
        return f"id: {cursor}\ndata: {payload}\n\n"

    def _replay_cursor(raw_header: Optional[str]) -> Optional[str]:
        """Normalize a ``Last-Event-ID`` header value to a replay cursor.

        An absent or malformed header degrades to ``None`` (no replay)
        instead of raising.
        """
        if raw_header is None:
            return None
        stripped = raw_header.strip()
        if not stripped.isdigit():
            return None
        return stripped

    async def _register_client(request: Request, user: dict, username: str):
        query = request.query_params
        if any(key in query for key in ("task_id", "message_id", "agent_id")):
            actor = str(user.get("user_id") or user.get("sub") or "").strip()
            if not actor:
                raise HTTPException(status_code=403, detail="Task streaming requires a user ID")
            partition_key, _, _ = _extract_partition_key(request)
            if not hasattr(_sse_manager, "add_task_client"):
                raise HTTPException(status_code=503, detail="Task streaming is unavailable")
            task_id = query.get("task_id", "").strip()
            message_id = query.get("message_id", "").strip()
            agent_id = query.get("agent_id", "").strip()
            if task_id and (message_id or agent_id):
                raise HTTPException(status_code=400, detail="Use task_id or message_id with agent_id")
            if not task_id and not (message_id and agent_id):
                raise HTTPException(status_code=400, detail="Specify task_id or message_id and agent_id")
            if max(map(len, (task_id, message_id, agent_id))) > 256:
                raise HTTPException(status_code=400, detail="Task stream selector is too long")
            try:
                return await _sse_manager.add_task_client(
                    actor, partition_key, task_id=task_id,
                    message_id=message_id, agent_id=agent_id,
                )
            except ValueError as error:
                raise HTTPException(status_code=400, detail=str(error)) from error

        try:
            partition_key, endpoint_id, part_id = _extract_partition_key(request)
        except HTTPException as error:
            if error.status_code == 403:
                raise  # refused partition: never downgrade to an unscoped stream
            partition_key = ""

        # Register client with partition context
        client_id, queue = await _sse_manager.add_client(
            username,
            partition_key=partition_key,
        )

        # Replay missed messages — a malformed Last-Event-ID degrades to
        # "no replay" rather than an error.
        last_event_id = _replay_cursor(request.headers.get("last-event-id"))
        try:
            missed = await _sse_manager.get_missed_messages(
                last_event_id,
                partition_key=partition_key,
            )
        except Exception:
            logger.warning(
                "SSE replay lookup failed; continuing without replay",
                exc_info=True,
            )
            missed = []

        # Partition-scope the replay.
        #
        # The shared daemon's get_missed_messages() filter accepts history
        # entries whose partition_key is None, so an entry published without a
        # partition (e.g. send_to_user without a partition) would be handed to
        # a client on *any* partition. Re-apply the scoping here: only entries
        # whose partition_key is exactly the caller's partition are replayed.
        #
        # Limitation: this is partition-level scoping only. The shared daemon's
        # history does not record the recipient of a message, so a user on the
        # same partition may observe another user's partition-scoped events.
        # Recipient-level (per-user) isolation is not implemented here.
        if partition_key:
            missed = [
                msg
                for msg in missed
                if isinstance(msg, dict) and msg.get("partition_key") == partition_key
            ]
        else:
            # No partition context — replaying an unscoped history is unsafe.
            missed = []

        for msg in missed:
            try:
                await queue.put(msg)
            except asyncio.QueueFull:
                break

        # Send initialization metadata
        metadata = {
            "type": "mcp_activity",
            "method": "initialize",
            "response": {
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {
                        "tools": {"listChanged": False},
                        "resources": {"subscribe": False, "listChanged": False},
                        "prompts": {"listChanged": False},
                    },
                    "serverInfo": {"name": "MCP SSE Server", "version": "1.0.0"},
                }
            },
        }
        try:
            await queue.put(metadata)
        except asyncio.QueueFull:
            await _sse_manager.remove_client(client_id, username)
            raise HTTPException(status_code=503, detail="Server too busy")
        return client_id, queue

    async def sse_handler(request: Request) -> Any:
        from fastapi.responses import StreamingResponse

        if _sse_manager is None:
            raise HTTPException(
                status_code=503,
                detail="SSE manager not available — no sse_manager configured for this module",
            )
        user = getattr(request.state, "user", None) or {}
        username = user.get("username", "")
        client_id, queue = await _register_client(request, user, username)
        scoped = any(
            key in request.query_params for key in ("task_id", "message_id", "agent_id")
        )

        async def event_generator():
            """Async generator yielding SSE frames."""
            import json as _json
            import pendulum

            try:
                yield (
                    f"event: connected\ndata: "
                    f"{_json.dumps({'client_id': client_id, 'timestamp': pendulum.now('UTC').isoformat()})}\n\n"
                )
                while True:
                    try:
                        message = await asyncio.wait_for(queue.get(), timeout=15)
                        yield _format_message_frame(message)
                        if scoped and (
                            message.get("type") == "stream_gap"
                            or (message.get("type") == "task_status" and message.get("state") in
                                ("completed", "failed", "canceled", "rejected"))
                        ):
                            return
                    except asyncio.TimeoutError:
                        # Heartbeat
                        heartbeat = _json.dumps(
                            {
                                "client_id": client_id,
                                "type": "heartbeat",
                                "timestamp": pendulum.now("UTC").isoformat(),
                            }
                        )
                        yield f"event: heartbeat\ndata: {heartbeat}\n\n"
            except asyncio.CancelledError:
                pass
            finally:
                await _sse_manager.remove_client(client_id, username)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return sse_handler


# ---------------------------------------------------------------------------
# Reverse-proxy route handler factory
# ---------------------------------------------------------------------------

# Headers that are connection-scoped, not application data — stripped in
# both directions so the forwarded request/response don't carry stale
# framing metadata from the wrong hop.
_HOP_BY_HOP_HEADERS = {
    "host",
    "content-length",
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}


def _make_proxy_handler(
    proxy_targets: Dict[str, str],
    timeout: float,
    client: httpx.AsyncClient,
    allowlist: List[str],
) -> Callable:
    """Create a handler that reverse-proxies a request to another SilvaEngine
    Gateway instance, selected by the route's ``{target_id}`` path parameter.

    The remote instance receives a request indistinguishable from a direct
    client call — same ``/{endpoint_id}/...`` path shape, headers (including
    ``Authorization``, forwarded as-is), body, and query string.
    ``target_id`` is local routing metadata only and is never forwarded.

    Args:
        proxy_targets: Resolved ``target_id -> base_url`` map (already run
            through ``{setting:KEY}`` indirection).
        timeout: Per-request timeout in seconds.
        client: Shared ``httpx.AsyncClient`` (one per app, not per request).
        allowlist: Hostnames a resolved ``base_url`` must match. Empty means
            no allowlist is enforced.
    """

    async def handler(request: Request) -> Any:
        target_id = request.path_params.get("target_id", "")
        proxy_path = request.path_params.get("proxy_path", "")
        endpoint_id = request.path_params.get("endpoint_id", "")

        base_url = proxy_targets.get(target_id)
        if not base_url:
            raise HTTPException(
                status_code=404, detail=f"Unknown proxy target '{target_id}'"
            )

        host = httpx.URL(base_url).host
        if allowlist and host not in allowlist:
            logger.error(
                "Proxy target '%s' (host '%s') is not in GATEWAY_PROXY_ALLOWLIST "
                "— refusing to forward",
                target_id,
                host,
            )
            raise HTTPException(
                status_code=502, detail="Proxy target host is not allowlisted"
            )

        upstream_url = f"{base_url.rstrip('/')}/{endpoint_id}/{proxy_path}"
        if request.url.query:
            upstream_url = f"{upstream_url}?{request.url.query}"

        headers = {
            k: v for k, v in request.headers.items() if k.lower() not in _HOP_BY_HOP_HEADERS
        }
        body = await request.body()

        logger.info(
            ">> %s %s [proxy target=%s] -> %s",
            request.method,
            request.url.path,
            target_id,
            upstream_url,
        )
        started = time.perf_counter()

        try:
            upstream_request = client.build_request(
                request.method, upstream_url, headers=headers, content=body, timeout=timeout
            )
            upstream_response = await client.send(upstream_request, stream=True)
        except httpx.TimeoutException:
            logger.error(
                "Proxy timeout forwarding %s to %s", request.url.path, upstream_url
            )
            raise HTTPException(status_code=504, detail="Upstream gateway timed out")
        except httpx.HTTPError as exc:
            logger.error(
                "Proxy error forwarding %s to %s: %s", request.url.path, upstream_url, exc
            )
            raise HTTPException(status_code=502, detail="Upstream gateway request failed")

        logger.info(
            "<< %s %s [proxy target=%s] %.0f ms status=%s",
            request.method,
            request.url.path,
            target_id,
            (time.perf_counter() - started) * 1000,
            upstream_response.status_code,
        )

        response_headers = {
            k: v
            for k, v in upstream_response.headers.items()
            if k.lower() not in _HOP_BY_HOP_HEADERS
        }

        async def body_iterator():
            try:
                # A response whose content was already fully materialized by
                # the transport (e.g. httpx.MockTransport in tests, or any
                # transport that doesn't truly stream) reports itself as
                # already consumed — aiter_raw() would raise StreamConsumed.
                # Real streaming transports leave it unconsumed here, so
                # aiter_raw() does the actual incremental read.
                if upstream_response.is_stream_consumed:
                    yield upstream_response.content
                else:
                    async for chunk in upstream_response.aiter_raw():
                        yield chunk
            finally:
                await upstream_response.aclose()

        return StreamingResponse(
            body_iterator(),
            status_code=upstream_response.status_code,
            headers=response_headers,
        )

    return handler


# ---------------------------------------------------------------------------
# WebSocket route handler factory
# ---------------------------------------------------------------------------


async def _wait_for_ws_disconnect(websocket: WebSocket) -> None:
    """Resolve when the client disconnects the *websocket*.

    Used to watch a WebSocket for a client-initiated close *while* a
    long-running dispatch (e.g. a streaming model call) is in flight. Without
    this, the route only notices the disconnect after the dispatch returns —
    so the model keeps streaming tokens into a socket nobody is reading.

    Stray inbound frames during an in-flight dispatch are ignored: the
    streaming protocol is request/response, so a second request is not
    pipelined mid-stream. Only a disconnect resolves this coroutine.
    """
    while True:
        try:
            msg = await websocket.receive()
        except WebSocketDisconnect:
            return
        except RuntimeError:
            # Socket already closed from the application side.
            return
        if msg.get("type") == "websocket.disconnect":
            return


def _make_websocket_handler(
    dispatch_fn: Optional[Callable],
    connection_manager: Any = None,
    auth_provider: str = "local",
    ping_dispatch_fn: Optional[Callable] = None,
    setting: Optional[Dict[str, Any]] = None,
    authorizer_options: Optional[Dict[str, Any]] = None,
) -> Callable:
    """Create an async WebSocket handler that authenticates, registers the
    connection, and dispatches incoming messages.

    The handler:
    1. Verifies the JWT token from ``?token=<jwt>`` (before ``accept()``)
    2. Resolves the partition id from ``?part_id=<tenant>``
    3. Accepts the WebSocket and registers it with the ConnectionManager
    4. Sends a ``connection_ack`` message with the assigned ``connection_id``
    5. Loops: receives a JSON message → dispatches in the thread pool → sends response
       (a ``ping`` message — ``{"action": "ping"}`` or ``{"type": "ping"}`` — is
       answered with a ``pong``: when ``ping_dispatch_fn`` is set, by running the
       module's GraphQL ``{ ping }`` end-to-end; otherwise with a gateway-level pong)
    6. Unregisters on disconnect

    Args:
        dispatch_fn: The dispatch callable (e.g. ``dispatch_ask_model``).
            May be ``None`` — the handler will send an error message for each
            incoming request.
        connection_manager: The ``ConnectionManager`` instance.
        auth_provider: ``"local"``, ``"cognito"`` or ``"authorizer"`` —
            selects the handshake verifier (see ``auth/websocket.py``).
        ping_dispatch_fn: Optional callable (the module's GraphQL dispatch) used
            to answer ``ping`` by running ``{ ping }``. If ``None``, ping is
            answered with a lightweight gateway-level pong.
    """
    import uuid

    async def ws_handler(websocket: WebSocket, endpoint_id: str) -> None:
        from .auth.websocket import authenticate_websocket

        # Authenticate before accepting — closes with 4001/4002 on failure
        claims, part_id = await authenticate_websocket(
            websocket, auth_provider, setting, authorizer_options
        )
        if claims is None:
            return  # already closed by authenticate_websocket

        await websocket.accept()

        connection_id = str(uuid.uuid4())
        if connection_manager is not None:
            connection_manager.register(connection_id, websocket)

        try:
            # Send connection_ack so the client knows its connection_id
            await websocket.send_json({
                "type": "connection_ack",
                "connection_id": connection_id,
            })

            partition_key = f"{endpoint_id}#{part_id}"
            user = claims if claims else {}

            while True:
                message = await websocket.receive_json()

                # Liveness check: a client can invoke "ping" over the socket to
                # confirm the connection is alive (and keep it warm) without
                # triggering a model dispatch. When the route configures a
                # ping_dispatch, the gateway runs the module's GraphQL `{ ping }`
                # so the check is end-to-end (gateway → module); otherwise it
                # answers with a lightweight gateway-level pong.
                if isinstance(message, dict) and (
                    message.get("action") == "ping" or message.get("type") == "ping"
                ):
                    pong = {"type": "pong", "connection_id": connection_id}
                    if message.get("id") is not None:
                        pong["id"] = message["id"]

                    if ping_dispatch_fn is not None:
                        gql_params = {
                            "query": "{ ping }",
                            "endpoint_id": endpoint_id,
                            "part_id": part_id,
                            "partition_key": partition_key,
                            "context": {
                                "partition_key": partition_key,
                                "part_id": part_id,
                                "endpoint_id": endpoint_id,
                                "connection_id": connection_id,
                                "user": user,
                            },
                        }
                        try:
                            loop = asyncio.get_running_loop()
                            result = await loop.run_in_executor(
                                _executor,
                                lambda: ping_dispatch_fn(**gql_params),
                            )
                            # Normalize the GraphQL response (mirror the HTTP path).
                            body = (
                                result.get("body", result)
                                if isinstance(result, dict)
                                else result
                            )
                            data = json.loads(body) if isinstance(body, str) else body
                            pong["result"] = data
                            if isinstance(data, dict) and isinstance(
                                data.get("data"), dict
                            ):
                                ping_val = data["data"].get("ping")
                                if ping_val is not None:
                                    pong["message"] = ping_val
                        except Exception as exc:
                            logger.warning(
                                "WebSocket ping dispatch failed for %s: %s",
                                connection_id,
                                exc,
                            )
                            pong["error"] = str(exc)
                    else:
                        pong["message"] = f"Hello at {time.strftime('%X')}!!"

                    await websocket.send_json(pong)
                    continue

                if dispatch_fn is None:
                    await websocket.send_json({
                        "type": "error",
                        "detail": "No dispatch configured for this route",
                    })
                    continue

                # Build params dict mirroring HTTP context injection.
                # The client sends an action-style message:
                #   {"action": "ask_model", "arguments": {...}}
                # We unwrap this into the flat kwargs the dispatch function expects:
                #   async_task_uuid, arguments, + context (endpoint_id, part_id, etc.)
                if not isinstance(message, dict):
                    message = {}
                params: Dict[str, Any] = {}

                # Unwrap action/arguments envelope (ai_agent_core_engine pattern)
                if "arguments" in message and isinstance(message["arguments"], dict):
                    params["arguments"] = message["arguments"]
                else:
                    # Flat message — use as-is
                    params.update(message)

                # async_task_uuid is intentionally NOT generated here. If the
                # client supplied one (flat message or inside "arguments"), it
                # passes through untouched above. If it's absent,
                # ai_agent_core_engine.main.AIAgentCoreEngine.ask_model()
                # generates one itself via generate_async_task_uuid() before
                # pre-creating the tracked async_task row. Generating it here
                # too would just clobber any value the client sent.

                # Inject gateway context
                if not params.get("context"):
                    params["context"] = {}
                params["context"]["partition_key"] = partition_key
                params["context"]["part_id"] = part_id
                params["context"]["endpoint_id"] = endpoint_id
                params["context"]["connection_id"] = connection_id
                params["context"]["user"] = user
                params["partition_key"] = partition_key
                params["endpoint_id"] = endpoint_id
                params["part_id"] = part_id
                params["connection_id"] = connection_id

                # Execute dispatch in the thread pool (sync dispatch functions)
                # while concurrently watching for a client disconnect, so a
                # mid-stream close is noticed immediately instead of only after
                # the model finishes generating.
                #
                # A threading.Event is injected into the context as a
                # cooperative cancel signal streaming producers can poll
                # (context["is_cancelled"]()); independently, unregistering the
                # connection makes ConnectionManager.send_to_connection() return
                # False, so chunk routing stops on its own even if a producer
                # ignores the signal. The worker thread itself cannot be killed,
                # so it unwinds on its own once it stops finding a live socket.
                loop = asyncio.get_running_loop()
                cancel_event = threading.Event()
                params["context"]["cancel_event"] = cancel_event
                params["context"]["is_cancelled"] = cancel_event.is_set

                dispatch_future = loop.run_in_executor(
                    _executor, lambda: dispatch_fn(**params)
                )
                disconnect_watch = asyncio.ensure_future(
                    _wait_for_ws_disconnect(websocket)
                )
                done, _pending = await asyncio.wait(
                    {dispatch_future, disconnect_watch},
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if disconnect_watch in done:
                    # Client went away while the dispatch was still running.
                    # Signal cooperative cancellation, stop routing chunks, and
                    # let the (uncancellable) worker thread unwind on its own.
                    cancel_event.set()
                    if connection_manager is not None:
                        connection_manager.unregister(connection_id)
                    # Consume the orphaned dispatch future's eventual result so
                    # asyncio doesn't log "exception was never retrieved".
                    dispatch_future.add_done_callback(
                        lambda f: f.cancelled() or f.exception()
                    )
                    logger.info(
                        "WebSocket client disconnected mid-dispatch; "
                        "cancelling stream for %s",
                        connection_id,
                    )
                    raise WebSocketDisconnect()

                # Dispatch finished first — stop watching the socket.
                disconnect_watch.cancel()
                try:
                    await disconnect_watch
                except asyncio.CancelledError:
                    pass

                try:
                    result = dispatch_future.result()
                except Exception as exc:
                    logger.error(
                        "WebSocket dispatch error [%s]: %s",
                        dispatch_fn.__name__ if dispatch_fn is not None else "None",
                        traceback.format_exc(),
                    )
                    await websocket.send_json({
                        "type": "error",
                        "detail": str(exc),
                    })
                    continue

                # Wait for pending ConnectionManager sends scheduled by
                # streaming dispatch code before sending the trailing result.
                if connection_manager is not None and hasattr(
                    connection_manager, "drain_pending_sends"
                ):
                    drained = await connection_manager.drain_pending_sends(
                        connection_id,
                        timeout=5.0,
                    )
                    if not drained:
                        logger.warning(
                            "Timed out draining WebSocket sends for %s",
                            connection_id,
                        )

                # Send the dispatch result back (if any)
                # Streaming chunks were already delivered via ConnectionManager
                if result is not None:
                    try:
                        if isinstance(result, dict):
                            await websocket.send_json(result)
                        elif isinstance(result, str):
                            await websocket.send_text(result)
                    except Exception:
                        pass

        except WebSocketDisconnect:
            logger.info("WebSocket disconnected: %s", connection_id)
        except Exception as exc:
            logger.warning("WebSocket error for %s: %s", connection_id, exc)
        finally:
            if connection_manager is not None:
                connection_manager.unregister(connection_id)

    return ws_handler


# ---------------------------------------------------------------------------
# Router builder
# ---------------------------------------------------------------------------


def init_module_configs(
    modules: List[ModuleSpec],
    setting: Dict[str, Any],
) -> None:
    """
    Auto-initialize module Config classes declared in the route manifest.

    For each module with a ``config_class`` field, this resolves the class
    via importlib, filters the gateway setting dict (stripping
    ``config_exclude_keys``), and calls ``Config.initialize(logger, ...)``.

    The calling convention is controlled by ``config_init_style``:
    - ``"dict"``   → ``Config.initialize(logger, setting_dict)``
    - ``"kwargs"`` → ``Config.initialize(logger, **setting_dict)``

    Modules without ``config_class`` are skipped — their Config must be
    initialized elsewhere or they don't need gateway-managed init.
    """
    for module in modules:
        if not module.config_class:
            continue

        try:
            # Resolve "package.module:ClassName" → the Config class. The
            # resolved object is a class (its ``initialize`` is a
            # classmethod/staticmethod), not a plain callable — annotate as
            # Any so the class-level access below type-checks.
            config_cls: Any = resolve_dispatch(module.config_class)
        except (ImportError, AttributeError, TypeError) as e:
            logger.warning(
                f"Module '{module.name}': config_class '{module.config_class}' "
                f"could not be resolved — skipping init: {e}"
            )
            continue

        # Filter gateway-only keys
        module_setting = {
            k: v for k, v in setting.items() if k not in module.config_exclude_keys
        }

        # Apply per-module overrides (e.g. pg_table_prefix for rfq_engine).
        # Override values may reference other setting keys via {setting:KEY}.
        # e.g. config_overrides: {pg_table_prefix: "{setting:rfq_pg_table_prefix}"}
        # → resolved to setting["rfq_pg_table_prefix"] at runtime.
        #
        # A {setting:KEY} reference that resolves to None (the referenced
        # setting key has no env var set and declares no `default:` in
        # settings.yaml) is treated as "no override" and skipped, leaving
        # module_setting[override_key] at the value already copied from the
        # shared setting above. This matters for optional overrides like
        # harness_engineering_engine's openai_api_key/openai_base_url (see
        # hsk_openai_api_key in settings.yaml): unset by default, so the
        # module keeps using the shared credential unless an HSK-specific
        # one is explicitly set — without this skip, every module with such
        # an optional override would get its shared value wiped out to None
        # by default. Deliberately checked as `is None`, not falsy, so an
        # override resolving to a real falsy value (e.g. ai_agent_core_engine's
        # boolean xml_convert explicitly set to false) still applies — only
        # a truly *unset* reference is skipped. A literal (non {setting:...})
        # override value is always applied as given.
        #
        # A dict override assembles a nested setting from flat keys and only
        # fills sub-keys the module setting doesn't already have: when the
        # nested setting is supplied directly (e.g. by the se-configdata
        # overlay), it wins over values derived from flat keys, which may be
        # just settings.yaml defaults in that deployment.
        if module.config_overrides:
            for override_key, override_val in module.config_overrides.items():
                if isinstance(override_val, dict):
                    existing = module_setting.get(override_key)
                    merged = dict(existing) if isinstance(existing, dict) else {}
                    for sub_key, sub_val in _resolve_setting_ref(override_val, setting).items():
                        if sub_val is not None and merged.get(sub_key) in (None, ""):
                            merged[sub_key] = sub_val
                    if merged:
                        module_setting[override_key] = merged
                    continue
                is_ref = (
                    isinstance(override_val, str)
                    and override_val.startswith("{setting:")
                    and override_val.endswith("}")
                )
                resolved_val = _resolve_setting_ref(override_val, setting)
                if is_ref and resolved_val is None:
                    continue
                module_setting[override_key] = resolved_val

        if not module_setting:
            logger.debug(
                f"Module '{module.name}': no settings to pass after filtering — skipping init"
            )
            continue

        module_logger = logging.getLogger(module.name)

        try:
            if module.config_init_style == "kwargs":
                config_cls.initialize(module_logger, **module_setting)
            else:
                # Default: dict style
                config_cls.initialize(module_logger, module_setting)

            logger.info(
                f"Module '{module.name}': Config initialized "
                f"(style={module.config_init_style}, keys={len(module_setting)})"
            )
        except Exception as e:
            logger.warning(f"Module '{module.name}': Config.initialize() failed: {e}")


def build_router_from_manifest(
    modules: List[ModuleSpec],
    config: Any = None,
    auth_dependency: Optional[Callable] = None,
    connection_manager: Any = None,
    auth_provider: str = "local",
    http_client: Optional[httpx.AsyncClient] = None,
    proxy_allowlist: Optional[List[str]] = None,
    setting: Optional[Dict[str, Any]] = None,
) -> APIRouter:
    """
    Build a FastAPI APIRouter from the route manifest.

    For each route in each module:
    1. Resolve the dispatch callable via importlib (if dispatch is set)
    2. Wrap it with the appropriate handler factory based on handler_type
    3. Register it as an API route or WebSocket route

    handler_type determines the factory:
    - "graphql" / "rest": _make_sync_handler (runs dispatch in thread pool)
    - "background": _make_background_handler (submits task, returns task_id)
    - "task_status": _make_task_status_handler (polls task state)
    - "sse": _make_sse_handler (GET streaming via SSEManager)
    - "websocket": _make_websocket_handler (WebSocket with auth + ConnectionManager)
    - "proxy": _make_proxy_handler (reverse-proxies to another gateway instance)

    Args:
        modules: List of ModuleSpec from the route manifest
        config: GatewayConfig instance
        auth_dependency: Optional FastAPI dependency for auth enforcement (HTTP only)
        connection_manager: ConnectionManager instance for WebSocket routes
        auth_provider: "local" or "cognito" — selects the WebSocket JWT verifier
        http_client: Shared httpx.AsyncClient used by "proxy" routes. Required
            for any module that declares proxy_targets — a "proxy" route is
            skipped with an error log if this is None.
        proxy_allowlist: Hostnames a resolved proxy_targets base_url must
            match (anti-SSRF guard). Empty/None means unenforced.
        setting: The gateway setting dict, used to resolve "{setting:KEY}"
            indirection in proxy_targets / proxy_timeout.

    Returns:
        APIRouter with all routes registered
    """
    router = APIRouter()
    setting = setting or {}
    global _DEFAULT_PART_ID
    default_part_id = str(setting.get("part_id") or "").strip()
    # Ignore unfilled template placeholders such as "<TENANT_PART_ID>".
    _DEFAULT_PART_ID = (
        default_part_id if default_part_id and not default_part_id.startswith("<") else None
    )

    for module in modules:
        logger.info(f"Registering module: {module.name} (transport={module.transport})")

        for route in module.routes:
            handler_type = route.handler_type

            # Task status routes — always use the built-in status handler
            if handler_type == "task_status":
                handler = _make_task_status_handler()
            elif handler_type == "sse":
                # SSE routes — streaming via SSEManager, no dispatch needed
                handler = _make_sse_handler(sse_manager_ref=module.sse_manager)
            elif handler_type == "proxy":
                # Reverse-proxy routes — no dispatch, forwards via shared HTTP client
                if http_client is None:
                    logger.error(
                        f"Skipping proxy route {route.path} in {module.name}: "
                        f"no shared HTTP client configured for proxying"
                    )
                    continue
                targets_spec = module.proxy_targets
                if isinstance(targets_spec, str):
                    # Whole-map indirection: "{setting:GATEWAY_PROXY_TARGETS}"
                    # resolves directly to a dict (settings.yaml parses it
                    # with `type: json`).
                    targets_spec = _resolve_setting_ref(targets_spec, setting) or {}
                    if not isinstance(targets_spec, dict):
                        logger.error(
                            f"Module '{module.name}': proxy_targets reference "
                            f"'{module.proxy_targets}' did not resolve to a map "
                            f"(got {type(targets_spec).__name__}) — treating as empty"
                        )
                        targets_spec = {}
                resolved_targets = {}
                for target_id, base_url in targets_spec.items():
                    resolved = _resolve_setting_ref(base_url, setting)
                    if resolved:
                        resolved_targets[target_id] = resolved
                if not resolved_targets:
                    logger.error(
                        f"Skipping proxy route {route.path} in {module.name}: "
                        f"proxy_targets resolved to no usable base URLs"
                    )
                    continue
                handler = _make_proxy_handler(
                    proxy_targets=resolved_targets,
                    timeout=_resolve_timeout(module.proxy_timeout, setting),
                    client=http_client,
                    allowlist=proxy_allowlist or [],
                )
            elif handler_type == "websocket":
                # WebSocket routes — resolve dispatch if provided
                ws_dispatch_fn = None
                if route.dispatch:
                    try:
                        ws_dispatch_fn = resolve_dispatch(route.dispatch)
                    except (ImportError, AttributeError, TypeError) as e:
                        logger.error(
                            f"Skipping WebSocket route {route.path} in {module.name}: "
                            f"dispatch '{route.dispatch}' failed to resolve: {e}"
                        )
                        continue

                # Resolve the optional ping dispatch (module GraphQL ping).
                ws_ping_dispatch_fn = None
                if route.ping_dispatch:
                    try:
                        ws_ping_dispatch_fn = resolve_dispatch(route.ping_dispatch)
                    except (ImportError, AttributeError, TypeError) as e:
                        logger.warning(
                            f"WebSocket route {route.path} in {module.name}: "
                            f"ping_dispatch '{route.ping_dispatch}' failed to resolve — "
                            f"falling back to gateway-level pong: {e}"
                        )

                handler = _make_websocket_handler(
                    dispatch_fn=ws_dispatch_fn,
                    connection_manager=connection_manager,
                    auth_provider=route.auth_provider or auth_provider,
                    ping_dispatch_fn=ws_ping_dispatch_fn,
                    setting=setting,
                    authorizer_options=route.authorizer,
                )

                # WebSocket routes do not use HTTP auth dependencies
                router.add_api_websocket_route(
                    route.path,
                    handler,
                    name=route.name
                    or f"{module.name}_ws_{route.path.strip('/').replace('/', '_')}",
                )
                logger.info(
                    f"  Registered WebSocket route: {route.path} "
                    f"auth={route.auth} dispatch={route.dispatch or 'none'}"
                )
                continue
            else:
                # graphql/rest/background: RouteSpec's model_validator
                # guarantees a dispatch is set for these handler types;
                # the guard below is defensive narrowing only.
                if not route.dispatch:
                    logger.error(
                        f"Skipping route {route.path} in {module.name}: "
                        f"no dispatch configured"
                    )
                    continue
                try:
                    dispatch_fn = resolve_dispatch(route.dispatch)
                except (ImportError, AttributeError, TypeError) as e:
                    logger.error(
                        f"Skipping route {route.path} in {module.name}: "
                        f"dispatch '{route.dispatch}' failed to resolve: {e}"
                    )
                    continue

                # Wrap dispatch with appropriate handler factory
                if handler_type == "background":
                    handler = _make_background_handler(dispatch_fn)
                else:
                    # graphql + rest both use sync handler
                    handler = _make_sync_handler(dispatch_fn)

            dependencies = []
            if route.auth and auth_dependency:
                dependencies.append(Depends(auth_dependency))

            for method in route.methods:
                # response_model=None: dispatch handlers return a plain dict or a
                # prebuilt JSONResponse (e.g. passing through an engine proxy's
                # statusCode), so the content is fully dynamic. FastAPI >=0.141
                # infers response_model from a Union[Dict, JSONResponse] return
                # annotation, and pydantic rejects a Union containing Response, so
                # startup fails. FastAPI's recommended fix is an explicit
                # response_model=None to skip the inference.
                router.add_api_route(
                    route.path,
                    handler,
                    methods=[method],
                    response_model=None,
                    dependencies=dependencies,
                    name=route.name
                    or f"{module.name}_{method.lower()}_{route.path.strip('/').replace('/', '_')}",
                )

            logger.info(
                f"  Registered route: {route.path} [{','.join(route.methods)}] "
                f"auth={route.auth} handler_type={handler_type}"
            )

    return router
