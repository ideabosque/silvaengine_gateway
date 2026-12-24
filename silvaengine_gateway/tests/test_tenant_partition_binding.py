# -*- coding: utf-8 -*-
"""Partition binding: a tenant token may only address its own partition.

Fake tokens and tenants only. The stack under test is the real FlexJWT
middleware, the real manifest router and local stand-ins for the engines.
"""

import sys
import types

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.websockets import WebSocketDisconnect

import silvaengine_gateway.router_builder as router_builder
from silvaengine_gateway.auth.jwt_local import create_local_jwt
from silvaengine_gateway.auth.middleware import FlexJWTMiddleware, get_current_user
from silvaengine_gateway.config import GatewayConfig
from silvaengine_gateway.router_builder import ModuleSpec, build_router_from_manifest

ROWS = {"ep#tenant-a": "row of A", "ep#tenant-b": "row of B", "ep#default": "shared"}


class _SSEManager:
    def __init__(self):
        self.partitions = []

    async def add_client(self, username, partition_key=""):
        self.partitions.append(partition_key)
        raise RuntimeError("stop before streaming")


@pytest.fixture
def engine(monkeypatch):
    """Module whose data is keyed by the partition the gateway hands it."""
    mod = types.ModuleType("fake_partition_engine")
    mod.calls = []

    def dispatch(**params):
        mod.calls.append(params["partition_key"])
        return {"partition_key": params["partition_key"],
                "data": ROWS.get(params["partition_key"])}

    mod.dispatch = dispatch
    mod.sse = _SSEManager()
    monkeypatch.setitem(sys.modules, "fake_partition_engine", mod)
    return mod


def _app(bridge_claims=None):
    app = FastAPI()
    app.add_middleware(FlexJWTMiddleware)
    if bridge_claims is not None:
        # Stands in for an auth bridge, which sets request.state.user itself.
        async def bridge(request, call_next):
            request.state.user = dict(bridge_claims)
            return await call_next(request)

        app.add_middleware(BaseHTTPMiddleware, dispatch=bridge)
    spec = ModuleSpec(
        name="fake", package="fake_partition_engine",
        sse_manager="fake_partition_engine:sse",
        routes=[
            {"path": "/{endpoint_id}/rows", "handler_type": "rest",
             "dispatch": "fake_partition_engine:dispatch"},
            {"path": "/{endpoint_id}/{part_id}/legacy", "handler_type": "rest",
             "dispatch": "fake_partition_engine:dispatch"},
            {"path": "/{endpoint_id}/job", "handler_type": "background",
             "dispatch": "fake_partition_engine:dispatch"},
            {"path": "/{endpoint_id}/sse", "handler_type": "sse", "methods": ["GET"]},
            {"path": "/{endpoint_id}/ws", "handler_type": "websocket",
             "dispatch": "fake_partition_engine:dispatch"},
        ],
    )
    app.include_router(build_router_from_manifest(
        [spec], auth_dependency=get_current_user, setting={"part_id": "default"}))
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def client(engine, monkeypatch):
    # build_router_from_manifest sets this global; restore it after each test.
    monkeypatch.setattr(router_builder, "_DEFAULT_PART_ID", None)
    monkeypatch.setattr(GatewayConfig, "auth_provider", "local")
    monkeypatch.setattr(GatewayConfig, "jwt_secret_key", "fake-test-secret")
    monkeypatch.setattr(GatewayConfig, "jwt_algorithm", "HS256")
    monkeypatch.setattr(GatewayConfig, "access_token_exp", 5)
    return _app()


def _headers(part_id=None, name="Part-Id", **claims):
    token = create_local_jwt({"user_id": "u1", "username": "u1", **claims})
    headers = {"Authorization": f"Bearer {token}"}
    if part_id is not None:
        headers[name] = part_id
    return headers


@pytest.mark.parametrize("name", ["Part-Id", "part_id"])
@pytest.mark.parametrize("path", ["/ep/rows", "/ep/job"])
def test_tenant_token_cannot_select_another_partition(client, engine, path, name):
    r = client.post(path, headers=_headers("tenant-b", name, tenant_id="tenant-a"), json={})
    assert r.status_code == 403
    assert "tenant-b" not in r.text
    assert engine.calls == []


def test_tenant_token_cannot_select_another_partition_by_path(client, engine):
    r = client.post("/ep/tenant-b/legacy", headers=_headers(tenant_id="tenant-a"), json={})
    assert r.status_code == 403
    assert engine.calls == []


@pytest.mark.parametrize("query", ["", "?task_id=t1"])
def test_sse_mismatch_is_refused_not_downgraded(client, engine, query):
    r = client.get(f"/ep/sse{query}", headers=_headers("tenant-b", tenant_id="tenant-a"))
    assert r.status_code == 403
    assert engine.sse.partitions == []


@pytest.mark.parametrize("part_id", ["tenant-a", None])
def test_tenant_token_reaches_own_partition(client, part_id):
    r = client.post("/ep/rows", headers=_headers(part_id, tenant_id="tenant-a"), json={})
    assert r.status_code == 200
    assert r.json()["data"] == "row of A"


def test_role_names_do_not_grant_cross_tenant_access(client, engine):
    headers = _headers("tenant-b", tenant_id="tenant-a", role="admin", roles=["admin"])
    assert client.post("/ep/rows", headers=headers, json={}).status_code == 403
    assert engine.calls == []


def test_body_cannot_claim_admin(client, engine):
    r = client.post("/ep/rows", headers=_headers("tenant-b", tenant_id="tenant-a"),
                    json={"is_admin": True, "context": {"is_admin": True}})
    assert r.status_code == 403
    assert engine.calls == []


@pytest.mark.parametrize("is_admin,status", [(True, 200), (False, 403), ("true", 403)])
def test_only_verified_admin_flag_may_cross(client, is_admin, status):
    bridged = _app({"user_id": "u1", "tenant_id": "tenant-a", "is_admin": is_admin})
    r = bridged.post("/ep/rows", headers={"Part-Id": "tenant-b"}, json={})
    assert r.status_code == status


def test_token_without_tenant_claim_keeps_selected_partition(client):
    """Local admin, users-file and Cognito tokens carry no tenant to compare."""
    r = client.post("/ep/rows", headers=_headers("tenant-b"), json={})
    assert r.status_code == 200
    assert r.json()["data"] == "row of B"
    r = client.post("/ep/rows", headers=_headers(), json={})
    assert r.json()["data"] == "shared"


# ---------------------------------------------------------------------------
# WebSocket routes using the gateway's own (non-authorizer) token check
# ---------------------------------------------------------------------------


def _ws_url(part_id=None, **claims):
    token = create_local_jwt({"user_id": "u1", "username": "u1", **claims})
    return f"/ep/ws?token={token}" + (f"&part_id={part_id}" if part_id else "")


def _ws_partition(client, engine, url, headers=None):
    with client.websocket_connect(url, headers=headers or {}) as ws:
        assert ws.receive_json()["type"] == "connection_ack"
        ws.send_json({"arguments": {}})
        ws.receive_json()
    return engine.calls[-1]


def _ws_refused(client, url, headers=None):
    with pytest.raises(WebSocketDisconnect) as exc:
        with client.websocket_connect(url, headers=headers or {}):
            pass
    return exc.value.code


@pytest.mark.parametrize("extra", [{}, {"role": "admin", "roles": ["admin"]},
                                   {"is_admin": False}, {"is_admin": "true"}])
def test_ws_tenant_token_cannot_select_another_partition(client, engine, extra):
    url = _ws_url("tenant-b", tenant_id="tenant-a", **extra)
    assert _ws_refused(client, url) == 4002
    assert engine.calls == []


def test_ws_tenant_token_cannot_select_another_partition_by_header(client, engine):
    url = _ws_url(tenant_id="tenant-a")
    assert _ws_refused(client, url, {"Part-Id": "tenant-b"}) == 4002
    assert engine.calls == []


@pytest.mark.parametrize("part_id", ["tenant-a", None])
def test_ws_tenant_token_reaches_own_partition(client, engine, part_id):
    url = _ws_url(part_id, tenant_id="tenant-a")
    assert _ws_partition(client, engine, url) == "ep#tenant-a"


def test_ws_verified_admin_flag_may_cross(client, engine):
    url = _ws_url("tenant-b", tenant_id="tenant-a", is_admin=True)
    assert _ws_partition(client, engine, url) == "ep#tenant-b"


def test_ws_token_without_tenant_claim_keeps_selected_partition(client, engine):
    assert _ws_partition(client, engine, _ws_url("tenant-b")) == "ep#tenant-b"
    assert _ws_refused(client, _ws_url()) == 4002  # still needs a partition


def test_ws_cognito_socket_is_bound_too(engine, client, monkeypatch):
    async def verified(websocket):
        return {"sub": "u1", "tenant_id": "tenant-a"}

    monkeypatch.setattr(
        "silvaengine_gateway.auth.websocket.verify_websocket_token_cognito", verified)
    app = FastAPI()
    app.include_router(build_router_from_manifest([ModuleSpec(
        name="fake", package="fake_partition_engine",
        routes=[{"path": "/{endpoint_id}/ws", "handler_type": "websocket",
                 "auth_provider": "cognito",
                 "dispatch": "fake_partition_engine:dispatch"}])]))
    assert _ws_refused(TestClient(app), "/ep/ws?token=fake&part_id=tenant-b") == 4002
