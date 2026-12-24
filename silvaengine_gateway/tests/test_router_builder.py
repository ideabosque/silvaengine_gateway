# -*- coding: utf-8 -*-
"""Tests for router_builder — manifest parsing, dispatch resolution, and dynamic routing."""

from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from silvaengine_gateway.router_builder import (
    ModuleSpec,
    RouteSpec,
    build_router_from_manifest,
    init_module_configs,
    resolve_dispatch,
    validate_manifest,
)
from silvaengine_gateway.tasks import (
    InMemoryTaskBackend,
    get_task_backend,
    set_task_backend,
)


def test_task_backend_can_be_replaced():
    """Test the public backend installation API used by deployments."""
    backend = InMemoryTaskBackend()
    set_task_backend(backend)
    assert get_task_backend() is backend


def test_module_spec_validation():
    """Test ModuleSpec and RouteSpec Pydantic models."""
    module = ModuleSpec(
        name="knowledge_graph_engine",
        package="knowledge_graph_engine",
        transport="graphql",
        routes=[
            RouteSpec(
                path="/{endpoint_id}/knowledge_graph_graphql",
                dispatch="knowledge_graph_engine.main:dispatch_graphql",
                methods=["POST"],
                auth=True,
            )
        ],
    )
    assert module.name == "knowledge_graph_engine"
    assert len(module.routes) == 1
    assert module.routes[0].auth is True
    assert module.routes[0].dispatch == "knowledge_graph_engine.main:dispatch_graphql"
    assert module.routes[0].handler_type == "graphql"


def test_resolve_dispatch_invalid_module():
    """Test that resolve_dispatch raises ImportError for non-existent modules."""
    with pytest.raises(ImportError):
        resolve_dispatch("nonexistent.module:function")


def test_validate_manifest_empty():
    """Test that an empty manifest validates without warnings."""
    warnings = validate_manifest([])
    assert warnings == []


def test_init_module_configs_skips_unset_setting_reference_override(monkeypatch):
    """A {setting:KEY} override whose KEY resolves to None (never configured,
    no env var and no `default:` in settings.yaml) must not wipe out the
    module's own copy of the shared setting — e.g. harness_engineering_engine's
    optional openai_api_key/openai_base_url override should fall back to the
    shared credential when no HSK-specific one is set. A reference resolving
    to a real, explicit falsy value (e.g. a boolean False) must still apply,
    and a literal (non {setting:...}) override value always applies as given.
    """
    captured = {}

    class FakeConfig:
        @classmethod
        def initialize(cls, logger, setting):
            captured["setting"] = setting

    monkeypatch.setattr(
        "silvaengine_gateway.router_builder.resolve_dispatch",
        lambda ref: FakeConfig,
    )

    module = ModuleSpec(
        name="fake_module",
        package="fake_module",
        config_class="fake_module.handlers.config:Config",
        config_init_style="dict",
        config_overrides={
            "openai_api_key": "{setting:hsk_openai_api_key}",
            "xml_convert": "{setting:aace_xml_convert}",
            "literal_key": "literal_value",
        },
    )

    setting = {
        "openai_api_key": "shared-key",
        "hsk_openai_api_key": None,
        "aace_xml_convert": False,
    }

    init_module_configs([module], setting)

    result = captured["setting"]
    assert result["openai_api_key"] == "shared-key"
    assert result["xml_convert"] is False
    assert result["literal_key"] == "literal_value"


def _init_with_nested_override(monkeypatch, setting):
    captured = {}

    class FakeConfig:
        @classmethod
        def initialize(cls, logger, setting):
            captured["setting"] = setting

    monkeypatch.setattr(
        "silvaengine_gateway.router_builder.resolve_dispatch",
        lambda ref: FakeConfig,
    )
    module = ModuleSpec(
        name="fake_module",
        package="fake_module",
        config_class="fake_module.handlers.config:Config",
        config_init_style="dict",
        config_overrides={
            "neo4j": {
                "uri": "{setting:neo4j_uri}",
                "user": "{setting:neo4j_username}",
                "password": "{setting:neo4j_password}",
            },
        },
    )
    init_module_configs([module], setting)
    return captured["setting"]


def test_nested_override_assembles_from_flat_keys(monkeypatch):
    result = _init_with_nested_override(
        monkeypatch,
        {"neo4j_uri": "bolt://h:7687", "neo4j_username": "neo4j", "neo4j_password": "pw"},
    )
    assert result["neo4j"] == {"uri": "bolt://h:7687", "user": "neo4j", "password": "pw"}


def test_nested_override_keeps_directly_supplied_values(monkeypatch):
    # se-configdata deployments supply the nested setting directly; flat keys
    # only carry settings.yaml defaults there and must not clobber it.
    result = _init_with_nested_override(
        monkeypatch,
        {
            "neo4j": {"uri": "bolt://neo4j:7687", "user": "neo4j", "password": "real"},
            "neo4j_uri": "bolt://localhost:7687",
            "neo4j_username": "neo4j",
            "neo4j_password": None,
        },
    )
    assert result["neo4j"] == {"uri": "bolt://neo4j:7687", "user": "neo4j", "password": "real"}


def test_validate_manifest_duplicate_paths():
    """Test that duplicate route paths produce warnings."""
    modules = [
        ModuleSpec(
            name="mod1",
            package="mod1",
            routes=[
                RouteSpec(path="/test", dispatch="mod1:handler", methods=["POST"]),
            ],
        ),
        ModuleSpec(
            name="mod2",
            package="mod2",
            routes=[
                RouteSpec(path="/test", dispatch="mod2:handler", methods=["POST"]),
            ],
        ),
    ]
    warnings = validate_manifest(modules)
    assert any("Duplicate route path" in w for w in warnings)


def test_validate_manifest_invalid_transport():
    """Test that invalid transport value produces warning."""
    modules = [
        ModuleSpec(
            name="mod1",
            package="mod1",
            transport="invalid",
            routes=[],
        ),
    ]
    warnings = validate_manifest(modules)
    assert any("invalid transport" in w for w in warnings)


def test_validate_manifest_invalid_adapter():
    """Test that unresolvable adapter produces warning."""
    modules = [
        ModuleSpec(
            name="mod1",
            package="mod1",
            routes=[
                RouteSpec(
                    path="/test",
                    dispatch="nonexistent.module:handler",
                    methods=["POST"],
                ),
            ],
        ),
    ]
    warnings = validate_manifest(modules)
    assert any("cannot be resolved" in w for w in warnings)


def test_resolve_dispatch_with_real_module():
    """Test resolve_dispatch with a real callable."""
    fn = resolve_dispatch("os.path:join")
    assert callable(fn)


def test_resolve_dispatch_dot_notation():
    """Test resolve_dispatch with dot notation (no colon)."""
    fn = resolve_dispatch("os.path.join")
    assert callable(fn)


def test_resolve_dispatch_non_callable():
    """Test that resolve_dispatch raises TypeError for non-callable."""
    with pytest.raises(TypeError):
        resolve_dispatch("os:path")  # os.path is a module, not callable


def test_background_handler_without_part_id_propagates_none():
    """Background dispatch without Part-Id proceeds and stores None partition."""
    captured = {}

    def fake_dispatch(**params):
        captured.update(params)
        return {"ok": True}

    module = ModuleSpec(
        name="test_module",
        package="test_module",
        transport="rest",
        routes=[
            RouteSpec(
                path="/{endpoint_id}/jobs",
                handler_type="background",
                dispatch="test_module.main:fake_dispatch",
                methods=["POST"],
                auth=False,
            ),
            RouteSpec(
                path="/{endpoint_id}/jobs/status/{task_id}",
                handler_type="task_status",
                methods=["GET"],
                auth=False,
            ),
        ],
    )
    app = FastAPI()
    with patch(
        "silvaengine_gateway.router_builder.resolve_dispatch",
        return_value=fake_dispatch,
    ):
        router = build_router_from_manifest([module], auth_provider="local")
    app.include_router(router)

    with TestClient(app) as client:
        response = client.post("/ep/jobs", json={"text": "hi"})
        assert response.status_code == 200, response.text
        task_id = response.json()["task_id"]
        status = client.get(f"/ep/jobs/status/{task_id}")
        assert status.status_code == 200, status.text
        assert status.json()["partition_key"] is None
