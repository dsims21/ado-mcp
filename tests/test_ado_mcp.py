"""Automated unit, rebalancer, multi-tenant isolation, and HTTP/auth integration tests for ado-mcp."""

from __future__ import annotations

import base64
import json
import os
import stat
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest
from mcp.server.mcpserver.exceptions import ToolError
from starlette.testclient import TestClient

from ado_mcp.ado_client import (
    ADOError,
    DEPENDENCY_PRED_REL,
    DEPENDENCY_SUCC_REL,
    HIERARCHY_CHILD_REL,
    HIERARCHY_PARENT_REL,
    build_field_patches,
    create_work_item,
    current_or_previous_sunday,
    ensure_iteration_exists,
    get_completed_state_for_type,
    get_iteration_nodes,
    hydrate_work_item,
    auth_headers,
    list_projects,
    normalize_field_format,
    patch_work_item,
    shape_work_item,
    subscribe_team_to_iteration,
)
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from ado_mcp.auth import parse_auth_tokens
from ado_mcp.context import (
    RequestADOContext,
    compute_tenant_fingerprint,
    reset_request_context,
    resolve_tenant_fingerprint,
    resolve_today,
    set_request_context,
    validate_org_name,
)
from ado_mcp.entra import EntraTokenError, EntraTokenVerifier
from ado_mcp.rebalancer import PlanStore, commit_update_set, preview_rebalance
from ado_mcp.server import (
    ado_add_comment,
    ado_batch_complete_work_items,
    ado_batch_create_work_items,
    ado_complete_work_item,
    ado_create_work_item,
    ado_get_board_state,
    ado_get_closed_items,
    ado_get_today_items,
    ado_get_week_hours_summary,
    ado_get_work_item,
    ado_list_projects,
    ado_search_work_items,
    ado_split_work_item,
    ado_update_work_item,
    create_http_app,
)


@pytest.fixture(autouse=True)
def ado_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ADO_ORG", "testorg")
    monkeypatch.setenv("ADO_PAT", "fake-pat-token")


def _make_raw_item(
    wid: int,
    title: str,
    wi_type: str = "Task",
    state: str = "New",
    iteration: str = "SampleProject\\Iteration 2",
    remaining: float = 2.0,
    estimate: float = 2.0,
    stack_rank: float = 1000.0,
    due_date: str | None = None,
    assigned_to: Any = None,
    relations: List[Dict[str, Any]] | None = None,
) -> Dict[str, Any]:
    fields: Dict[str, Any] = {
        "System.WorkItemType": wi_type,
        "System.Title": title,
        "System.State": state,
        "System.IterationPath": iteration,
        "Microsoft.VSTS.Scheduling.RemainingWork": remaining,
        "Microsoft.VSTS.Scheduling.OriginalEstimate": estimate,
        "Microsoft.VSTS.Common.StackRank": stack_rank,
        "Microsoft.VSTS.Common.Priority": 2,
        "System.Tags": "life; agile",
    }
    if due_date:
        fields["Microsoft.VSTS.Scheduling.DueDate"] = due_date
    if assigned_to is not None:
        fields["System.AssignedTo"] = assigned_to
    return {"id": wid, "fields": fields, "relations": relations or []}


def test_current_or_previous_sunday() -> None:
    # Friday Dec 11, 2026 -> Sunday Dec 6, 2026
    assert current_or_previous_sunday(date(2026, 12, 11)) == date(2026, 12, 6)
    # Sunday Dec 6, 2026 -> Sunday Dec 6, 2026
    assert current_or_previous_sunday(date(2026, 12, 6)) == date(2026, 12, 6)
    # Saturday Dec 12, 2026 -> Sunday Dec 6, 2026
    assert current_or_previous_sunday(date(2026, 12, 12)) == date(2026, 12, 6)


def test_parse_auth_tokens_and_org_validation() -> None:
    parsed = parse_auth_tokens("owner:tok1, friend1:tok2, plain_tok3, dup:tok1, ")
    assert parsed == ("tok1", "tok2", "plain_tok3")

    assert validate_org_name("contoso-dev.01_test") == "contoso-dev.01_test"
    for bad in ("", "../evil", "org..name", "org@evil.com", "org/sub", "org?x=1", "-leading-dash"):
        with pytest.raises(ValueError):
            validate_org_name(bad)


def test_assigned_to_defaults_empty_and_supports_explicit_header_and_unassign() -> None:
    captured_bodies: List[tuple[str, List[Dict[str, Any]]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_bodies.append((request.method, body))
        assigned_val = next(
            (op.get("value") for op in body if op.get("path") == "/fields/System.AssignedTo"),
            None,
        )
        return httpx.Response(200, json=_make_raw_item(42, "Item", assigned_to=assigned_val))

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # 1. Omitting assigned_to creates unassigned item (no System.AssignedTo patch op)
        created_unassigned = create_work_item(
            client, project="SampleProject", work_item_type="Task", fields={"title": "Unassigned"}
        )
        assert hydrate_work_item(created_unassigned, "SampleProject")["assigned_to"] is None
        assert not any(op["path"] == "/fields/System.AssignedTo" for op in captured_bodies[-1][1])

        # 2. Explicit assigned_to sets System.AssignedTo
        created_assigned = create_work_item(
            client,
            project="SampleProject",
            work_item_type="Task",
            fields={"title": "Assigned", "assigned_to": "Alex Rivera <alex@example.com>"},
        )
        assert (
            hydrate_work_item(created_assigned, "SampleProject")["assigned_to"]
            == "Alex Rivera <alex@example.com>"
        )
        assert {
            "op": "add",
            "path": "/fields/System.AssignedTo",
            "value": "Alex Rivera <alex@example.com>",
        } in captured_bodies[-1][1]

        # 3. Request context default (e.g. from X-ADO-Assigned-To) applies only when explicit is None
        tok = set_request_context(RequestADOContext(default_assigned_to="sam@example.com"))
        try:
            create_work_item(client, project="SampleProject", work_item_type="Task", fields={"title": "FromHeader"})
            assert {
                "op": "add",
                "path": "/fields/System.AssignedTo",
                "value": "sam@example.com",
            } in captured_bodies[-1][1]

            # Explicit "" overrides header default to leave unassigned on create
            create_work_item(
                client,
                project="SampleProject",
                work_item_type="Task",
                fields={"title": "ExplicitEmpty", "assigned_to": ""},
            )
            assert not any(op["path"] == "/fields/System.AssignedTo" for op in captured_bodies[-1][1])
        finally:
            reset_request_context(tok)

        # 4. Patching assigned_to="" removes System.AssignedTo
        patch_work_item(client, project="SampleProject", work_item_id=42, fields={"assigned_to": ""})
        assert {"op": "remove", "path": "/fields/System.AssignedTo"} in captured_bodies[-1][1]


def test_safe_reparenting_and_dependency_removal() -> None:
    captured_patches: List[List[Dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and "/wit/workitems/10" in str(request.url):
            raw = _make_raw_item(
                10,
                "My Task",
                relations=[
                    {
                        "rel": HIERARCHY_PARENT_REL,
                        "url": "https://dev.azure.com/testorg/SampleProject/_apis/wit/workItems/5",
                    },
                    {
                        "rel": DEPENDENCY_PRED_REL,
                        "url": "https://dev.azure.com/testorg/SampleProject/_apis/wit/workItems/8",
                    },
                ],
            )
            return httpx.Response(200, json=raw)
        if request.method == "PATCH" and "/wit/workitems/10" in str(request.url):
            body = json.loads(request.content.decode("utf-8"))
            captured_patches.append(body)
            return httpx.Response(200, json=_make_raw_item(10, "My Task"))
        return httpx.Response(404, json={"message": f"Unexpected {request.method} {request.url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        patch_work_item(
            client,
            project="SampleProject",
            work_item_id=10,
            parent_id=99,
            remove_predecessor_ids=[8],
            add_predecessor_ids=[12],
            add_successor_ids=[15],
        )

    assert len(captured_patches) == 1
    ops = captured_patches[0]
    # Removal indices must be in descending order: 1 then 0
    remove_paths = [op["path"] for op in ops if op["op"] == "remove"]
    assert remove_paths == ["/relations/1", "/relations/0"]
    added_rels = [op["value"]["rel"] for op in ops if op["op"] == "add" and op["path"] == "/relations/-"]
    assert HIERARCHY_PARENT_REL in added_rels
    assert DEPENDENCY_PRED_REL in added_rels
    assert DEPENDENCY_SUCC_REL in added_rels


def test_rebalance_skips_past_iterations_flags_deadlines_and_commits_dependencies(
    tmp_path: Path,
) -> None:
    store = PlanStore(str(tmp_path / "plans.json"))
    recorded_requests: List[tuple[str, str, Any]] = []
    next_id = 100

    # Iteration 1 is in the past; Iteration 2 is current week (Dec 6-12, 2026)
    nodes_response = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {
                    "startDate": "2026-11-29T00:00:00Z",
                    "finishDate": "2026-12-05T00:00:00Z",
                },
            },
            {
                "name": "Iteration 2",
                "identifier": "id-2",
                "attributes": {
                    "startDate": "2026-12-06T00:00:00Z",
                    "finishDate": "2026-12-12T00:00:00Z",
                },
            },
        ]
    }

    items = [
        _make_raw_item(1, "Big Task A", remaining=5.0, stack_rank=1000.0),
        _make_raw_item(
            2,
            "Urgent Task B",
            remaining=4.0,
            stack_rank=2000.0,
            due_date="2026-12-10T00:00:00Z",
        ),
        _make_raw_item(3, "Already Finished Task", remaining=3.0, stack_rank=3000.0),
        _make_raw_item(4, "Parent Feature", wi_type="Feature", remaining=0.0, stack_rank=500.0),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded_requests.append((request.method, url, body))

        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            found = next((i for i in items if i["id"] == wid), _make_raw_item(wid, "Unknown"))
            return httpx.Response(200, json=found)
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes_response)
        if request.method == "POST" and "/classificationnodes/Iterations" in url:
            name = body["name"]
            new_node = {"name": name, "identifier": f"id-{name}", "attributes": body["attributes"]}
            nodes_response["children"].append(new_node)
            return httpx.Response(200, json=new_node)
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={"id": body["id"]})
        if request.method == "POST" and "/wit/workitems/$" in url:
            next_id += 1
            return httpx.Response(200, json={"id": next_id, "fields": {}})
        if request.method == "PATCH" and "/wit/workitems/" in url:
            return httpx.Response(200, json={"id": 1, "fields": {}})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 5.0},
            mutations=[
                # Mark Task #3 Closed -> should not occupy capacity and should zero RemainingWork
                {"action": "update_task", "project": "SampleProject", "id": 3, "state": "Closed"},
                # Update Feature #4 title -> non-Task updates must be preserved
                {"action": "update_item", "project": "SampleProject", "id": 4, "title": "Renamed Feature"},
                # Add a new task before Task #2 (testing before_refs commit!)
                {
                    "action": "create_task",
                    "project": "SampleProject",
                    "temp_id": "NEW_PREP",
                    "title": "Prep before B",
                    "remaining_work": 1.0,
                    "before_refs": [2],
                    "parent_ref": 4,
                },
            ],
            plan_store=store,
            today=date(2026, 12, 11),
        )

        # Past Iteration 1 must NOT be scheduled into
        assert "Iteration 1" not in diff
        assert "Iteration 2" in diff
        # Task #2 gets pushed to Iteration 3 (ends 2026-12-19) past its 2026-12-10 due date -> warning!
        assert "DEADLINE RISK" in diff
        assert "State=Closed" in diff
        assert "Renamed Feature" in diff

        # Extract plan_id and commit
        plan_line = [ln for ln in diff.splitlines() if ln.startswith("Staged Plan ID:")][0]
        plan_id = plan_line.split(":")[1].strip()
        assert len(plan_id) >= 20  # 128-bit urlsafe token

        # Verify plan persisted to disk with 0600 permissions and NEVER stores raw PAT
        plans_file = tmp_path / "plans.json"
        assert stat.S_IMODE(os.stat(plans_file).st_mode) == 0o600
        assert "fake-pat-token" not in plans_file.read_text(encoding="utf-8")

        reloaded_store = PlanStore(str(plans_file))
        tenant_key = compute_tenant_fingerprint("testorg", "fake-pat-token")
        assert reloaded_store.get(plan_id, tenant_key=tenant_key) is not None

        commit_out = commit_update_set(client, plan_id, plan_store=reloaded_store)
        assert "All updates committed cleanly to Azure DevOps." in commit_out
        assert "CREATED" in commit_out

    # Verify NEW_PREP's before_refs ([2]) was committed as Dependency-Forward link
    successor_patches = [
        body
        for method, url, body in recorded_requests
        if method == "PATCH"
        and "/wit/workitems/101" in url
        and any(
            op.get("path") == "/relations/-"
            and op.get("value", {}).get("rel") == DEPENDENCY_SUCC_REL
            for op in (body or [])
        )
    ]
    assert len(successor_patches) == 1

    # Verify Feature #4 update was committed
    feat_patches = [
        body
        for method, url, body in recorded_requests
        if method == "PATCH"
        and "/wit/workitems/4" in url
        and any(op.get("path") == "/fields/System.Title" for op in (body or []))
    ]
    assert len(feat_patches) == 1


def test_rebalance_neutral_weekly_limit_and_tenant_plan_isolation(tmp_path: Path) -> None:
    store = PlanStore(str(tmp_path / "tenant_plans.json"))

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 1}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": [_make_raw_item(1, "Task A", remaining=10.0)]})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json={"children": []})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # 1. No hardcoded global weekly cap: 25h/week succeeds when global_weekly_limit is omitted
        tok_a = set_request_context(RequestADOContext(org="org-a", pat="secret-pat-a"))
        try:
            diff_ok = preview_rebalance(
                client,
                weekly_caps={"SampleProject": 25.0},
                plan_store=store,
                today=date(2026, 12, 11),
            )
            assert "Weekly Total: 25.0h/wk" in diff_ok
            plan_id = [ln for ln in diff_ok.splitlines() if ln.startswith("Staged Plan ID:")][0].split(":")[1].strip()

            # Explicit global_weekly_limit still enforces cap when supplied
            diff_err = preview_rebalance(
                client,
                weekly_caps={"SampleProject": 25.0},
                global_weekly_limit=20.0,
                plan_store=store,
                today=date(2026, 12, 11),
            )
            assert "ERROR: Sum of weekly_caps (25.0h) exceeds global_weekly_limit (20.0h)" in diff_err
        finally:
            reset_request_context(tok_a)

        # 2. Different org cannot commit Tenant A's plan
        tok_b = set_request_context(RequestADOContext(org="org-b", pat="secret-pat-b"))
        try:
            out_b = commit_update_set(client, plan_id, plan_store=store)
            assert "not found (or expired)" in out_b
        finally:
            reset_request_context(tok_b)

        # 3. Same org with different PAT also cannot commit Tenant A's plan
        tok_a2 = set_request_context(RequestADOContext(org="org-a", pat="other-pat-a"))
        try:
            out_a2 = commit_update_set(client, plan_id, plan_store=store)
            assert "not found (or expired)" in out_a2
        finally:
            reset_request_context(tok_a2)

    raw_disk = (tmp_path / "tenant_plans.json").read_text(encoding="utf-8")
    assert "secret-pat-a" not in raw_disk


def test_complete_and_split_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: List[tuple[str, str, Any]] = []
    next_id = 500

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        calls.append((request.method, url, body))

        if request.method == "GET" and "/wit/workitems/50?" in url:
            return httpx.Response(200, json=_make_raw_item(50, "Big Goal", wi_type="Task", remaining=6.0, estimate=6.0))
        if request.method == "GET" and "/wit/workitemtypes/Task/states" in url:
            return httpx.Response(
                200,
                json={
                    "value": [
                        {"name": "To Do", "category": "Proposed"},
                        {"name": "Doing", "category": "InProgress"},
                        {"name": "Done", "category": "Completed"},
                    ]
                },
            )
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(
                200,
                json={
                    "children": [
                        {
                            "name": "Iteration 2",
                            "identifier": "id-2",
                            "attributes": {
                                "startDate": "2026-12-06T00:00:00Z",
                                "finishDate": "2026-12-12T00:00:00Z",
                            },
                        }
                    ]
                },
            )
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$Task" in url:
            next_id += 1
            title = next(op["value"] for op in body if op["path"] == "/fields/System.Title")
            return httpx.Response(200, json=_make_raw_item(next_id, title))
        if request.method == "PATCH" and "/wit/workitems/50" in url:
            return httpx.Response(200, json=_make_raw_item(50, "Big Goal", state="Done", remaining=0.0))
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    orig_client = httpx.Client

    def mock_client(*args: Any, **kwargs: Any) -> httpx.Client:
        return orig_client(transport=httpx.MockTransport(handler))

    monkeypatch.setattr("ado_mcp.server.httpx.Client", mock_client)

    split_res = json.loads(
        ado_split_work_item(
            project="SampleProject",
            parent_work_item_id=50,
            subtasks=[
                {"title": "Step 1", "remaining_work": 2.0},
                {"title": "Step 2", "remaining_work": 2.0},
            ],
            chain_sequentially=True,
        )
    )
    assert split_res["status"] == "split_complete"
    assert len(split_res["created_subtasks"]) == 2

    # Second subtask must have predecessor link to first subtask (#501)
    second_create_body = [b for m, u, b in calls if m == "POST" and "/wit/workitems/$Task" in u][1]
    assert any(
        isinstance(op.get("value"), dict)
        and op["value"].get("rel") == DEPENDENCY_PRED_REL
        and op["value"].get("url", "").endswith("/501")
        for op in second_create_body
    )

    comp_res = json.loads(ado_complete_work_item(project="SampleProject", work_item_id=50, comment="All finished!"))
    assert comp_res["status"] == "completed"
    assert comp_res["applied_state"] == "Done"

    # Smoke check direct create/update tools with optional assigned_to
    cr = json.loads(ado_create_work_item(project="SampleProject", title="Quick Task"))
    assert cr["status"] == "created"
    up = json.loads(ado_update_work_item(project="SampleProject", work_item_id=50, assigned_to=""))
    assert up["status"] == "updated"


def test_http_app_fail_closed_without_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MCP_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("MCP_AUTH_TOKENS", raising=False)
    monkeypatch.delenv("MCP_REQUIRE_SERVER_TOKEN", raising=False)
    monkeypatch.delenv("MCP_ALLOW_UNAUTHENTICATED", raising=False)
    monkeypatch.delenv("ADO_TOKEN_MODE", raising=False)
    monkeypatch.delenv("ADO_ENTRA_TENANTS", raising=False)
    with pytest.raises(RuntimeError, match="MCP_AUTH_TOKENS"):
        create_http_app()


def test_http_streamable_auth_and_host_security() -> None:
    secret = "super-secret-test-token-123"
    app = create_http_app(
        auth_token=secret,
        allowed_hosts=["mcp.example.com", "127.0.0.1:*", "testserver"],
        allowed_origins=["https://claude.ai"],
    )

    with TestClient(app, base_url="http://mcp.example.com") as client:
        # 1. Public /health works without token
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        # 2. Missing auth -> 401
        r_unauth = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={"Accept": "application/json, text/event-stream"},
        )
        assert r_unauth.status_code == 401
        assert "Bearer" in r_unauth.headers.get("www-authenticate", "")

        # 3. Query string token/pat -> 400 rejected
        r_qs = client.post(
            f"/mcp?token={secret}",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        assert r_qs.status_code == 400

        r_qs_pat = client.post(
            "/orgs/myorg/mcp?pat=secretpat",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        assert r_qs_pat.status_code == 400

        # 4. Wrong token -> 401
        r_wrong = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={"Authorization": "Bearer wrong-token"},
        )
        assert r_wrong.status_code == 401

        # 5. Disallowed Host header -> 421 Misdirected Request
        r_host = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={
                "Host": "evil.attacker.com",
                "Authorization": f"Bearer {secret}",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_host.status_code == 421

        # 6. Valid Bearer token + allowed Host -> lists all 16 tools over MCP Streamable HTTP!
        r_ok = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={
                "Authorization": f"Bearer {secret}",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_ok.status_code == 200
        text = r_ok.text
        for expected_tool in (
            "ado_list_projects",
            "ado_get_board_state",
            "ado_get_today_items",
            "ado_get_week_hours_summary",
            "ado_search_work_items",
            "ado_get_closed_items",
            "ado_get_work_item",
            "ado_create_work_item",
            "ado_update_work_item",
            "ado_complete_work_item",
            "ado_batch_create_work_items",
            "ado_batch_complete_work_items",
            "ado_split_work_item",
            "ado_add_comment",
            "ado_preview_rebalance",
            "ado_commit_update_set",
        ):
            assert expected_tool in text

        # 7. Backwards-compatible X-API-Key server token also works
        r_apikey = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            headers={
                "X-API-Key": secret,
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_apikey.status_code == 200


def _decode_basic_pat(auth_header: str) -> str:
    assert auth_header.startswith("Basic ")
    decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
    assert decoded.startswith(":")
    return decoded[1:]


def test_multi_tenant_http_org_routing_revocable_tokens_and_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Remove server-side ADO credentials completely to prove zero server defaults are required!
    monkeypatch.delenv("ADO_ORG", raising=False)
    monkeypatch.delenv("ADO_PAT", raising=False)

    seen_calls: List[tuple[str, str]] = []

    def ado_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        pat = _decode_basic_pat(request.headers["Authorization"])
        # Extract org from https://dev.azure.com/<org>/_apis/projects
        org = url.split("https://dev.azure.com/")[1].split("/")[0]
        seen_calls.append((org, pat))
        return httpx.Response(
            200,
            json={"value": [{"id": f"id-{org}", "name": f"Proj-{org}-{pat}", "state": "wellFormed"}]},
        )

    orig_client = httpx.Client

    def mock_client(*args: Any, **kwargs: Any) -> httpx.Client:
        return orig_client(transport=httpx.MockTransport(ado_handler))

    monkeypatch.setattr("ado_mcp.server.httpx.Client", mock_client)

    app = create_http_app(
        auth_tokens=["alice:invite-alice-111", "bob:invite-bob-222"],
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
    )

    call_payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "ado_list_projects", "arguments": {}},
    }

    with TestClient(app, base_url="http://mcp.example.com") as client:
        # 1. Invalid org names in URL path or X-ADO-Org -> rejected (SSRF / traversal guard)
        r_traversal = client.post(
            "/orgs/..%2Fevil/mcp",
            json=call_payload,
            headers={
                "Authorization": "Bearer invite-alice-111",
                "X-API-Key": "pat-alice",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_traversal.status_code in (400, 404)

        for bad_org in ("bad@host", "org..name"):
            r_bad_path = client.post(
                f"/orgs/{bad_org}/mcp",
                json=call_payload,
                headers={
                    "Authorization": "Bearer invite-alice-111",
                    "X-API-Key": "pat-alice",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert r_bad_path.status_code == 400

        r_bad_hdr = client.post(
            "/mcp",
            json=call_payload,
            headers={
                "Authorization": "Bearer invite-alice-111",
                "X-API-Key": "pat-alice",
                "X-ADO-Org": "bad@host",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_bad_hdr.status_code == 400

        # 2. Friend A uses /orgs/org-alpha/mcp + invite-alice-111 + X-API-Key: pat-alpha
        r_a = client.post(
            "/orgs/org-alpha/mcp",
            json=call_payload,
            headers={
                "Authorization": "Bearer invite-alice-111",
                "X-API-Key": "pat-alpha",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_a.status_code == 200
        assert "Proj-org-alpha-pat-alpha" in r_a.text

        # 3. Friend B uses /mcp + X-ADO-Org + X-ADO-PAT + invite-bob-222
        r_b = client.post(
            "/mcp",
            json=call_payload,
            headers={
                "Authorization": "Bearer invite-bob-222",
                "X-ADO-Org": "org-beta",
                "X-ADO-PAT": "pat-beta",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_b.status_code == 200
        assert "Proj-org-beta-pat-beta" in r_b.text

        # 4. Missing X-API-Key PAT returns clean tool error without leaking secrets
        r_no_pat = client.post(
            "/orgs/org-alpha/mcp",
            json=call_payload,
            headers={
                "Authorization": "Bearer invite-alice-111",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_no_pat.status_code == 200
        assert "Missing required Azure DevOps credentials" in r_no_pat.text

        # 5. Concurrent interleaved requests across tenants maintain strict ContextVar isolation
        def invoke_tenant(idx: int) -> tuple[str, str, str]:
            org = f"org-t{idx % 2}"
            pat = f"pat-t{idx % 2}-{idx}"
            invite = "invite-alice-111" if idx % 2 == 0 else "invite-bob-222"
            resp = client.post(
                f"/orgs/{org}/mcp",
                json=call_payload,
                headers={
                    "Authorization": f"Bearer {invite}",
                    "X-API-Key": pat,
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert resp.status_code == 200
            return org, pat, resp.text

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(invoke_tenant, range(20)))
        for org, pat, body in results:
            assert f"Proj-{org}-{pat}" in body


def test_pat_only_mode_without_server_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ADO_ORG", raising=False)
    monkeypatch.delenv("ADO_PAT", raising=False)

    def ado_handler(request: httpx.Request) -> httpx.Response:
        pat = _decode_basic_pat(request.headers["Authorization"])
        org = str(request.url).split("https://dev.azure.com/")[1].split("/")[0]
        return httpx.Response(200, json={"value": [{"id": "1", "name": f"Direct-{org}-{pat}"}]})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(ado_handler)),
    )

    app = create_http_app(
        require_server_token=False,
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
    )
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "ado_list_projects", "arguments": {}},
    }

    with TestClient(app, base_url="http://mcp.example.com") as client:
        # Missing PAT -> 401
        r_missing = client.post(
            "/orgs/org-gamma/mcp",
            json=payload,
            headers={"Accept": "application/json, text/event-stream"},
        )
        assert r_missing.status_code == 401

        # Valid ADO PAT in Authorization: Bearer -> 200
        r_ok = client.post(
            "/orgs/org-gamma/mcp",
            json=payload,
            headers={
                "Authorization": "Bearer direct-pat-999",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_ok.status_code == 200
        assert "Direct-org-gamma-direct-pat-999" in r_ok.text


_ENTRA_TENANT = "11111111-1111-1111-1111-111111111111"
_ENTRA_OTHER_TENANT = "33333333-3333-3333-3333-333333333333"
_ENTRA_OID = "22222222-2222-2222-2222-222222222222"
_ADO_AUDIENCE = "499b84ac-1321-427f-aa17-267ca6975798"


def _rsa_material(kid: str = "test-key") -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update({"kid": kid, "use": "sig", "alg": "RS256"})
    return private_key, {"keys": [jwk]}


def _entra_token(
    private_key: Any,
    *,
    tenant: str = _ENTRA_TENANT,
    audience: str = _ADO_AUDIENCE,
    oid: str = _ENTRA_OID,
    exp: int | None = None,
    issuer: str | None = None,
    kid: str = "test-key",
) -> str:
    now = int(time.time())
    payload = {
        "iss": issuer or f"https://login.microsoftonline.com/{tenant.lower()}/v2.0",
        "aud": audience,
        "exp": now + 600 if exp is None else exp,
        "nbf": now - 30,
        "iat": now,
        "tid": tenant,
        "oid": oid,
        "sub": "pairwise-subject",
    }
    return jwt.encode(payload, private_key, algorithm="RS256", headers={"kid": kid})


def _unsigned_jwt() -> str:
    def segment(value: dict[str, Any]) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    return segment({"alg": "none", "typ": "JWT", "kid": "test-key"}) + "." + segment({"tid": _ENTRA_TENANT}) + "."


def test_entra_verifier_accepts_local_key_and_rejects_bad_tokens() -> None:
    private_key, jwks = _rsa_material()
    fetches: list[str] = []

    def fetcher(tenant: str) -> dict[str, Any]:
        fetches.append(tenant)
        return jwks

    verifier = EntraTokenVerifier([_ENTRA_TENANT.upper()], jwks_fetcher=fetcher)
    token = _entra_token(private_key)
    claims = verifier.verify(token)
    assert claims.tid == _ENTRA_TENANT
    assert claims.subject == _ENTRA_OID
    assert fetches == [_ENTRA_TENANT]

    uri_token = _entra_token(private_key, audience="https://app.vssps.visualstudio.com")
    assert verifier.verify(uri_token).subject == _ENTRA_OID
    assert fetches == [_ENTRA_TENANT]  # JWKS cache hit

    other_private, _ = _rsa_material()
    with pytest.raises(EntraTokenError):
        verifier.verify(_entra_token(other_private))
    with pytest.raises(EntraTokenError):
        verifier.verify(_entra_token(private_key, exp=int(time.time()) - 120))
    with pytest.raises(EntraTokenError):
        verifier.verify(_entra_token(private_key, audience="https://graph.microsoft.com"))
    with pytest.raises(EntraTokenError):
        verifier.verify(
            _entra_token(
                private_key,
                issuer=f"https://login.microsoftonline.com/{_ENTRA_OTHER_TENANT}/v2.0",
            )
        )
    with pytest.raises(EntraTokenError):
        verifier.verify(_unsigned_jwt())

    def forbidden_fetcher(tenant: str) -> dict[str, Any]:
        raise AssertionError(f"should not fetch JWKS for {tenant}")

    blocked = EntraTokenVerifier([_ENTRA_TENANT], jwks_fetcher=forbidden_fetcher)
    with pytest.raises(EntraTokenError):
        blocked.verify(_entra_token(private_key, tenant=_ENTRA_OTHER_TENANT))

    unknown_kid_fetches = {"count": 0}

    def counting_fetcher(tenant: str) -> dict[str, Any]:
        unknown_kid_fetches["count"] += 1
        return jwks

    refreshing = EntraTokenVerifier([_ENTRA_TENANT], jwks_fetcher=counting_fetcher)
    refreshing.verify(token)
    with pytest.raises(EntraTokenError):
        refreshing.verify(_entra_token(private_key, kid="rotated-key"))
    assert unknown_kid_fetches["count"] == 2


def test_auth_headers_use_basic_for_pat_and_bearer_for_entra() -> None:
    pat_token = set_request_context(RequestADOContext(org="contoso", pat="pat-value"))
    try:
        basic = auth_headers()
    finally:
        reset_request_context(pat_token)
    assert _decode_basic_pat(basic["Authorization"]) == "pat-value"

    bearer_token = set_request_context(
        RequestADOContext(org="contoso", pat="entra-access-token", credential_scheme="bearer", tenant_key="tid:oid")
    )
    try:
        forwarded = auth_headers()
        first = resolve_tenant_fingerprint()
        rotated = set_request_context(
            RequestADOContext(
                org="contoso",
                pat="refreshed-access-token",
                credential_scheme="bearer",
                tenant_key="tid:oid",
            )
        )
        try:
            second = resolve_tenant_fingerprint()
        finally:
            reset_request_context(rotated)
    finally:
        reset_request_context(bearer_token)

    assert forwarded["Authorization"] == "Bearer entra-access-token"
    assert first == second
    assert first != compute_tenant_fingerprint("contoso", "entra-access-token")


def test_http_entra_mode_forwards_bearer_and_keeps_invite_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ADO_ORG", raising=False)
    monkeypatch.delenv("ADO_PAT", raising=False)

    private_key, jwks = _rsa_material()
    verifier = EntraTokenVerifier([_ENTRA_TENANT], jwks_fetcher=lambda _tenant: jwks)
    seen: list[tuple[str, str]] = []

    def ado_handler(request: httpx.Request) -> httpx.Response:
        org = str(request.url).split("https://dev.azure.com/")[1].split("/")[0]
        seen.append((org, request.headers["Authorization"]))
        return httpx.Response(200, json={"value": [{"id": "1", "name": f"Proj-{org}"}]})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(ado_handler)),
    )

    app = create_http_app(
        auth_tokens=["owner:invite-token"],
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
        entra_verifier=verifier,
    )
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "ado_list_projects", "arguments": {}},
    }
    accept = {"Accept": "application/json, text/event-stream"}
    access_token = _entra_token(private_key)

    with TestClient(app, base_url="http://mcp.example.com") as client:
        claude = client.post(
            "/orgs/contoso/mcp",
            json=payload,
            headers={"Authorization": "Bearer invite-token", "X-API-Key": "pat-claude", **accept},
        )
        assert claude.status_code == 200
        assert "Proj-contoso" in claude.text
        assert _decode_basic_pat(seen[-1][1]) == "pat-claude"

        gemini = client.post(
            "/orgs/contoso/mcp",
            json=payload,
            headers={"Authorization": f"Bearer {access_token}", **accept},
        )
        assert gemini.status_code == 200
        assert "Proj-contoso" in gemini.text
        assert seen[-1] == ("contoso", f"Bearer {access_token}")

        calls_before = len(seen)
        ignored_header = client.post(
            "/mcp",
            json=payload,
            headers={
                "Authorization": f"Bearer {access_token}",
                "X-ADO-Org": "somewhere-else",
                **accept,
            },
        )
        assert ignored_header.status_code == 200
        assert "pass via URL /orgs/<org>/mcp" in ignored_header.text
        assert len(seen) == calls_before

        for bad in (
            _entra_token(private_key, exp=int(time.time()) - 120),
            _entra_token(private_key, tenant=_ENTRA_OTHER_TENANT),
            _unsigned_jwt(),
            _entra_token(_rsa_material()[0]),
        ):
            rejected = client.post(
                "/orgs/contoso/mcp",
                json=payload,
                headers={"Authorization": f"Bearer {bad}", **accept},
            )
            assert rejected.status_code == 401
        assert len(seen) == calls_before


def test_entra_mode_requires_a_tenant_allowlist() -> None:
    with pytest.raises(RuntimeError, match="ADO_ENTRA_TENANTS"):
        create_http_app(auth_token="invite-token", entra_mode=True, entra_tenants=[])
    with pytest.raises(RuntimeError, match="Invalid Entra tenant ID"):
        create_http_app(auth_token="invite-token", entra_mode=True, entra_tenants=["not-a-guid"])


def test_pat_only_mode_still_treats_non_jwt_bearer_as_pat(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ADO_ORG", raising=False)
    monkeypatch.delenv("ADO_PAT", raising=False)
    private_key, jwks = _rsa_material()

    def ado_handler(request: httpx.Request) -> httpx.Response:
        pat = _decode_basic_pat(request.headers["Authorization"])
        return httpx.Response(200, json={"value": [{"id": "1", "name": f"Direct-{pat}"}]})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(ado_handler)),
    )
    app = create_http_app(
        require_server_token=False,
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
        entra_verifier=EntraTokenVerifier([_ENTRA_TENANT], jwks_fetcher=lambda _tenant: jwks),
    )
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "ado_list_projects", "arguments": {}},
    }
    with TestClient(app, base_url="http://mcp.example.com") as client:
        ok = client.post(
            "/orgs/org-gamma/mcp",
            json=payload,
            headers={
                "Authorization": "Bearer direct-pat-999",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert ok.status_code == 200
        assert "Direct-direct-pat-999" in ok.text

        rejected = client.post(
            "/orgs/org-gamma/mcp",
            json=payload,
            headers={
                "Authorization": f"Bearer {_entra_token(private_key, audience='https://graph.microsoft.com')}",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert rejected.status_code == 401


# ---------------------------------------------------------------------------
# Regression tests for validated bug report fixes (#1-#12, Low #1/#3/#4/#5)
# ---------------------------------------------------------------------------


def _extract_plan_id(diff: str) -> str:
    line = [ln for ln in diff.splitlines() if ln.startswith("Staged Plan ID:")][0]
    return line.split(":", 1)[1].strip()


def test_commit_failure_retains_plan_and_retries_without_duplicating(tmp_path: Path) -> None:
    """Bug #1: Failed commit retains checkpointed plan; retry skips already-created items."""
    store = PlanStore(str(tmp_path / "retry_plans.json"))
    created_titles: List[str] = []
    fail_second_create = True
    next_id = 200

    nodes = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {
                    "startDate": "2026-12-06T00:00:00Z",
                    "finishDate": "2026-12-12T00:00:00Z",
                },
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id, fail_second_create
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None

        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": []})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes)
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$" in url:
            title = next(op["value"] for op in body if op["path"] == "/fields/System.Title")
            if title == "Task B" and fail_second_create:
                fail_second_create = False
                return httpx.Response(500, json={"message": "Transient ADO outage"})
            next_id += 1
            created_titles.append(title)
            return httpx.Response(200, json={"id": next_id, "fields": {"System.Title": title}})
        if request.method == "GET" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            return httpx.Response(200, json=_make_raw_item(wid, "Existing"))
        if request.method == "PATCH" and "/wit/workitems/" in url:
            return httpx.Response(200, json={"id": 201, "fields": {}})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {"action": "create_task", "project": "SampleProject", "temp_id": "T_A", "title": "Task A", "remaining_work": 2.0},
                {"action": "create_task", "project": "SampleProject", "temp_id": "T_B", "title": "Task B", "remaining_work": 2.0, "after_refs": ["T_A"]},
            ],
            plan_store=store,
            today=date(2026, 12, 10),
        )
        plan_id = _extract_plan_id(diff)

        # First commit fails on Task B, must retain plan with Task A checkpointed
        first_out = commit_update_set(client, plan_id, plan_store=store)
        assert "Errors encountered:" in first_out
        assert "checkpointed" in first_out
        tenant_key = compute_tenant_fingerprint("testorg", "fake-pat-token")
        assert store.get(plan_id, tenant_key=tenant_key) is not None
        assert created_titles == ["Task A"]

        # Retry succeeds without duplicating Task A and deletes plan upon clean completion
        retry_out = commit_update_set(client, plan_id, plan_store=store)
        assert "All updates committed cleanly" in retry_out
        assert "[SKIPPED - ALREADY CREATED]" in retry_out
        assert created_titles == ["Task A", "Task B"]
        assert store.get(plan_id, tenant_key=tenant_key) is None


def test_same_level_new_parents_created_in_topological_order(tmp_path: Path) -> None:
    """Bug #2: Same-level parents (Feature->Feature, Task->Task) are created parent-first with real links."""
    store = PlanStore(str(tmp_path / "topo_plans.json"))
    created_log: List[tuple[str, str | None]] = []
    next_id = 300

    nodes = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {
                    "startDate": "2026-12-06T00:00:00Z",
                    "finishDate": "2026-12-12T00:00:00Z",
                },
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None

        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": []})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes)
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$" in url:
            next_id += 1
            title = next(op["value"] for op in body if op["path"] == "/fields/System.Title")
            parent_url = next(
                (
                    op["value"]["url"]
                    for op in body
                    if op.get("path") == "/relations/-"
                    and op.get("value", {}).get("rel") == HIERARCHY_PARENT_REL
                ),
                None,
            )
            created_log.append((title, parent_url))
            return httpx.Response(200, json={"id": next_id, "fields": {}})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # Deliberately put child BEFORE parent in mutations list at same hierarchy level
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {"action": "create_feature", "project": "SampleProject", "temp_id": "FEAT_CHILD", "title": "Child Feature", "parent_ref": "FEAT_PARENT"},
                {"action": "create_feature", "project": "SampleProject", "temp_id": "FEAT_PARENT", "title": "Parent Feature"},
                {"action": "create_task", "project": "SampleProject", "temp_id": "TASK_CHILD", "title": "Child Task", "parent_ref": "TASK_PARENT", "remaining_work": 1.0},
                {"action": "create_task", "project": "SampleProject", "temp_id": "TASK_PARENT", "title": "Parent Task", "parent_ref": "FEAT_CHILD", "remaining_work": 1.0},
            ],
            plan_store=store,
            today=date(2026, 12, 10),
        )
        plan_id = _extract_plan_id(diff)
        out = commit_update_set(client, plan_id, plan_store=store)
        assert "All updates committed cleanly" in out

        # Verify parent-before-child ordering and real parent IDs wired on every child
        titles = [t for t, _ in created_log]
        assert titles.index("Parent Feature") < titles.index("Child Feature")
        assert titles.index("Child Feature") < titles.index("Parent Task")
        assert titles.index("Parent Task") < titles.index("Child Task")
        parent_map = dict(created_log)
        assert parent_map["Parent Feature"] is None
        assert parent_map["Child Feature"] is not None and parent_map["Child Feature"].endswith("/301")
        assert parent_map["Parent Task"] is not None and parent_map["Parent Task"].endswith("/302")
        assert parent_map["Child Task"] is not None and parent_map["Child Task"].endswith("/303")

        # Unknown and circular parent_refs are rejected during preview
        bad_ref = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {"action": "create_task", "project": "SampleProject", "temp_id": "T1", "title": "Orphan", "parent_ref": "DOES_NOT_EXIST"}
            ],
            plan_store=store,
            today=date(2026, 12, 10),
        )
        assert bad_ref.startswith("ERROR:") and "unknown parent_ref" in bad_ref

        cycle = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {"action": "create_feature", "project": "SampleProject", "temp_id": "F1", "title": "F1", "parent_ref": "F2"},
                {"action": "create_feature", "project": "SampleProject", "temp_id": "F2", "title": "F2", "parent_ref": "F1"},
            ],
            plan_store=store,
            today=date(2026, 12, 10),
        )
        assert cycle.startswith("ERROR:") and "Circular parent_ref" in cycle


def test_new_sprint_dates_never_land_in_past_and_undated_nodes_not_mutated(tmp_path: Path) -> None:
    """Bug #3: New sprint anchors on current week (matching preview); undated iterations aren't mutated."""
    store = PlanStore(str(tmp_path / "dates_plans.json"))
    created_iterations: List[Dict[str, Any]] = []
    patched_iterations: List[str] = []

    # Last sprint finished 2 Saturdays ago (Nov 28, 2026); today is Wed Dec 16, 2026
    nodes_state = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {
                    "startDate": "2026-11-22T00:00:00Z",
                    "finishDate": "2026-11-28T00:00:00Z",
                },
            },
            {
                "name": "UndatedBacklog",
                "identifier": "id-undated",
                "attributes": {},
            },
        ]
    }
    items = [_make_raw_item(1, "Work Task", remaining=3.0, iteration="SampleProject\\Iteration 1")]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None

        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 1}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes_state)
        if request.method == "POST" and "/classificationnodes/Iterations" in url:
            created_iterations.append(body)
            node = {"name": body["name"], "identifier": f"id-{body['name']}", "attributes": body["attributes"]}
            nodes_state["children"].append(node)
            return httpx.Response(200, json=node)
        if request.method == "PATCH" and "/classificationnodes/Iterations" in url:
            patched_iterations.append(url)
            return httpx.Response(200, json={})
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "PATCH" and "/wit/workitems/" in url:
            return httpx.Response(200, json={"id": 1, "fields": {}})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # 1. Existing undated node must NOT be patched with dates as a side effect
        ensure_iteration_exists(client, "SampleProject", "UndatedBacklog", today=date(2026, 12, 16))
        assert patched_iterations == []

        # 2. Explicit missing start_iteration anchors on current week (Sun Dec 13 - Sat Dec 19), NOT Nov 29
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 5.0},
            start_iteration="Sprint Current",
            plan_store=store,
            today=date(2026, 12, 16),
        )
        assert "2026-12-13 to 2026-12-19" in diff
        plan_id = _extract_plan_id(diff)
        commit_out = commit_update_set(client, plan_id, plan_store=store)
        assert "All updates committed cleanly" in commit_out

    assert len(created_iterations) == 1
    assert created_iterations[0]["name"] == "Sprint Current"
    assert created_iterations[0]["attributes"] == {
        "startDate": "2026-12-13T00:00:00Z",
        "finishDate": "2026-12-19T00:00:00Z",
    }


def test_rebalance_rejects_project_outside_weekly_caps(tmp_path: Path) -> None:
    """Bug #4: Creates referencing a project missing from weekly_caps return an explicit error."""
    store = PlanStore(str(tmp_path / "caps_plans.json"))

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": []})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json={"children": []})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        out = preview_rebalance(
            client,
            weekly_caps={"ProjectA": 5.0},
            mutations=[{"action": "create_task", "project": "TypoProject", "title": "Lost Task"}],
            plan_store=store,
            today=date(2026, 12, 10),
        )
    assert out.startswith("ERROR:")
    assert "TypoProject" in out
    assert "not in weekly_caps" in out


def test_rebalance_warns_on_oversized_tasks_zero_cap_and_global_limit(tmp_path: Path) -> None:
    """Bug #5: Oversized tasks, 0h cap, and cross-project global limit breaches emit capacity warnings."""
    store = PlanStore(str(tmp_path / "overcap_plans.json"))

    items_by_proj = {
        "ProjA": [_make_raw_item(1, "Huge A", remaining=8.0)],
        "ProjB": [_make_raw_item(2, "Huge B", remaining=7.0)],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        proj = "ProjA" if "/ProjA/" in url else "ProjB"
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items_by_proj[proj]]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items_by_proj[proj]})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json={"children": []})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # Negative cap is rejected
        neg = preview_rebalance(client, weekly_caps={"ProjA": -1.0}, plan_store=store, today=date(2026, 12, 10))
        assert neg.startswith("ERROR:") and "negative" in neg

        # Oversized tasks in both projects trigger per-project OVER CAP and GLOBAL LIMIT EXCEEDED
        diff = preview_rebalance(
            client,
            weekly_caps={"ProjA": 5.0, "ProjB": 5.0},
            global_weekly_limit=10.0,
            plan_store=store,
            today=date(2026, 12, 10),
        )
        assert "[CAPACITY WARNINGS]" in diff
        assert "OVER CAP" in diff
        assert "GLOBAL LIMIT EXCEEDED" in diff
        assert "8.0h / 5.0h (1 tasks) ⚠️ OVER CAP" in diff


def test_rebalance_close_task_preserves_completed_work_but_removed_does_not(tmp_path: Path) -> None:
    """Bug #6: Closing/completing a task logs completed_work; Removed does not."""
    store = PlanStore(str(tmp_path / "close_plans.json"))
    patches_by_id: Dict[int, List[Dict[str, Any]]] = {}

    items = [
        _make_raw_item(10, "Finished Task", remaining=3.0, estimate=4.0),
        _make_raw_item(11, "Cancelled Task", remaining=2.0, estimate=2.0),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 10}, {"id": 11}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json={"children": []})
        if request.method == "PATCH" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            patches_by_id[wid] = body
            return httpx.Response(200, json={"id": wid, "fields": {}})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 5.0},
            mutations=[
                {"action": "update_task", "project": "SampleProject", "id": 10, "state": "Closed"},
                {"action": "update_task", "project": "SampleProject", "id": 11, "state": "Removed"},
            ],
            plan_store=store,
            today=date(2026, 12, 10),
        )
        assert "Comp=4.0h" in diff
        assert "Rem=cleared" in diff
        plan_id = _extract_plan_id(diff)
        commit_out = commit_update_set(client, plan_id, plan_store=store)
        assert "All updates committed cleanly" in commit_out

    assert {"op": "remove", "path": "/fields/Microsoft.VSTS.Scheduling.RemainingWork"} in patches_by_id[10]
    assert not any(
        op["op"] == "add" and op["path"] == "/fields/Microsoft.VSTS.Scheduling.RemainingWork"
        for op in patches_by_id[10]
    )
    assert {"op": "add", "path": "/fields/Microsoft.VSTS.Scheduling.CompletedWork", "value": 4.0} in patches_by_id[10]
    assert {"op": "remove", "path": "/fields/Microsoft.VSTS.Scheduling.RemainingWork"} in patches_by_id[11]
    assert not any(op["path"] == "/fields/Microsoft.VSTS.Scheduling.CompletedWork" for op in patches_by_id[11])


def test_rebalance_deadline_warnings_for_undated_iterations(tmp_path: Path) -> None:
    """Bug #7: Tasks with due dates packed into undated iterations emit overdue/unverified warnings."""
    store = PlanStore(str(tmp_path / "undated_dl.json"))
    items = [
        _make_raw_item(1, "Past Due Task", remaining=1.0, due_date="2026-12-01T00:00:00Z"),
        _make_raw_item(2, "Upcoming Task", remaining=1.0, due_date="2026-12-20T00:00:00Z"),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 1}, {"id": 2}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json={"children": [{"name": "UndatedSprint", "attributes": {}}]})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 5.0},
            plan_store=store,
            today=date(2026, 12, 10),
        )
    assert "DEADLINE OVERDUE (UNDATED ITERATION)" in diff
    assert "DEADLINE UNVERIFIED (UNDATED ITERATION)" in diff


def test_timezone_resolution_env_header_and_tool_arg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bug #8: Timezone resolution keeps Saturday evening PT on Saturday instead of Sunday UTC."""
    # Sunday Dec 13, 2026 00:30 UTC == Saturday Dec 12, 2026 16:30 PST (America/Los_Angeles)
    sat_evening_pt_in_utc = datetime(2026, 12, 13, 0, 30, tzinfo=timezone.utc)

    monkeypatch.setenv("ADO_TIMEZONE", "UTC")
    assert resolve_today(now_utc=sat_evening_pt_in_utc) == date(2026, 12, 13)

    monkeypatch.setenv("ADO_TIMEZONE", "America/Los_Angeles")
    assert resolve_today(now_utc=sat_evening_pt_in_utc) == date(2026, 12, 12)

    # Request header context overrides server ADO_TIMEZONE
    tok = set_request_context(RequestADOContext(timezone="Pacific/Honolulu"))
    try:
        assert resolve_today(now_utc=sat_evening_pt_in_utc) == date(2026, 12, 12)
        # Explicit arg overrides request context
        assert resolve_today("Asia/Tokyo", now_utc=sat_evening_pt_in_utc) == date(2026, 12, 13)
    finally:
        reset_request_context(tok)

    # Middleware rejects invalid X-ADO-Timezone header with HTTP 400
    app = create_http_app(
        auth_token="tok-tz",
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
    )
    with TestClient(app, base_url="http://mcp.example.com") as client:
        r_bad_tz = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={
                "Authorization": "Bearer tok-tz",
                "X-ADO-Timezone": "Mars/Olympus_Mons",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r_bad_tz.status_code == 400
        assert "Invalid IANA timezone" in r_bad_tz.text


def test_sprint_subscription_uses_real_default_team_and_surfaces_warnings() -> None:
    """Bug #9: Subscription resolves real defaultTeam name and returns warning on HTTP error."""
    team_post_urls: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "GET" and "/_apis/projects/RenamedProj?" in url:
            return httpx.Response(200, json={"id": "p1", "name": "RenamedProj", "defaultTeam": {"name": "Alpha Squad"}})
        if request.method == "POST" and "/teamsettings/iterations" in url:
            team_post_urls.append(url)
            if "Alpha%20Squad" in url:
                return httpx.Response(200, json={"id": "iter-guid"})
            return httpx.Response(403, json={"message": "Missing Project and Team write scope"})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # Real defaultTeam ("Alpha Squad") is discovered and succeeds
        warn_ok = subscribe_team_to_iteration(client, "RenamedProj", "iter-guid")
        assert warn_ok is None
        assert any("Alpha%20Squad" in u for u in team_post_urls)

        # Explicit failing team surfaces warning instead of swallowing error silently
        warn_err = subscribe_team_to_iteration(client, "RenamedProj", "iter-guid", team_name="Missing Team")
        assert warn_err is not None
        assert "HTTP 403" in warn_err
        assert "Missing Project and Team write scope" in warn_err


def test_nested_iterations_flattened_and_packed_accurately(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug #10: Nested iterations (Release 1 -> Sprint 1/2) are flattened, shown, and packed."""
    store = PlanStore(str(tmp_path / "nested_plans.json"))
    nested_tree = {
        "name": "SampleProject",
        "children": [
            {
                "name": "Release 1",
                "identifier": "id-rel-1",
                "attributes": {},
                "children": [
                    {
                        "name": "Sprint 1",
                        "identifier": "id-s1",
                        "attributes": {
                            "startDate": "2026-12-06T00:00:00Z",
                            "finishDate": "2026-12-12T00:00:00Z",
                        },
                    },
                    {
                        "name": "Sprint 2",
                        "identifier": "id-s2",
                        "attributes": {
                            "startDate": "2026-12-13T00:00:00Z",
                            "finishDate": "2026-12-19T00:00:00Z",
                        },
                    },
                ],
            }
        ],
    }
    items = [_make_raw_item(1, "Nested Task", remaining=3.0, iteration="SampleProject")]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 1}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            assert "$depth=10" in url
            return httpx.Response(200, json=nested_tree)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        nodes = get_iteration_nodes(client, "SampleProject")
        assert [n["iteration_path"] for n in nodes] == [
            "SampleProject\\Release 1\\Sprint 1",
            "SampleProject\\Release 1\\Sprint 2",
        ]

        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 5.0},
            plan_store=store,
            today=date(2026, 12, 10),
        )
        assert "Release 1\\Sprint 1" in diff

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )
    board = json.loads(ado_get_board_state(["SampleProject"]))
    paths = [it["path"] for it in board["projects"]["SampleProject"]["available_iterations"]]
    assert paths == ["SampleProject\\Release 1\\Sprint 1", "SampleProject\\Release 1\\Sprint 2"]


def test_completed_state_lookup_raises_on_http_error() -> None:
    """Bug #11: HTTP errors during state lookup raise ADOError instead of falling back to 'Closed'."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"message": "Access denied"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ADOError, match="HTTP 403"):
            get_completed_state_for_type(client, "SampleProject", "Task")


def test_plan_store_thread_safety_and_fail_loud_persistence(tmp_path: Path) -> None:
    """Bug #12: Concurrent PlanStore writes don't lose plans; unwritable path fails loudly."""
    store = PlanStore(str(tmp_path / "concurrent_plans.json"))

    def write_plan(i: int) -> str:
        pid = f"plan-{i}"
        store.put(pid, {"plan_id": pid, "operations": [{"op": "noop", "i": i}]}, tenant_key="t1")
        return pid

    with ThreadPoolExecutor(max_workers=8) as pool:
        pids = list(pool.map(write_plan, range(24)))

    reloaded = PlanStore(str(tmp_path / "concurrent_plans.json"))
    for pid in pids:
        assert reloaded.get(pid, tenant_key="t1") is not None

    # Pointing PlanStore at a path whose parent is an existing regular file must fail loudly
    blocker_file = tmp_path / "not_a_dir"
    blocker_file.write_text("x", encoding="utf-8")
    broken_store = PlanStore(str(blocker_file / "plans.json"))
    with pytest.raises(RuntimeError, match="Failed to persist staged plan cache"):
        broken_store.put("p1", {"operations": []})


def test_get_work_item_surfaces_comments_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Low #1: Comments API failure is surfaced as comments_error rather than silent empty []."""

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/comments" in url:
            return httpx.Response(503, json={"message": "Comments service unavailable"})
        if "/wit/workitems/77" in url:
            return httpx.Response(200, json=_make_raw_item(77, "Item With Broken Comments"))
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )
    res = json.loads(ado_get_work_item("SampleProject", 77, include_comments=True))
    assert res["id"] == 77
    assert res["comments"] == []
    assert "HTTP 503" in res["comments_error"]


def test_mcp_tool_errors_return_is_error_true(monkeypatch: pytest.MonkeyPatch) -> None:
    """Low #3: Tool errors signal isError=true in MCP JSON-RPC results."""
    monkeypatch.delenv("ADO_ORG", raising=False)
    monkeypatch.delenv("ADO_PAT", raising=False)

    app = create_http_app(
        auth_token="tok-err",
        allowed_hosts=["mcp.example.com", "testserver"],
        allowed_origins=["https://claude.ai"],
    )
    with TestClient(app, base_url="http://mcp.example.com") as client:
        resp = client.post(
            "/orgs/org-alpha/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "ado_list_projects", "arguments": {}},
            },
            headers={
                "Authorization": "Bearer tok-err",
                "Accept": "application/json, text/event-stream",
            },
        )
        assert resp.status_code == 200
        assert '"isError":true' in resp.text
        assert "Missing required Azure DevOps credentials" in resp.text


def test_split_work_item_validates_upfront_and_reports_partial_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Low #4: Upfront validation prevents partial splits; mid-split API error reports created IDs."""
    post_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal post_count
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        if request.method == "GET" and "/wit/workitems/50?" in url:
            return httpx.Response(200, json=_make_raw_item(50, "Parent Task", remaining=4.0))
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(
                200,
                json={"children": [{"name": "Iteration 2", "identifier": "id-2", "attributes": {"startDate": "2026-12-06T00:00:00Z", "finishDate": "2026-12-12T00:00:00Z"}}]},
            )
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$Task" in url:
            post_count += 1
            title = next(op["value"] for op in body if op["path"] == "/fields/System.Title")
            if title == "Fail Second":
                return httpx.Response(500, json={"message": "ADO write error"})
            return httpx.Response(200, json=_make_raw_item(600 + post_count, title))
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Missing title on subtask #2 fails BEFORE any ADO POST is issued
    with pytest.raises(ToolError, match="missing required field 'title'"):
        ado_split_work_item(
            project="SampleProject",
            parent_work_item_id=50,
            subtasks=[{"title": "Valid First"}, {"remaining_work": 1.0}],
        )
    assert post_count == 0

    # 2. API failure on subtask #2 reports subtask #1's real created ID (#601)
    with pytest.raises(ToolError) as exc_info:
        ado_split_work_item(
            project="SampleProject",
            parent_work_item_id=50,
            subtasks=[{"title": "Created First"}, {"title": "Fail Second"}],
        )
    assert "#601" in str(exc_info.value)
    assert "Created First" in str(exc_info.value)
    assert "parent #50 was not updated" in str(exc_info.value)


def test_list_projects_follows_continuation_token() -> None:
    """Low #5: list_projects follows x-ms-continuationtoken across multiple pages."""
    seen_urls: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        seen_urls.append(url)
        if "continuationToken=page2" in url:
            return httpx.Response(200, json={"value": [{"id": "2", "name": "ProjTwo", "state": "wellFormed"}]})
        return httpx.Response(
            200,
            json={"value": [{"id": "1", "name": "ProjOne", "state": "wellFormed"}]},
            headers={"x-ms-continuationtoken": "page2"},
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        projects = list_projects(client)
    assert [p["name"] for p in projects] == ["ProjOne", "ProjTwo"]
    assert len(seen_urls) == 2


def test_markdown_description_create_across_work_item_types(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Creating Epics, Features, User Stories, Issues, and Tasks defaults description to Markdown."""
    captured: List[tuple[str, List[Dict[str, Any]]]] = []
    next_id = 700

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        body = json.loads(request.content.decode("utf-8"))
        captured.append((str(request.url), body))
        next_id += 1
        desc = next((op["value"] for op in body if op["path"] == "/fields/System.Description"), "")
        fmt = next(
            (op["value"] for op in body if op["path"] == "/multilineFieldsFormat/System.Description"),
            None,
        )
        raw = _make_raw_item(next_id, "MD Item")
        raw["fields"]["System.Description"] = desc
        if fmt:
            raw["multilineFieldsFormat"] = {"System.Description": fmt.lower()}
        return httpx.Response(200, json=raw)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *args, **kwargs: orig_client(transport=httpx.MockTransport(handler)),
    )

    md_body = "## Overview\n\n- Bullet 1\n- Bullet 2\n\n> Quoted context"
    for wi_type in ("Epic", "Feature", "User Story", "Issue", "Task"):
        res = json.loads(
            ado_create_work_item(
                project="SampleProject",
                title=f"My {wi_type}",
                work_item_type=wi_type,
                description=md_body,
            )
        )
        assert res["status"] == "created"
        assert "description" not in res["work_item"]  # slim write reply by default
        assert res["work_item"]["description_format"] == "markdown"

        _, ops = captured[-1]
        assert {"op": "add", "path": "/fields/System.Description", "value": md_body} in ops
        assert {
            "op": "add",
            "path": "/multilineFieldsFormat/System.Description",
            "value": "Markdown",
        } in ops

    # Opting into return_full_item=True returns the full description
    res_full = json.loads(
        ado_create_work_item(
            project="SampleProject",
            title="Full Task",
            work_item_type="Task",
            description=md_body,
            return_full_item=True,
        )
    )
    assert res_full["work_item"]["description"] == md_body
    assert res_full["work_item"]["description_format"] == "markdown"


def test_description_format_html_override_and_omitted_description() -> None:
    """HTML override omits /multilineFieldsFormat; omitted description never touches field format."""
    assert normalize_field_format(None) == "Markdown"
    assert normalize_field_format("markdown") == "Markdown"
    assert normalize_field_format("MARKDOWN") == "Markdown"
    assert normalize_field_format("html") == "Html"
    assert normalize_field_format("HTML") == "Html"
    with pytest.raises(ValueError, match="Invalid description_format"):
        normalize_field_format("rst")

    # 1. Explicit HTML override writes System.Description without /multilineFieldsFormat
    html_ops = build_field_patches(
        {"title": "Legacy HTML", "description": "<p>Hello</p>", "description_format": "html"}
    )
    assert {"op": "add", "path": "/fields/System.Description", "value": "<p>Hello</p>"} in html_ops
    assert not any(op["path"] == "/multilineFieldsFormat/System.Description" for op in html_ops)

    # 2. Omitting description (even with default description_format='markdown') never emits multilineFieldsFormat
    state_only_ops = build_field_patches({"state": "Active", "description_format": "markdown"})
    assert state_only_ops == [{"op": "add", "path": "/fields/System.State", "value": "Active"}]

    # 3. Invalid description_format fails fast even when description is omitted
    with pytest.raises(ValueError, match="Invalid description_format"):
        build_field_patches({"state": "Active", "description_format": "plaintext"})


def test_markdown_description_update_and_invalid_format(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ado_update_work_item defaults description updates to Markdown, allows HTML opt-out, and protects untouched items."""
    captured_patches: List[List[Dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH" and "/wit/workitems/88" in str(request.url):
            body = json.loads(request.content.decode("utf-8"))
            captured_patches.append(body)
            raw = _make_raw_item(88, "Story", wi_type="User Story")
            desc = next((op["value"] for op in body if op["path"] == "/fields/System.Description"), "")
            fmt = next(
                (op["value"] for op in body if op["path"] == "/multilineFieldsFormat/System.Description"),
                None,
            )
            raw["fields"]["System.Description"] = desc
            if fmt:
                raw["multilineFieldsFormat"] = {"System.Description": fmt.lower()}
            return httpx.Response(200, json=raw)
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {request.url}"})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *args, **kwargs: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Updating description defaults to Markdown
    res_md = json.loads(
        ado_update_work_item(
            project="SampleProject",
            work_item_id=88,
            description="# Updated\n\n- Done",
        )
    )
    assert res_md["work_item"]["description_format"] == "markdown"
    assert {
        "op": "add",
        "path": "/multilineFieldsFormat/System.Description",
        "value": "Markdown",
    } in captured_patches[-1]

    # 2. Updating description with description_format="html" omits /multilineFieldsFormat
    res_html = json.loads(
        ado_update_work_item(
            project="SampleProject",
            work_item_id=88,
            description="<div>Keep HTML</div>",
            description_format="html",
        )
    )
    assert res_html["work_item"]["description_format"] == "html"
    assert not any(
        op["path"] == "/multilineFieldsFormat/System.Description"
        for op in captured_patches[-1]
    )

    # 3. Updating non-description fields never emits /multilineFieldsFormat
    ado_update_work_item(project="SampleProject", work_item_id=88, state="Active")
    assert captured_patches[-1] == [{"op": "add", "path": "/fields/System.State", "value": "Active"}]

    # 4. Invalid format raises ToolError before sending PATCH
    patch_count_before = len(captured_patches)
    with pytest.raises(ToolError, match="Invalid description_format"):
        ado_update_work_item(
            project="SampleProject",
            work_item_id=88,
            description="Text",
            description_format="xml",
        )
    assert len(captured_patches) == patch_count_before


def test_hydrate_work_item_exposes_description_format() -> None:
    """hydrate_work_item reports description_format only when include_description=True."""
    raw_md = _make_raw_item(1, "MD Epic", wi_type="Epic")
    raw_md["fields"]["System.Description"] = "# Epic"
    raw_md["multilineFieldsFormat"] = {"System.Description": "markdown"}

    raw_html = _make_raw_item(2, "HTML Epic", wi_type="Epic")
    raw_html["fields"]["System.Description"] = "<p>Legacy</p>"

    compact = hydrate_work_item(raw_md, "SampleProject", include_description=False)
    assert "description" not in compact
    assert "description_format" not in compact

    hydrated_md = hydrate_work_item(raw_md, "SampleProject", include_description=True)
    assert hydrated_md["description"] == "# Epic"
    assert hydrated_md["description_format"] == "markdown"

    hydrated_html = hydrate_work_item(raw_html, "SampleProject", include_description=True)
    assert hydrated_html["description"] == "<p>Legacy</p>"
    assert hydrated_html["description_format"] == "html"


def test_split_work_item_description_format_and_upfront_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ado_split_work_item propagates top-level and per-subtask description_format and validates upfront."""
    captured_posts: List[List[Dict[str, Any]]] = []
    next_id = 800

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        if request.method == "GET" and "/wit/workitems/50?" in url:
            return httpx.Response(200, json=_make_raw_item(50, "Parent Feature", wi_type="Feature", remaining=0.0))
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(
                200,
                json={
                    "children": [
                        {
                            "name": "Iteration 2",
                            "identifier": "id-2",
                            "attributes": {
                                "startDate": "2026-12-06T00:00:00Z",
                                "finishDate": "2026-12-12T00:00:00Z",
                            },
                        }
                    ]
                },
            )
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$" in url:
            body = json.loads(request.content.decode("utf-8"))
            captured_posts.append(body)
            next_id += 1
            return httpx.Response(200, json=_make_raw_item(next_id, "Child"))
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *args, **kwargs: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Invalid per-subtask format fails upfront with zero writes
    with pytest.raises(ToolError, match="Invalid description_format"):
        ado_split_work_item(
            project="SampleProject",
            parent_work_item_id=50,
            subtasks=[
                {"title": "Good", "description": "- item"},
                {"title": "Bad", "description": "x", "description_format": "bbcode"},
            ],
        )
    assert len(captured_posts) == 0

    # 2. Mixed default Markdown and per-subtask HTML override
    res = json.loads(
        ado_split_work_item(
            project="SampleProject",
            parent_work_item_id=50,
            subtasks=[
                {"title": "Story MD", "work_item_type": "User Story", "description": "## Story\n- AC 1"},
                {"title": "Task HTML", "description": "<p>HTML</p>", "description_format": "html"},
                {"title": "Task No Desc"},
            ],
        )
    )
    assert res["status"] == "split_complete"
    assert len(captured_posts) == 3

    # Subtask 1: Markdown
    assert {
        "op": "add",
        "path": "/multilineFieldsFormat/System.Description",
        "value": "Markdown",
    } in captured_posts[0]
    # Subtask 2: HTML override
    assert {"op": "add", "path": "/fields/System.Description", "value": "<p>HTML</p>"} in captured_posts[1]
    assert not any(
        op["path"] == "/multilineFieldsFormat/System.Description" for op in captured_posts[1]
    )
    # Subtask 3: No description -> no description or format ops
    assert not any(
        op["path"] in ("/fields/System.Description", "/multilineFieldsFormat/System.Description")
        for op in captured_posts[2]
    )


def test_rebalance_markdown_descriptions_for_epics_stories_features_and_updates(
    tmp_path: Path,
) -> None:
    """preview_rebalance + commit_update_set support Markdown and HTML overrides for creates and updates."""
    store = PlanStore(str(tmp_path / "md_rebalance.json"))
    recorded: List[tuple[str, str, Any]] = []
    next_id = 900

    items = [
        _make_raw_item(10, "Existing Story", wi_type="User Story", remaining=0.0, stack_rank=1000.0),
        _make_raw_item(11, "Existing Task", wi_type="Task", remaining=2.0, stack_rank=2000.0),
    ]
    nodes_response = {
        "children": [
            {
                "name": "Iteration 2",
                "identifier": "id-2",
                "attributes": {
                    "startDate": "2026-12-06T00:00:00Z",
                    "finishDate": "2026-12-12T00:00:00Z",
                },
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded.append((request.method, url, body))
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes_response)
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$" in url:
            next_id += 1
            return httpx.Response(200, json={"id": next_id, "fields": {}})
        if request.method == "PATCH" and "/wit/workitems/" in url:
            return httpx.Response(200, json={"id": 10, "fields": {}})
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # 1. Invalid description_format returns structured ERROR without staging a plan
        err = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {
                    "action": "create_epic",
                    "project": "SampleProject",
                    "title": "Bad Format Epic",
                    "description": "# Nope",
                    "description_format": "asciidoc",
                }
            ],
            plan_store=store,
            today=date(2026, 12, 11),
        )
        assert err.startswith("ERROR:")
        assert "description_format" in err

        # 2. Valid create_epic, create_feature, create_user_story, create_task, and update_item
        diff = preview_rebalance(
            client,
            weekly_caps={"SampleProject": 10.0},
            mutations=[
                {
                    "action": "create_epic",
                    "project": "SampleProject",
                    "temp_id": "E1",
                    "title": "Platform Epic",
                    "description": "# Epic Goal\n\n- Milestone 1",
                },
                {
                    "action": "create_feature",
                    "project": "SampleProject",
                    "temp_id": "F1",
                    "title": "Markdown Feature",
                    "parent_ref": "E1",
                    "description": "## Feature Details",
                },
                {
                    "action": "create_user_story",
                    "project": "SampleProject",
                    "temp_id": "S1",
                    "title": "Legacy HTML Story",
                    "parent_ref": "F1",
                    "description": "<p>HTML Story</p>",
                    "description_format": "html",
                },
                {
                    "action": "create_task",
                    "project": "SampleProject",
                    "temp_id": "T1",
                    "title": "MD Task",
                    "parent_ref": "S1",
                    "remaining_work": 1.0,
                    "description": "- [ ] Step 1",
                },
                {
                    "action": "update_item",
                    "project": "SampleProject",
                    "id": 10,
                    "description": "## Rewritten in Markdown",
                },
            ],
            plan_store=store,
            today=date(2026, 12, 11),
        )
        assert "Desc(markdown)" in diff
        plan_id = [ln for ln in diff.splitlines() if ln.startswith("Staged Plan ID:")][0].split(":")[1].strip()
        commit_out = commit_update_set(client, plan_id, plan_store=store)
        assert "All updates committed cleanly to Azure DevOps." in commit_out

    creates_by_url = [
        (url, body) for method, url, body in recorded if method == "POST" and "/wit/workitems/$" in url
    ]
    assert len(creates_by_url) == 4
    epic_ops = next(body for url, body in creates_by_url if "$Epic" in url)
    feature_ops = next(body for url, body in creates_by_url if "$Feature" in url)
    story_ops = next(body for url, body in creates_by_url if "$User%20Story" in url)
    task_ops = next(body for url, body in creates_by_url if "$Task" in url)

    md_format_op = {
        "op": "add",
        "path": "/multilineFieldsFormat/System.Description",
        "value": "Markdown",
    }
    assert md_format_op in epic_ops
    assert md_format_op in feature_ops
    assert md_format_op in task_ops
    assert md_format_op not in story_ops
    assert {"op": "add", "path": "/fields/System.Description", "value": "<p>HTML Story</p>"} in story_ops

    # Verify update to Story #10 sent Markdown format op
    story_10_patches = [
        body for method, url, body in recorded if method == "PATCH" and "/wit/workitems/10?" in url
    ]
    assert len(story_10_patches) == 1
    assert md_format_op in story_10_patches[0]

    # Verify Existing Task #11 (rebalanced without description edit) did NOT emit multilineFieldsFormat
    task_11_patches = [
        body for method, url, body in recorded if method == "PATCH" and "/wit/workitems/11?" in url
    ]
    for patch_ops in task_11_patches:
        assert not any(
            op["path"] == "/multilineFieldsFormat/System.Description" for op in patch_ops
        )


def test_build_field_patches_clears_remaining_work_on_closed_states_and_never_removes_on_create() -> None:
    """TF401320 regression: closing with remaining_work=0 or clear_remaining_work emits op=remove on patch, omits on create."""
    rem_path = "/fields/Microsoft.VSTS.Scheduling.RemainingWork"
    comp_path = "/fields/Microsoft.VSTS.Scheduling.CompletedWork"

    # 1. Closed / Done / Removed (case-insensitive) + remaining_work=0 -> op=remove, preserves CompletedWork
    for closed_state in ("Closed", "closed", "Done", "Removed"):
        ops = build_field_patches(
            {"state": closed_state, "remaining_work": 0.0, "completed_work": 0.25}
        )
        assert {"op": "add", "path": "/fields/System.State", "value": closed_state} in ops
        assert {"op": "remove", "path": rem_path} in ops
        assert not any(op["op"] == "add" and op["path"] == rem_path for op in ops)
        assert {"op": "add", "path": comp_path, "value": 0.25} in ops

    # 2. Explicit clear_remaining_work=True emits op=remove even with custom completed state names
    custom_ops = build_field_patches({"state": "Completed", "clear_remaining_work": True})
    assert {"op": "remove", "path": rem_path} in custom_ops

    # 3. Create (POST) must omit RemainingWork instead of emitting op=remove
    create_ops = build_field_patches(
        {"title": "Pre-closed", "state": "Closed", "remaining_work": 0.0},
        is_create=True,
    )
    assert not any(op["path"] == rem_path for op in create_ops)

    # 4. Open state + remaining_work=0.0 still writes numeric 0.0
    open_ops = build_field_patches({"state": "Active", "remaining_work": 0.0})
    assert {"op": "add", "path": rem_path, "value": 0.0} in open_ops
    assert not any(op["op"] == "remove" and op["path"] == rem_path for op in open_ops)

    # 5. Closed state without remaining_work omits RemainingWork completely
    omit_ops = build_field_patches({"state": "Closed"})
    assert omit_ops == [{"op": "add", "path": "/fields/System.State", "value": "Closed"}]


def test_complete_and_update_work_item_clear_remaining_work_for_agile_empty_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TF401320 regression: ado_complete_work_item and ado_update_work_item clear RemainingWork via op=remove."""
    rem_path = "/fields/Microsoft.VSTS.Scheduling.RemainingWork"
    comp_path = "/fields/Microsoft.VSTS.Scheduling.CompletedWork"
    captured_patches: List[tuple[int, List[Dict[str, Any]]]] = []

    raw_items: Dict[int, Dict[str, Any]] = {
        # Task #88: RemainingWork=0.25, OriginalEstimate=0.25
        88: _make_raw_item(88, "Kitchen reset", wi_type="Task", state="New", remaining=0.25, estimate=0.25),
        # Task #89: RemainingWork=0.33, OriginalEstimate=0.33
        89: _make_raw_item(89, "Bathroom", wi_type="Task", state="New", remaining=0.33, estimate=0.33),
        # Task #90: RemainingWork explicitly 0.0 in ADO (still violates Agile EMPTY rule unless removed)
        90: _make_raw_item(90, "Zero rem task", wi_type="Task", state="Active", remaining=0.0, estimate=1.0),
        # Task #91: RemainingWork already absent/null in ADO
        91: {
            "id": 91,
            "fields": {
                "System.WorkItemType": "Task",
                "System.Title": "Already empty rem",
                "System.State": "New",
                "System.IterationPath": "Life\\Iteration 1",
            },
            "relations": [],
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "GET" and "/wit/workitemtypes/Task/states" in url:
            return httpx.Response(
                200,
                json={
                    "value": [
                        {"name": "New", "category": "Proposed"},
                        {"name": "Active", "category": "InProgress"},
                        {"name": "Closed", "category": "Completed"},
                    ]
                },
            )
        if request.method == "GET" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            return httpx.Response(200, json=raw_items[wid])
        if request.method == "PATCH" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            body = json.loads(request.content.decode("utf-8"))
            captured_patches.append((wid, body))
            # Simulate Agile EMPTY rule: reject adding any value to RemainingWork when State=Closed
            state_op = next((op for op in body if op["path"] == "/fields/System.State"), None)
            if state_op and state_op.get("value") == "Closed":
                for op in body:
                    if op["path"] == rem_path and op["op"] != "remove":
                        return httpx.Response(
                            400,
                            json={"message": "TF401320: Rule Error for field Remaining Work. Error code: InvalidNotEmpty"},
                        )
            resp_item = _make_raw_item(wid, raw_items[wid]["fields"]["System.Title"], state="Closed", remaining=0.0)
            resp_item["fields"].pop("Microsoft.VSTS.Scheduling.RemainingWork", None)
            comp_op = next((op for op in body if op["path"] == comp_path), None)
            if comp_op:
                resp_item["fields"]["Microsoft.VSTS.Scheduling.CompletedWork"] = comp_op["value"]
            return httpx.Response(200, json=resp_item)
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *args, **kwargs: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. ado_complete_work_item on Task #88: removes RemainingWork, infers CompletedWork=0.25, adds comment
    res88 = json.loads(ado_complete_work_item(project="Life", work_item_id=88, comment="Done!"))
    assert res88["status"] == "completed"
    assert res88["applied_state"] == "Closed"
    assert res88["work_item"]["remaining_work"] == 0.0
    assert res88["work_item"]["completed_work"] == 0.25
    _, ops88 = captured_patches[-1]
    assert {"op": "remove", "path": rem_path} in ops88
    assert {"op": "add", "path": comp_path, "value": 0.25} in ops88
    assert {"op": "add", "path": "/fields/System.History", "value": "Done!"} in ops88

    # 2. ado_update_work_item on Task #89 with state="Closed", remaining_work=0, completed_work=0.33
    res89 = json.loads(
        ado_update_work_item(
            project="Life",
            work_item_id=89,
            state="Closed",
            remaining_work=0,
            completed_work=0.33,
        )
    )
    assert res89["status"] == "updated"
    assert res89["work_item"]["completed_work"] == 0.33
    _, ops89 = captured_patches[-1]
    assert {"op": "remove", "path": rem_path} in ops89
    assert {"op": "add", "path": comp_path, "value": 0.33} in ops89

    # 3. ado_complete_work_item on Task #90 (explicit 0.0 stored in ADO) still removes RemainingWork
    ado_complete_work_item(project="Life", work_item_id=90, completed_work=1.5)
    _, ops90 = captured_patches[-1]
    assert {"op": "remove", "path": rem_path} in ops90
    assert {"op": "add", "path": comp_path, "value": 1.5} in ops90

    # 4. ado_complete_work_item on Task #91 (RemainingWork already absent) omits RemainingWork cleanly
    ado_complete_work_item(project="Life", work_item_id=91)
    _, ops91 = captured_patches[-1]
    assert not any(op["path"] == rem_path for op in ops91)

    # 5. ado_update_work_item with open state and remaining_work=0 still writes 0.0
    ado_update_work_item(project="Life", work_item_id=88, state="Active", remaining_work=0)
    _, ops_open = captured_patches[-1]
    assert {"op": "add", "path": rem_path, "value": 0.0} in ops_open


def test_split_work_item_clears_parent_remaining_work_when_closing_parent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Splitting a Task with update_parent_state='Closed' clears parent RemainingWork via op=remove."""
    rem_path = "/fields/Microsoft.VSTS.Scheduling.RemainingWork"
    parent_patches: List[List[Dict[str, Any]]] = []
    next_id = 950

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        url = str(request.url)
        if request.method == "GET" and "/wit/workitems/50?" in url:
            return httpx.Response(200, json=_make_raw_item(50, "Parent Task", wi_type="Task", remaining=4.0))
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(
                200,
                json={
                    "children": [
                        {
                            "name": "Iteration 2",
                            "identifier": "id-2",
                            "attributes": {
                                "startDate": "2026-12-06T00:00:00Z",
                                "finishDate": "2026-12-12T00:00:00Z",
                            },
                        }
                    ]
                },
            )
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$Task" in url:
            next_id += 1
            return httpx.Response(200, json=_make_raw_item(next_id, "Child"))
        if request.method == "PATCH" and "/wit/workitems/50" in url:
            body = json.loads(request.content.decode("utf-8"))
            parent_patches.append(body)
            return httpx.Response(200, json=_make_raw_item(50, "Parent Task", state="Closed", remaining=0.0))
        return httpx.Response(404, json={"message": f"Unhandled {request.method} {url}"})

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *args, **kwargs: orig_client(transport=httpx.MockTransport(handler)),
    )

    ado_split_work_item(
        project="SampleProject",
        parent_work_item_id=50,
        subtasks=[{"title": "Part 1", "remaining_work": 2.0}],
        update_parent_state="Closed",
        zero_parent_remaining_work=True,
    )
    assert {"op": "remove", "path": rem_path} in parent_patches[-1]
    assert not any(op["op"] == "add" and op["path"] == rem_path for op in parent_patches[-1])

    ado_split_work_item(
        project="SampleProject",
        parent_work_item_id=50,
        subtasks=[{"title": "Part 2", "remaining_work": 2.0}],
        update_parent_state="Active",
        zero_parent_remaining_work=True,
    )
    assert {"op": "add", "path": rem_path, "value": 0.0} in parent_patches[-1]


# ---------------------------------------------------------------------------
# v0.5.0 Wishlist Tests: Compact JSON, Filters, Field Projection, Unified Due Date,
# Slim Write Replies, and 6 Lightweight Workflow Tools
# ---------------------------------------------------------------------------


def _make_rich_raw_item(
    wid: int,
    title: str,
    *,
    wi_type: str = "Task",
    state: str = "New",
    iteration: str = "Life\\Iteration 2",
    area_path: str = "Life",
    remaining: float | None = 1.0,
    estimate: float | None = 1.0,
    completed: float | None = None,
    stack_rank: float = 1000.0,
    priority: int = 2,
    due_date: str | None = None,
    finish_date: str | None = None,
    target_date: str | None = None,
    tags: str | None = None,
    description: str | None = None,
    desc_format: str | None = None,
    changed_date: str | None = None,
    closed_date: str | None = None,
    comment_count: int | None = None,
    relations: List[Dict[str, Any]] | None = None,
) -> Dict[str, Any]:
    fields: Dict[str, Any] = {
        "System.WorkItemType": wi_type,
        "System.Title": title,
        "System.State": state,
        "System.IterationPath": iteration,
        "System.AreaPath": area_path,
        "Microsoft.VSTS.Common.StackRank": stack_rank,
        "Microsoft.VSTS.Common.Priority": priority,
    }
    if remaining is not None:
        fields["Microsoft.VSTS.Scheduling.RemainingWork"] = remaining
    if estimate is not None:
        fields["Microsoft.VSTS.Scheduling.OriginalEstimate"] = estimate
    if completed is not None:
        fields["Microsoft.VSTS.Scheduling.CompletedWork"] = completed
    if due_date is not None:
        fields["Microsoft.VSTS.Scheduling.DueDate"] = due_date
    if finish_date is not None:
        fields["Microsoft.VSTS.Scheduling.FinishDate"] = finish_date
    if target_date is not None:
        fields["Microsoft.VSTS.Scheduling.TargetDate"] = target_date
    if tags is not None:
        fields["System.Tags"] = tags
    if description is not None:
        fields["System.Description"] = description
    if changed_date is not None:
        fields["System.ChangedDate"] = changed_date
    if closed_date is not None:
        fields["Microsoft.VSTS.Common.ClosedDate"] = closed_date
    if comment_count is not None:
        fields["System.CommentCount"] = comment_count
    raw: Dict[str, Any] = {"id": wid, "fields": fields, "relations": relations or []}
    if desc_format:
        raw["multilineFieldsFormat"] = {"System.Description": desc_format}
    return raw


def test_compact_json_null_dropping_field_projection_and_optional_deadlines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compact JSON, null pruning, field selection, auto-description, and optional deadlines/iterations."""
    iter_calls = 0
    items = [
        _make_rich_raw_item(
            1,
            "Open Task",
            wi_type="Task",
            state="Active",
            finish_date="2026-12-18T00:00:00Z",
            tags="workout; health",
            description="## Push day\n- Bench 4x8",
            desc_format="markdown",
        ),
        _make_rich_raw_item(
            2,
            "Parent Feature",
            wi_type="Feature",
            state="New",
            remaining=0.0,
            estimate=0.0,
            target_date="2026-12-30T00:00:00Z",
        ),
    ]
    nodes = {
        "children": [
            {
                "name": "Iteration 2",
                "identifier": "id-2",
                "attributes": {
                    "startDate": "2026-12-13T00:00:00Z",
                    "finishDate": "2026-12-19T00:00:00Z",
                },
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal iter_calls
        url = str(request.url)
        if request.method == "GET" and "/_apis/projects?" in url:
            return httpx.Response(200, json={"value": [{"id": "p1", "name": "Life", "state": "wellFormed"}]})
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            iter_calls += 1
            return httpx.Response(200, json=nodes)
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Compact JSON (no indentation newlines) and default include_deadlines=False + drop_nulls=True
    raw_list = ado_list_projects()
    assert "\n" not in raw_list

    raw_board = ado_get_board_state(["Life"], timezone="UTC")
    assert "\n" not in raw_board
    assert '": ' not in raw_board
    board = json.loads(raw_board)
    assert "upcoming_deadlines" not in board
    w1, w2 = board["projects"]["Life"]["work_items"]
    assert "project" not in w1
    assert "area_path" not in w1  # omitted because area_path == project
    assert "assigned_to" not in w1  # null dropped
    assert "stack_rank" not in w1  # omitted from the default board read
    assert "children_ids" not in w1  # empty list dropped
    assert "finish_date" not in w1
    assert "deadline" not in w1
    assert w1["due_date"] == "2026-12-18"
    assert "remaining_work" not in w2  # zero work hours dropped on non-Task Feature
    assert w2["due_date"] == "2026-12-30"
    assert board["projects"]["Life"]["iteration_hour_totals"]["Life\\Iteration 2"] == 1.0

    filtered_hours = json.loads(
        ado_get_board_state(["Life"], tags=["workout"], timezone="UTC")
    )
    filtered_life = filtered_hours["projects"]["Life"]
    assert "iteration_hour_totals" not in filtered_life
    assert filtered_life["matching_remaining_hours"]["Life\\Iteration 2"] == 1.0

    iteration_only = json.loads(
        ado_get_board_state(["Life"], iteration="Iteration 2", timezone="UTC")
    )
    assert "iteration_hour_totals" in iteration_only["projects"]["Life"]
    assert "matching_remaining_hours" not in iteration_only["projects"]["Life"]

    # 2. include_deadlines=True includes sorted upcoming_deadlines using unified due_date
    board_dl = json.loads(ado_get_board_state(["Life"], include_deadlines=True, timezone="UTC"))
    assert len(board_dl["upcoming_deadlines"]) == 2
    assert board_dl["upcoming_deadlines"][0]["id"] == 1
    assert board_dl["upcoming_deadlines"][0]["due_date"] == "2026-12-18"

    # 3. include_iterations=False skips classificationnodes call and omits iteration metadata
    iter_calls_before = iter_calls
    board_no_iter = json.loads(ado_get_board_state(["Life"], include_iterations=False))
    assert iter_calls == iter_calls_before
    assert "available_iterations" not in board_no_iter["projects"]["Life"]
    assert "current_iteration" not in board_no_iter["projects"]["Life"]

    # 4. Caller-selected fields (auto-enables description when requested) + drop_nulls=False
    board_proj = json.loads(
        ado_get_board_state(
            ["Life"],
            fields=["id", "title", "due_date", "description"],
            include_iterations=False,
        )
    )
    p1, p2 = board_proj["projects"]["Life"]["work_items"]
    assert set(p1.keys()) == {"id", "title", "due_date", "description"}
    assert "Bench 4x8" in p1["description"]
    assert set(p2.keys()) == {"id", "title", "due_date"}  # empty description dropped

    board_keep_nulls = json.loads(
        ado_get_board_state(["Life"], fields=["id", "assigned_to"], drop_nulls=False, include_iterations=False)
    )
    assert board_keep_nulls["projects"]["Life"]["work_items"][0] == {"id": 1, "assigned_to": None}

    # 5. Unknown field raises ToolError
    with pytest.raises(ToolError, match="Unknown work item field"):
        ado_get_board_state(["Life"], fields=["id", "not_a_real_field"])


def test_board_state_filters_and_wiql_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Board filters: states, types, tags (any/all), iteration (@current/@previous/leaf), dates, and TF51005 fallback."""
    monkeypatch.setattr("ado_mcp.server.resolve_today", lambda tz=None: date(2026, 12, 15))
    monkeypatch.setattr("ado_mcp.ado_client.resolve_today", lambda tz=None: date(2026, 12, 15))

    seen_wiql: List[tuple[str, str]] = []
    simulate_tf51005 = False

    items = [
        _make_rich_raw_item(
            1,
            "Mom's Workout",
            state="Active",
            iteration="Life\\Iteration 2",
            finish_date="2026-12-15T00:00:00Z",
            tags="workout; urgent",
            changed_date="2026-12-15T17:00:00Z",
        ),
        _make_rich_raw_item(
            2,
            "Clean Kitchen",
            state="New",
            iteration="Life\\Iteration 2",
            finish_date="2026-12-16T00:00:00Z",
            tags="cleaning",
            changed_date="2026-12-14T12:00:00Z",
        ),
        _make_rich_raw_item(
            3,
            "Old Closed Task",
            state="Closed",
            iteration="Life\\Iteration 1",
            remaining=0.0,
            completed=1.0,
            tags="workout",
            changed_date="2026-12-15T03:00:00Z",  # Dec 14 7pm PT
            closed_date="2026-12-15T03:00:00Z",
        ),
        _make_rich_raw_item(
            4,
            "Today Closed Task",
            state="Closed",
            iteration="Life\\Iteration 2",
            remaining=0.0,
            completed=0.5,
            tags="cleaning",
            changed_date="2026-12-15T18:00:00Z",  # Dec 15 10am PT
            closed_date="2026-12-15T18:00:00Z",
        ),
    ]
    nodes = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {"startDate": "2026-12-06T00:00:00Z", "finishDate": "2026-12-12T00:00:00Z"},
            },
            {
                "name": "Iteration 2",
                "identifier": "id-2",
                "attributes": {"startDate": "2026-12-13T00:00:00Z", "finishDate": "2026-12-19T00:00:00Z"},
            },
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            q = json.loads(request.content.decode("utf-8"))["query"]
            seen_wiql.append((url, q))
            if simulate_tf51005 and "FinishDate" in q:
                return httpx.Response(400, json={"message": "TF51005: Field Microsoft.VSTS.Scheduling.FinishDate does not exist"})
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes)
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. closed_since="today" in America/Los_Angeles excludes Dec 15 03:00Z (Dec 14 7pm PT) and auto-includes done!
    res_closed_today = json.loads(
        ado_get_board_state(
            ["Life"],
            closed_since="today",
            include_iterations=False,
            timezone="America/Los_Angeles",
        )
    )
    assert [i["id"] for i in res_closed_today["projects"]["Life"]["work_items"]] == [4]
    assert "timePrecision=true" in seen_wiql[-1][0]

    # 2. tags with tag_match="all" vs "any" + single-quote WIQL escaping
    res_all = json.loads(
        ado_get_board_state(["Life"], tags=["workout", "urgent"], tag_match="all", include_iterations=False)
    )
    assert [i["id"] for i in res_all["projects"]["Life"]["work_items"]] == [1]

    res_any = json.loads(
        ado_get_board_state(["Life"], tags=["workout", "cleaning"], tag_match="any", include_iterations=False)
    )
    assert [i["id"] for i in res_any["projects"]["Life"]["work_items"]] == [1, 2]

    # 3. iteration="@previous" with include_done=True
    res_prev = json.loads(
        ado_get_board_state(["Life"], iteration="@previous", include_done=True, include_iterations=False)
    )
    assert [i["id"] for i in res_prev["projects"]["Life"]["work_items"]] == [3]

    # 4. TF51005 fallback on due_on="today" transparently retries WIQL without due clause and filters in Python
    simulate_tf51005 = True
    wiql_count_before = len(seen_wiql)
    res_due_today = json.loads(
        ado_get_board_state(["Life"], due_on="today", include_iterations=False, timezone="America/Los_Angeles")
    )
    assert len(seen_wiql) == wiql_count_before + 2  # first failed with TF51005, second succeeded
    assert [i["id"] for i in res_due_today["projects"]["Life"]["work_items"]] == [1]


def test_unified_due_date_across_types_and_clearing(monkeypatch: pytest.MonkeyPatch) -> None:
    """due_date is populated uniformly across Task/Story/Feature/Epic/Issue and clearing removes the populated field."""
    # 1. Hydration across all work item types
    raw_task = _make_rich_raw_item(1, "Tyson task", wi_type="Task", finish_date="2026-12-20T00:00:00Z")
    raw_feat = _make_rich_raw_item(2, "Tyson feat", wi_type="Feature", target_date="2026-12-25T00:00:00Z")
    raw_issue = _make_rich_raw_item(3, "Tyson issue", wi_type="Issue", due_date="2026-12-22T00:00:00Z")
    raw_both = _make_rich_raw_item(
        4, "Dual date task", wi_type="Task", finish_date="2026-12-20T00:00:00Z", target_date="2026-12-30T00:00:00Z"
    )

    h_task = hydrate_work_item(raw_task, "Life")
    h_feat = hydrate_work_item(raw_feat, "Life")
    h_issue = hydrate_work_item(raw_issue, "Life")
    h_both = hydrate_work_item(raw_both, "Life")

    assert h_task["due_date"] == "2026-12-20"
    assert "finish_date" not in h_task and "deadline" not in h_task
    assert h_feat["due_date"] == "2026-12-25"
    assert h_feat["target_date"] is None  # not duplicated when identical to due_date
    assert h_issue["due_date"] == "2026-12-22"
    assert h_both["due_date"] == "2026-12-20"
    assert h_both["target_date"] == "2026-12-30"  # kept when distinct

    # 2. Creating a Task with due_date returns due_date in the slim write reply, and clearing due_date="" removes actual field
    captured_patches: List[List[Dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        if request.method == "POST" and "/wit/workitems/$Task" in url:
            captured_patches.append(body)
            fin = next((op["value"] for op in body if op["path"] == "/fields/Microsoft.VSTS.Scheduling.FinishDate"), None)
            return httpx.Response(200, json=_make_rich_raw_item(55, "Tyson Task", wi_type="Task", finish_date=fin))
        if request.method == "GET" and "/wit/workitems/55" in url:
            # Simulate a Task that has DueDate populated in ADO from another client
            return httpx.Response(200, json=_make_rich_raw_item(55, "Tyson Task", wi_type="Task", due_date="2026-12-20T00:00:00Z"))
        if request.method == "PATCH" and "/wit/workitems/55" in url:
            captured_patches.append(body)
            return httpx.Response(200, json=_make_rich_raw_item(55, "Tyson Task", wi_type="Task"))
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    created = json.loads(ado_create_work_item(project="Life", title="Tyson Task", due_date="2026-12-20"))
    assert created["work_item"]["due_date"] == "2026-12-20"
    assert "finish_date" not in created["work_item"]
    assert "deadline" not in created["work_item"]

    cleared = json.loads(ado_update_work_item(project="Life", work_item_id=55, due_date=""))
    assert "due_date" not in cleared["work_item"]
    assert {"op": "remove", "path": "/fields/Microsoft.VSTS.Scheduling.DueDate"} in captured_patches[-1]


def test_get_today_items_morning_brief_with_timezone_and_overdue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Morning brief returns today + overdue open items with descriptions, respects tags & include_overdue."""
    monkeypatch.setattr("ado_mcp.server.resolve_today", lambda tz=None: date(2026, 12, 15))
    monkeypatch.setattr("ado_mcp.ado_client.resolve_today", lambda tz=None: date(2026, 12, 15))

    items = [
        _make_rich_raw_item(
            10,
            "Pay electric bill",
            state="Active",
            finish_date="2026-12-13T00:00:00Z",
            tags="errands",
            description="Log into portal and pay.",
            desc_format="markdown",
        ),
        _make_rich_raw_item(
            11,
            "Morning workout",
            state="New",
            finish_date="2026-12-15T00:00:00Z",
            tags="workout",
            description="- Squats 4x6\n- RDL 3x8",
            desc_format="markdown",
        ),
        _make_rich_raw_item(
            12,
            "Kitchen wipe down",
            state="New",
            finish_date="2026-12-15T00:00:00Z",
            tags="cleaning",
            description="- Counters\n- Sink",
            desc_format="markdown",
        ),
        _make_rich_raw_item(
            13,
            "Tomorrow task",
            state="New",
            finish_date="2026-12-16T00:00:00Z",
            tags="workout",
            description="Not today",
        ),
        _make_rich_raw_item(
            14,
            "Already done yesterday",
            state="Closed",
            finish_date="2026-12-14T00:00:00Z",
            tags="cleaning",
        ),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Default morning brief: overdue open (#10) sorted first + today (#11, #12), with descriptions!
    brief = json.loads(ado_get_today_items(["Life"], timezone="America/Los_Angeles"))
    assert brief["target_date"] == "2026-12-15"
    assert brief["timezone"] == "America/Los_Angeles"
    assert brief["count"] == 3
    assert [i["id"] for i in brief["items"]] == [10, 11, 12]
    assert brief["items"][0]["days_overdue"] == 2
    assert "Squats 4x6" in brief["items"][1]["description"]

    # 2. Strictly due today + tag filter ["workout", "cleaning"]
    strict = json.loads(
        ado_get_today_items(
            ["Life"],
            tags=["workout", "cleaning"],
            include_overdue=False,
            timezone="America/Los_Angeles",
        )
    )
    assert [i["id"] for i in strict["items"]] == [11, 12]

    # 3. Tomorrow preview
    tmrw = json.loads(ado_get_today_items(["Life"], date="tomorrow", include_overdue=False))
    assert [i["id"] for i in tmrw["items"]] == [13]


def test_get_week_hours_summary_single_and_multi_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Week hours summary fetches minimal fields (no $expand), returns zero items, and computes cap headroom."""
    monkeypatch.setattr("ado_mcp.server.resolve_today", lambda tz=None: date(2026, 12, 15))
    get_urls: List[str] = []

    nodes_by_proj = {
        "Life": {
            "children": [
                {
                    "name": "Iteration 1",
                    "identifier": "l1",
                    "attributes": {"startDate": "2026-12-06T00:00:00Z", "finishDate": "2026-12-12T00:00:00Z"},
                },
                {
                    "name": "Iteration 2",
                    "identifier": "l2",
                    "attributes": {"startDate": "2026-12-13T00:00:00Z", "finishDate": "2026-12-19T00:00:00Z"},
                },
                {
                    "name": "Iteration 3",
                    "identifier": "l3",
                    "attributes": {"startDate": "2026-12-20T00:00:00Z", "finishDate": "2026-12-26T00:00:00Z"},
                },
            ]
        },
        "Side": {
            "children": [
                {
                    "name": "Sprint A",
                    "identifier": "s1",
                    "attributes": {"startDate": "2026-12-13T00:00:00Z", "finishDate": "2026-12-19T00:00:00Z"},
                }
            ]
        },
    }
    items_by_proj = {
        "Life": [
            _make_rich_raw_item(1, "T1", iteration="Life\\Iteration 2", remaining=12.5),
            _make_rich_raw_item(2, "T2", iteration="Life\\Iteration 2", remaining=5.0),
            _make_rich_raw_item(3, "T3", iteration="Life\\Iteration 3", remaining=22.0),
            _make_rich_raw_item(4, "Backlog Task", iteration="Life", remaining=3.0),
            _make_rich_raw_item(5, "Closed Task", state="Closed", iteration="Life\\Iteration 2", remaining=9.0),
            _make_rich_raw_item(6, "Feature", wi_type="Feature", iteration="Life\\Iteration 2", remaining=0.0),
        ],
        "Side": [
            _make_rich_raw_item(20, "Side Task", iteration="Side\\Sprint A", remaining=6.0),
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        proj = "Side" if "/Side/" in url else "Life"
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items_by_proj[proj]]})
        if request.method == "GET" and "/wit/workitems?" in url:
            get_urls.append(url)
            return httpx.Response(200, json={"value": items_by_proj[proj]})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes_by_proj[proj])
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Single project with weekly_cap=20.0
    raw_single = ado_get_week_hours_summary(["Life"], weekly_cap=20.0, timezone="America/Los_Angeles")
    assert "work_items" not in raw_single
    assert all("$expand" not in u and "fields=" in u for u in get_urls)
    single = json.loads(raw_single)
    life = single["projects"]["Life"]
    assert life["current_iteration"] == "Life\\Iteration 2"
    assert life["backlog_hours"] == 3.0
    assert life["backlog_tasks"] == 1
    # Past Iteration 1 had 0 open tasks -> omitted by default
    assert [w["iteration"] for w in life["weeks"]] == ["Life\\Iteration 2", "Life\\Iteration 3"]
    w2, w3 = life["weeks"]
    assert w2["remaining_hours"] == 17.5 and w2["headroom"] == 2.5 and w2["over_cap"] is False
    assert w3["remaining_hours"] == 22.0 and w3["headroom"] == -2.0 and w3["over_cap"] is True

    # 2. Multi-project combined_weeks with weekly_cap=20.0 (17.5 + 6.0 = 23.5 -> over_cap!)
    multi = json.loads(
        ado_get_week_hours_summary(
            ["Life", "Side"],
            weekly_cap=20.0,
            project_caps={"Life": 15.0, "Side": 5.0},
            timezone="America/Los_Angeles",
        )
    )
    assert "combined_weeks" in multi
    curr_combined = multi["combined_weeks"][0]
    assert curr_combined["start_date"] == "2026-12-13"
    assert curr_combined["remaining_hours"] == 23.5
    assert curr_combined["headroom"] == -3.5
    assert curr_combined["over_cap"] is True


def test_search_work_items_query_tags_and_parent_fast_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Search finds parents by title/type and uses direct parent relations fast path without WIQL when parent_id is given."""
    wiql_calls = 0
    parent_raw = _make_rich_raw_item(
        500,
        "Relationships and Friends",
        wi_type="Feature",
        state="Active",
        remaining=0.0,
        relations=[
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/501"},
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/502"},
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/503"},
        ],
    )
    child_items = {
        501: _make_rich_raw_item(501, "Call Mom", tags="family", state="New"),
        502: _make_rich_raw_item(502, "Dinner with Alex", tags="friends", state="Active"),
        503: _make_rich_raw_item(503, "Old Birthday Card", tags="friends", state="Closed"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal wiql_calls
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            wiql_calls += 1
            return httpx.Response(200, json={"workItems": [{"id": 500}, {"id": 501}, {"id": 502}]})
        if request.method == "GET" and "/wit/workitems/500?" in url:
            return httpx.Response(200, json=parent_raw)
        if request.method == "GET" and "/wit/workitems?" in url:
            ids_str = url.split("ids=")[1].split("&")[0]
            wanted = [int(x) for x in ids_str.split(",")]
            pool = {500: parent_raw, **child_items}
            return httpx.Response(200, json={"value": [pool[i] for i in wanted if i in pool]})
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Fast path by parent_id: ZERO WIQL queries!
    res_children = json.loads(ado_search_work_items(["Life"], parent_id=500, tags=["friends"]))
    assert wiql_calls == 0
    assert res_children["total_matches"] == 1  # #503 excluded because include_done=False
    assert res_children["items"][0]["id"] == 502

    # 2. Fast path with include_done=True and limit=1 reports truncation
    res_trunc = json.loads(ado_search_work_items(["Life"], parent_id=500, include_done=True, limit=1))
    assert wiql_calls == 0
    assert res_trunc["total_matches"] == 3
    assert res_trunc["returned"] == 1
    assert res_trunc["truncated"] is True

    # 3. Title + work_item_types search finds parent cleanly
    res_parent = json.loads(
        ado_search_work_items(["Life"], query="Relationships", work_item_types=["Epic", "Feature"])
    )
    assert wiql_calls == 1
    assert [i["id"] for i in res_parent["items"]] == [500]


def test_board_default_omits_repeated_fields_until_requested(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Full board rows drop rank, created, changed, and assignee unless fields asks for them."""
    item = _make_rich_raw_item(7, "Owned task", stack_rank=42.0, tags="health", remaining=2.5)
    item["fields"]["System.CreatedDate"] = "2026-12-01T10:00:00Z"
    item["fields"]["System.ChangedDate"] = "2026-12-02T10:00:00Z"
    item["fields"]["System.AssignedTo"] = {
        "displayName": "Ada Lovelace",
        "uniqueName": "ada@example.com",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": 7}]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": [item]})
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    board = json.loads(ado_get_board_state(["Life"], include_iterations=False))
    row = board["projects"]["Life"]["work_items"][0]
    assert row["id"] == 7
    for key in ("stack_rank", "created_date", "changed_date", "assigned_to"):
        assert key not in row
    assert board["projects"]["Life"]["iteration_hour_totals"]["Life\\Iteration 2"] == 2.5

    selected = json.loads(
        ado_get_board_state(
            ["Life"],
            include_iterations=False,
            fields=["id", "stack_rank", "created_date", "changed_date", "assigned_to"],
        )
    )
    chosen = selected["projects"]["Life"]["work_items"][0]
    assert chosen["stack_rank"] == 42.0
    assert chosen["created_date"] == "2026-12-01T10:00:00Z"
    assert chosen["changed_date"] == "2026-12-02T10:00:00Z"
    assert chosen["assigned_to"] == "Ada Lovelace <ada@example.com>"


def test_search_results_and_children_sort_by_stack_rank(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Search rows and parent child lists come back stack-rank then id, ignoring fetch order."""
    low = _make_rich_raw_item(10, "Later", stack_rank=300.0)
    mid = _make_rich_raw_item(20, "Middle", stack_rank=200.0)
    first = _make_rich_raw_item(30, "First", stack_rank=50.0)
    pool = {10: low, 20: mid, 30: first}
    parent = _make_rich_raw_item(
        1,
        "Parent",
        wi_type="Feature",
        remaining=0.0,
        relations=[
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/20"},
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/10"},
            {"rel": HIERARCHY_CHILD_REL, "url": "https://dev.azure.com/testorg/Life/_apis/wit/workItems/30"},
        ],
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(
                200, json={"workItems": [{"id": 20}, {"id": 10}, {"id": 30}]}
            )
        if request.method == "GET" and "/wit/workitems/1?" in url:
            return httpx.Response(200, json=parent)
        if request.method == "GET" and "/wit/workitems?" in url:
            ids_str = url.split("ids=")[1].split("&")[0]
            wanted = [int(x) for x in ids_str.split(",")]
            # Reverse the batch payload so a correct result cannot come from request order.
            return httpx.Response(
                200, json={"value": [pool[i] for i in reversed(wanted) if i in pool]}
            )
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    searched = json.loads(ado_search_work_items(["Life"]))
    # stack ranks: 30=50, 20=200, 10=300
    assert [i["id"] for i in searched["items"]] == [30, 20, 10]

    children = json.loads(ado_search_work_items(["Life"], parent_id=1))
    assert [i["id"] for i in children["items"]] == [30, 20, 10]


def test_get_closed_items_with_comments_skip_zero_and_tenant_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closed items fetches comments in one call, skips CommentCount==0, preserves ContextVar in threads, and handles errors."""
    monkeypatch.setattr("ado_mcp.server.resolve_today", lambda tz=None: date(2026, 12, 15))
    monkeypatch.setattr("ado_mcp.ado_client.resolve_today", lambda tz=None: date(2026, 12, 15))

    comment_requests: List[tuple[int, str, str]] = []

    items = [
        _make_rich_raw_item(
            301,
            "Bench Press",
            state="Closed",
            iteration="Life\\Iteration 1",
            remaining=0.0,
            completed=1.0,
            tags="workout",
            closed_date="2026-12-12T18:00:00Z",
            comment_count=1,
        ),
        _make_rich_raw_item(
            302,
            "Vacuum Living Room",
            state="Closed",
            iteration="Life\\Iteration 1",
            remaining=0.0,
            completed=0.5,
            tags="cleaning",
            closed_date="2026-12-14T19:00:00Z",
            comment_count=0,  # MUST skip /comments HTTP call!
        ),
        _make_rich_raw_item(
            303,
            "Deadlift Session",
            state="Closed",
            iteration="Life\\Iteration 2",
            remaining=0.0,
            completed=1.0,
            tags="workout",
            closed_date="2026-12-15T16:30:00Z",  # Dec 15 8:30am PT
            comment_count=2,
        ),
        _make_rich_raw_item(
            304,
            "Yesterday Evening PT",
            state="Closed",
            iteration="Life\\Iteration 2",
            remaining=0.0,
            completed=0.5,
            tags="workout",
            closed_date="2026-12-15T03:00:00Z",  # Dec 14 7:00pm PT
            comment_count=1,
        ),
    ]
    nodes = {
        "children": [
            {
                "name": "Iteration 1",
                "identifier": "id-1",
                "attributes": {"startDate": "2026-12-06T00:00:00Z", "finishDate": "2026-12-12T00:00:00Z"},
            },
            {
                "name": "Iteration 2",
                "identifier": "id-2",
                "attributes": {"startDate": "2026-12-13T00:00:00Z", "finishDate": "2026-12-19T00:00:00Z"},
            },
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes)
        if request.method == "GET" and "/comments" in url:
            wid = int(url.split("/workItems/")[1].split("/")[0])
            org = url.split("https://dev.azure.com/")[1].split("/")[0]
            pat = _decode_basic_pat(request.headers["Authorization"])
            comment_requests.append((wid, org, pat))
            if wid == 304:
                return httpx.Response(503, json={"message": "Temporary comments outage"})
            return httpx.Response(
                200,
                json={
                    "comments": [
                        {
                            "id": 1,
                            "text": f"Notes for #{wid}",
                            "createdBy": {"displayName": "Daniel"},
                            "createdDate": "2026-12-15T17:00:00Z",
                        }
                    ]
                },
            )
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Verify multi-tenant ContextVar is preserved in concurrent comment fetches & CommentCount==0 skipped
    tok = set_request_context(RequestADOContext(org="tenant-retro", pat="pat-retro-secret"))
    try:
        res = json.loads(
            ado_get_closed_items(["Life"], since="7d", include_comments=True, timezone="America/Los_Angeles")
        )
    finally:
        reset_request_context(tok)

    assert res["count"] == 4
    fetched_ids = {wid for wid, _, _ in comment_requests}
    assert 302 not in fetched_ids  # CommentCount == 0 skipped!
    assert fetched_ids == {301, 303, 304}
    assert all(org == "tenant-retro" and pat == "pat-retro-secret" for _, org, pat in comment_requests)

    by_id = {it["id"]: it for it in res["items"]}
    assert by_id[301]["comments"][0]["text"] == "Notes for #301"
    assert "comments" not in by_id[302]
    assert "HTTP 503" in by_id[304]["comments_error"]

    # 2. "What closed today" in America/Los_Angeles excludes #304 (Dec 14 7pm PT) and keeps #303
    today_closed = json.loads(
        ado_get_closed_items(["Life"], since="today", include_comments=False, timezone="America/Los_Angeles")
    )
    assert [i["id"] for i in today_closed["items"]] == [303]

    # 3. iteration="@previous" without since returns all closed items from Iteration 1
    prev_closed = json.loads(
        ado_get_closed_items(["Life"], iteration="@previous", include_comments=False, timezone="America/Los_Angeles")
    )
    assert sorted(i["id"] for i in prev_closed["items"]) == [301, 302]


def test_batch_create_work_items_validation_dedup_temp_ids_and_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch create validates upfront, deduplicates iteration checks, wires temp_ids, and reports partial failures."""
    iter_get_count = 0
    created_posts: List[List[Dict[str, Any]]] = []
    next_id = 1000

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal iter_get_count, next_id
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            iter_get_count += 1
            return httpx.Response(
                200,
                json={
                    "children": [
                        {
                            "name": "Iteration 4",
                            "identifier": "id-4",
                            "attributes": {"startDate": "2026-12-20T00:00:00Z", "finishDate": "2026-12-26T00:00:00Z"},
                        }
                    ]
                },
            )
        if request.method == "POST" and "/teamsettings/iterations" in url:
            return httpx.Response(200, json={})
        if request.method == "POST" and "/wit/workitems/$" in url:
            title = next(op["value"] for op in body if op["path"] == "/fields/System.Title")
            if title == "Boom Item":
                return httpx.Response(500, json={"message": "ADO transient failure"})
            created_posts.append(body)
            next_id += 1
            fin = next((op["value"] for op in body if op["path"] == "/fields/Microsoft.VSTS.Scheduling.FinishDate"), None)
            rem = next((op["value"] for op in body if op["path"] == "/fields/Microsoft.VSTS.Scheduling.RemainingWork"), 0.0)
            raw = _make_rich_raw_item(
                next_id,
                title,
                wi_type="Task",
                iteration="Life\\Iteration 4",
                finish_date=fin,
                remaining=rem,
                description="Full body should not be echoed",
                desc_format="markdown",
            )
            return httpx.Response(200, json=raw)
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Upfront validation rejects bad item BEFORE any HTTP writes
    with pytest.raises(ToolError, match="missing required field 'title'"):
        ado_batch_create_work_items(
            project="Life",
            items=[{"title": "Good"}, {"remaining_work": 1.0}],
        )
    assert len(created_posts) == 0

    with pytest.raises(ToolError, match="unknown or forward parent_id"):
        ado_batch_create_work_items(
            project="Life",
            items=[{"title": "Child first", "parent_id": "FUTURE_PARENT"}],
        )
    assert len(created_posts) == 0

    # 2. 14-item batch (week of workouts + cleaning) ensures Iteration 4 only ONCE and wires temp_ids + chaining
    week_items: List[Dict[str, Any]] = [
        {"temp_id": "P1", "title": "Weekly Plan", "work_item_type": "User Story"},
    ]
    for day in range(1, 14):
        week_items.append(
            {
                "title": f"Routine #{day}",
                "remaining_work": 0.5,
                "due_date": f"2026-12-{10 + day:02d}",
                "parent_id": "P1",
                "description": f"- Checklist for day {day}",
            }
        )

    res = json.loads(
        ado_batch_create_work_items(
            project="Life",
            items=week_items,
            default_iteration_path="Life\\Iteration 4",
            default_tags=["routine"],
            chain_sequentially=True,
        )
    )
    assert res["status"] == "batch_created"
    assert res["count"] == 14
    assert iter_get_count == 1  # deduplicated once for the entire 14-item batch!
    assert res["created"][0]["temp_id"] == "P1"
    assert res["created"][1]["due_date"] == "2026-12-11"
    assert "description" not in res["created"][1]  # slim write reply!
    assert res["created"][1]["description_format"] == "markdown"

    # Second item wired to parent #1001 AND predecessor #1001
    second_ops = created_posts[1]
    assert any(
        isinstance(op.get("value"), dict)
        and op["value"].get("rel") == HIERARCHY_PARENT_REL
        and op["value"].get("url", "").endswith("/1001")
        for op in second_ops
    )
    assert any(
        isinstance(op.get("value"), dict)
        and op["value"].get("rel") == DEPENDENCY_PRED_REL
        and op["value"].get("url", "").endswith("/1001")
        for op in second_ops
    )

    # 3. Partial failure reports already-created IDs
    with pytest.raises(ToolError) as exc_info:
        ado_batch_create_work_items(
            project="Life",
            items=[{"title": "Created OK"}, {"title": "Boom Item"}],
        )
    assert "Created OK" in str(exc_info.value)
    assert "#1015" in str(exc_info.value)


def test_batch_complete_work_items_tf401320_caching_and_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch complete uses 1 batch GET, caches states per type, clears RemainingWork via remove, and reports partial failure."""
    rem_path = "/fields/Microsoft.VSTS.Scheduling.RemainingWork"
    comp_path = "/fields/Microsoft.VSTS.Scheduling.CompletedWork"
    batch_get_count = 0
    states_get_count = 0
    patches: Dict[int, List[Dict[str, Any]]] = {}

    raw_items = {
        201: _make_rich_raw_item(201, "Workout Mon", remaining=1.0, estimate=1.0),
        202: _make_rich_raw_item(202, "Clean Bath", remaining=0.5, estimate=0.5),
        203: _make_rich_raw_item(203, "No Rem Field", remaining=None, estimate=None),
        204: _make_rich_raw_item(204, "Will Fail Patch", remaining=1.0, estimate=1.0),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal batch_get_count, states_get_count
        url = str(request.url)
        if request.method == "GET" and "/wit/workitems?" in url:
            batch_get_count += 1
            ids_str = url.split("ids=")[1].split("&")[0]
            wanted = [int(x) for x in ids_str.split(",")]
            return httpx.Response(200, json={"value": [raw_items[i] for i in wanted if i in raw_items]})
        if request.method == "GET" and "/wit/workitemtypes/Task/states" in url:
            states_get_count += 1
            return httpx.Response(200, json={"value": [{"name": "Closed", "category": "Completed"}]})
        if request.method == "PATCH" and "/wit/workitems/" in url:
            wid = int(url.split("/wit/workitems/")[1].split("?")[0])
            if wid == 204:
                return httpx.Response(500, json={"message": "Patch rejected"})
            body = json.loads(request.content.decode("utf-8"))
            patches[wid] = body
            comp_val = next((op["value"] for op in body if op["path"] == comp_path), 0.0)
            return httpx.Response(
                200,
                json=_make_rich_raw_item(wid, raw_items[wid]["fields"]["System.Title"], state="Closed", remaining=None, completed=comp_val),
            )
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # 1. Upfront duplicate validation
    with pytest.raises(ToolError, match="Duplicate work item ID"):
        ado_batch_complete_work_items(project="Life", work_item_ids=[201], items=[{"id": 201}])

    # 2. Missing item ID fails before any PATCH
    with pytest.raises(ToolError, match="not found"):
        ado_batch_complete_work_items(project="Life", work_item_ids=[201, 9999])
    assert len(patches) == 0

    # 3. Clean batch complete mixing work_item_ids + per-item specs
    batch_get_count = 0
    states_get_count = 0
    res = json.loads(
        ado_batch_complete_work_items(
            project="Life",
            work_item_ids=[201, 203],
            items=[{"id": 202, "completed_work": 0.75, "comment": "Deep cleaned"}],
            comment="Weekly closeout",
        )
    )
    assert res["status"] == "batch_completed"
    assert res["count"] == 3
    assert batch_get_count == 1
    assert states_get_count == 1  # cached across all 3 Tasks!

    # #201: removed RemainingWork, inferred CompletedWork=1.0, default comment
    assert {"op": "remove", "path": rem_path} in patches[201]
    assert {"op": "add", "path": comp_path, "value": 1.0} in patches[201]
    assert {"op": "add", "path": "/fields/System.History", "value": "Weekly closeout"} in patches[201]
    # #202: custom CompletedWork=0.75 and custom comment
    assert {"op": "add", "path": comp_path, "value": 0.75} in patches[202]
    assert {"op": "add", "path": "/fields/System.History", "value": "Deep cleaned"} in patches[202]
    # #203: RemainingWork absent -> no remove op emitted
    assert not any(op["path"] == rem_path for op in patches[203])

    # 4. Partial failure reports already-completed IDs
    with pytest.raises(ToolError) as exc_info:
        ado_batch_complete_work_items(project="Life", work_item_ids=[201, 204])
    assert "#201" in str(exc_info.value)
    assert "Patch rejected" in str(exc_info.value)


def test_board_state_payload_size_reduction_142_items(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifies dramatic character reduction on a realistic 142-item board (unfiltered, filtered, and week summary)."""
    monkeypatch.setattr("ado_mcp.server.resolve_today", lambda tz=None: date(2026, 12, 15))
    monkeypatch.setattr("ado_mcp.ado_client.resolve_today", lambda tz=None: date(2026, 12, 15))

    raw_items = [
        _make_rich_raw_item(
            idx,
            f"Work Item #{idx} — Realistic Title",
            wi_type="Task" if idx % 4 != 0 else "User Story",
            state="New" if idx % 3 != 0 else "Active",
            iteration=f"Life\\Iteration {(idx % 4) + 1}",
            remaining=1.0 if idx % 4 != 0 else 0.0,
            estimate=1.0 if idx % 4 != 0 else 0.0,
            finish_date="2026-12-15T00:00:00Z" if idx <= 3 else (f"2026-12-{(idx % 10) + 18:02d}T00:00:00Z" if idx % 3 == 0 else None),
            tags="workout" if idx % 5 == 0 else ("cleaning" if idx % 7 == 0 else None),
            description="## Routine details\n- Step 1\n- Step 2\n- Step 3" * 4,
            desc_format="markdown",
        )
        for idx in range(1, 143)
    ]
    nodes = {
        "children": [
            {
                "name": f"Iteration {k}",
                "identifier": f"id-{k}",
                "attributes": {
                    "startDate": f"2026-12-{6 + (k - 1) * 7:02d}T00:00:00Z",
                    "finishDate": f"2026-12-{12 + (k - 1) * 7:02d}T00:00:00Z",
                },
            }
            for k in range(1, 4)
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "POST" and "/wit/wiql" in url:
            return httpx.Response(200, json={"workItems": [{"id": i["id"]} for i in raw_items]})
        if request.method == "GET" and "/wit/workitems?" in url:
            return httpx.Response(200, json={"value": raw_items})
        if request.method == "GET" and "/classificationnodes/Iterations" in url:
            return httpx.Response(200, json=nodes)
        return httpx.Response(404)

    orig_client = httpx.Client
    monkeypatch.setattr(
        "ado_mcp.server.httpx.Client",
        lambda *a, **kw: orig_client(transport=httpx.MockTransport(handler)),
    )

    # Compare legacy-like verbose payload (drop_nulls=False, include_deadlines=True, pretty-printed)
    # vs new default compact board vs morning brief vs week hours summary!
    verbose_dict = json.loads(
        ado_get_board_state(["Life"], drop_nulls=False, include_deadlines=True, timezone="UTC")
    )
    legacy_pretty_size = len(json.dumps(verbose_dict, indent=2))

    new_default_board = ado_get_board_state(["Life"], timezone="UTC")
    morning_brief = ado_get_today_items(["Life"], timezone="UTC")
    week_summary = ado_get_week_hours_summary(["Life"], weekly_cap=20.0, timezone="UTC")

    # Default unfiltered board should be >65% smaller than legacy pretty+nulls+deadlines
    assert len(new_default_board) < legacy_pretty_size * 0.35
    # Morning brief & week hours summary should each be tiny (< 3,000 chars)
    assert len(morning_brief) < 3000
    assert len(week_summary) < 1000




