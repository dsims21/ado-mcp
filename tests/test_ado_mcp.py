"""Automated unit, rebalancer, multi-tenant isolation, and HTTP/auth integration tests for ado-mcp."""

from __future__ import annotations

import base64
import json
import os
import stat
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
    HIERARCHY_PARENT_REL,
    build_field_patches,
    create_work_item,
    current_or_previous_sunday,
    ensure_iteration_exists,
    get_completed_state_for_type,
    get_iteration_nodes,
    hydrate_work_item,
    list_projects,
    normalize_field_format,
    patch_work_item,
    subscribe_team_to_iteration,
)
from ado_mcp.auth import parse_auth_tokens
from ado_mcp.context import (
    RequestADOContext,
    compute_tenant_fingerprint,
    reset_request_context,
    resolve_today,
    set_request_context,
    validate_org_name,
)
from ado_mcp.rebalancer import PlanStore, commit_update_set, preview_rebalance
from ado_mcp.server import (
    ado_complete_work_item,
    ado_create_work_item,
    ado_get_board_state,
    ado_get_work_item,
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

        # 6. Valid Bearer token + allowed Host -> lists all 10 tools over MCP Streamable HTTP!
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
            "ado_get_work_item",
            "ado_create_work_item",
            "ado_update_work_item",
            "ado_complete_work_item",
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
        assert res["work_item"]["description"] == md_body
        assert res["work_item"]["description_format"] == "markdown"

        _, ops = captured[-1]
        assert {"op": "add", "path": "/fields/System.Description", "value": md_body} in ops
        assert {
            "op": "add",
            "path": "/multilineFieldsFormat/System.Description",
            "value": "Markdown",
        } in ops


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



