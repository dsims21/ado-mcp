"""Automated unit, rebalancer, multi-tenant isolation, and HTTP/auth integration tests for ado-mcp."""

from __future__ import annotations

import base64
import json
import os
import stat
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest
from starlette.testclient import TestClient

from ado_mcp.ado_client import (
    DEPENDENCY_PRED_REL,
    DEPENDENCY_SUCC_REL,
    HIERARCHY_PARENT_REL,
    create_work_item,
    current_or_previous_sunday,
    hydrate_work_item,
    patch_work_item,
)
from ado_mcp.auth import parse_auth_tokens
from ado_mcp.context import (
    RequestADOContext,
    compute_tenant_fingerprint,
    reset_request_context,
    set_request_context,
    validate_org_name,
)
from ado_mcp.rebalancer import PlanStore, commit_update_set, preview_rebalance
from ado_mcp.server import (
    ado_complete_work_item,
    ado_create_work_item,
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
