"""
Azure DevOps Agile Life-Organizer & Rebalancer MCP Server (REST API v7.1)

Supports both:
  - Streamable HTTP transport (for remote hosting behind Caddy/HTTPS for Claude)
  - stdio transport (for local CLI/desktop MCP integrations)
"""

from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict
from typing import Any, Dict, List, NoReturn, Optional, Sequence

import httpx
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp

from ado_mcp import __version__
from ado_mcp.ado_client import (
    ADOError,
    classify_iteration_timeframe,
    create_work_item,
    fetch_project_items,
    fetch_raw_work_item,
    fetch_work_item_comments,
    get_ado_config,
    get_completed_state_for_type,
    get_iteration_nodes,
    hydrate_work_item,
    list_projects,
    normalize_date_input,
    normalize_field_format,
    parse_ado_date,
    patch_work_item,
)
from ado_mcp.auth import MultiTenantMCPMiddleware, parse_auth_tokens
from ado_mcp.context import resolve_today
from ado_mcp.rebalancer import commit_update_set, preview_rebalance

SERVER_INSTRUCTIONS = """
You are connected to an Azure DevOps Agile organizer & sprint rebalancer MCP server (ado-mcp).
Use these tools to help the user organize and plan their Azure DevOps boards:
1. Call ado_list_projects() if you don't know the exact project name, then ado_get_board_state(projects) to see open work, current Sunday-Saturday sprint capacity, and upcoming_deadlines.
2. For large goals or vague projects, use ado_split_work_item() to decompose a Feature, User Story, or big Task into small, actionable child Tasks (with chain_sequentially=True when order matters).
3. For quick day-to-day updates (adding a work item, setting a due date/reminder, changing assignee/priority/order, adding a progress note, or marking an item done), use ado_create_work_item, ado_update_work_item, ado_add_comment, or ado_complete_work_item.
4. For shifting schedules across weeks or adding/re-prioritizing multiple tasks while respecting weekly hour caps across Sunday-Saturday iterations, use ado_preview_rebalance() first, show the proposed diff and any deadline warnings to the user, and call ado_commit_update_set(plan_id) once approved.
5. Work item descriptions (across Epics, Features, User Stories, Issues, Tasks, etc.) use native Azure DevOps Markdown by default (`description_format="markdown"`). Write clean Markdown (headings, bullet lists, checklists, code blocks) rather than raw HTML unless the user asks for HTML (`description_format="html"`).
""".strip()

mcp = MCPServer(
    "azure-devops-rebalancer",
    title="Azure DevOps Agile Organizer",
    version=__version__,
    instructions=SERVER_INSTRUCTIONS,
)


@mcp.custom_route("/health", methods=["GET"])
async def health_check(request: Request) -> Response:
    return JSONResponse({"status": "ok", "service": "ado-mcp", "version": __version__})


def _raise_tool_error(exc: Exception) -> NoReturn:
    if isinstance(exc, ToolError):
        raise exc
    raise ToolError(f"ERROR: {exc}") from exc


@mcp.tool()
def ado_list_projects() -> str:
    """
    Lists all Azure DevOps projects accessible in the caller's Azure DevOps organization.
    Use this first if you need to discover exact project names.
    """
    try:
        org, _ = get_ado_config()
        with httpx.Client(timeout=30.0) as client:
            projects = list_projects(client)
        return json.dumps({"organization": org, "projects": projects}, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_board_state(
    projects: List[str],
    include_done: bool = False,
    include_descriptions: bool = False,
    timezone: Optional[str] = None,
) -> str:
    """
    Reads work items (Epics, Features, User Stories, Issues, Tasks), Remaining/Completed Work hours,
    StackRank, Priority, Due/Target dates, Tags, Sunday-Saturday iteration schedules, dependency links,
    and an aggregated upcoming_deadlines list across one or more ADO projects.

    Args:
        projects: Exact ADO project names (e.g., ["MyProject"]).
        include_done: If True, also includes Closed/Done/Removed items. Defaults to False.
        include_descriptions: If True, includes full System.Description (Markdown or HTML) and description_format on each item.
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles") for computing today's date,
            iteration timeframes, and deadline countdowns. Overrides X-ADO-Timezone and ADO_TIMEZONE.
    """
    try:
        org, _ = get_ado_config()
        today = resolve_today(timezone)
        with httpx.Client(timeout=30.0) as client:
            output: Dict[str, Any] = {
                "organization": org,
                "as_of_date": today.isoformat(),
                "projects": {},
                "upcoming_deadlines": [],
            }
            deadlines: List[Dict[str, Any]] = []

            for proj in projects:
                items = fetch_project_items(
                    client,
                    proj,
                    include_done=include_done,
                    include_descriptions=include_descriptions,
                )
                nodes = get_iteration_nodes(client, proj)

                iterations_detail = []
                current_iteration: Optional[str] = None
                for n in nodes:
                    attrs = n.get("attributes") or {}
                    path = n.get("iteration_path") or f"{proj}\\{n['name']}"
                    timeframe = classify_iteration_timeframe(
                        attrs.get("startDate"), attrs.get("finishDate"), today=today
                    )
                    if timeframe == "current" and current_iteration is None:
                        current_iteration = path
                    iterations_detail.append(
                        {
                            "path": path,
                            "start_date": attrs.get("startDate"),
                            "finish_date": attrs.get("finishDate"),
                            "time_frame": timeframe,
                        }
                    )

                iteration_hours: Dict[str, float] = defaultdict(float)
                for it in items:
                    if it["type"] == "Task" and it["state"] not in ("Closed", "Removed", "Done"):
                        iteration_hours[it["iteration_path"] or f"{proj}\\Backlog"] += it["remaining_work"]

                    deadline_iso = it.get("deadline") or it.get("due_date") or it.get("finish_date") or it.get("target_date")
                    if deadline_iso and it["state"] not in ("Closed", "Removed", "Done"):
                        dl_date = parse_ado_date(deadline_iso)
                        if dl_date:
                            deadlines.append(
                                {
                                    "project": proj,
                                    "id": it["id"],
                                    "type": it["type"],
                                    "title": it["title"],
                                    "state": it["state"],
                                    "deadline": dl_date.isoformat(),
                                    "days_until": (dl_date - today).days,
                                    "iteration_path": it["iteration_path"],
                                }
                            )

                output["projects"][proj] = {
                    "current_iteration": current_iteration,
                    "available_iterations": iterations_detail,
                    "iteration_hour_totals": dict(iteration_hours),
                    "work_items": items,
                }

            deadlines.sort(key=lambda d: (d["days_until"], d["id"]))
            output["upcoming_deadlines"] = deadlines

        return json.dumps(output, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_work_item(
    project: str,
    work_item_id: int,
    include_comments: bool = True,
) -> str:
    """
    Fetches full details of a single work item including its description (and description_format:
    'markdown' or 'html'), acceptance criteria, hierarchy/dependency links, dates, tags, and
    discussion comments.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        include_comments: Whether to fetch discussion comments. Defaults to True.
    """
    try:
        with httpx.Client(timeout=30.0) as client:
            raw = fetch_raw_work_item(client, project, work_item_id)
            item = hydrate_work_item(raw, project, include_description=True)
            if include_comments:
                try:
                    item["comments"] = fetch_work_item_comments(client, project, work_item_id)
                except ADOError as exc:
                    item["comments"] = []
                    item["comments_error"] = str(exc)
        return json.dumps(item, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_create_work_item(
    project: str,
    title: str,
    work_item_type: str = "Task",
    description: Optional[str] = None,
    description_format: str = "markdown",
    remaining_work: Optional[float] = None,
    original_estimate: Optional[float] = None,
    priority: Optional[int] = None,
    due_date: Optional[str] = None,
    target_date: Optional[str] = None,
    tags: Optional[List[str]] = None,
    iteration_path: Optional[str] = None,
    state: Optional[str] = None,
    parent_id: Optional[int] = None,
    predecessor_ids: Optional[List[int]] = None,
    successor_ids: Optional[List[int]] = None,
    stack_rank: Optional[float] = None,
    assigned_to: Optional[str] = None,
) -> str:
    """
    Directly creates a single Azure DevOps work item (Epic, Feature, User Story, Issue, Task, etc.)
    with optional Markdown description, hours, deadline dates (YYYY-MM-DD), priority (1-4), tags,
    assignee, parent, and dependencies.

    Args:
        project: Exact ADO project name.
        title: Work item title.
        work_item_type: e.g. "Task", "User Story", "Feature", "Epic", "Issue", "Bug".
        description: Optional detailed notes, spec, or checklist. Uses native Azure DevOps Markdown by default.
        description_format: Format for description: "markdown" (default) or "html". Applies to all work item types.
        remaining_work: Estimated hours remaining (for Tasks).
        original_estimate: Original hour estimate (defaults to remaining_work for Tasks if omitted).
        priority: Priority 1 (highest) to 4 (lowest).
        due_date: Optional due date (YYYY-MM-DD) for reminder/deadline tracking.
        target_date: Optional target date (YYYY-MM-DD), commonly used on Features/Epics/Stories.
        tags: Optional list of tags (e.g., ["errands", "health", "urgent"]).
        iteration_path: Optional full iteration path (e.g., "MyProject\\Iteration 3"). Missing iterations are created automatically.
        state: Optional initial state if different from project default.
        parent_id: Optional parent work item ID.
        predecessor_ids: Optional list of work item IDs that must finish before this item.
        successor_ids: Optional list of work item IDs that depend on this item.
        stack_rank: Optional numeric stack rank (lower = higher priority).
        assigned_to: Optional assignee display name or email (e.g., "Alex Rivera <alex@example.com>"). Omit to leave unassigned.
    """
    try:
        fields: Dict[str, Any] = {
            "title": title,
            "description": description,
            "description_format": description_format,
            "priority": priority,
            "due_date": due_date,
            "target_date": target_date,
            "tags": tags,
            "iteration_path": iteration_path,
            "state": state,
            "stack_rank": stack_rank,
            "assigned_to": assigned_to,
        }
        if remaining_work is not None:
            fields["remaining_work"] = float(remaining_work)
            if original_estimate is None and work_item_type == "Task":
                fields["original_estimate"] = float(remaining_work)
        if original_estimate is not None:
            fields["original_estimate"] = float(original_estimate)

        iter_warnings: List[str] = []
        with httpx.Client(timeout=30.0) as client:
            created = create_work_item(
                client,
                project=project,
                work_item_type=work_item_type,
                fields=fields,
                parent_id=parent_id,
                predecessor_ids=predecessor_ids,
                successor_ids=successor_ids,
                warnings=iter_warnings,
            )
            hydrated = hydrate_work_item(created, project, include_description=True)
        payload: Dict[str, Any] = {"status": "created", "work_item": hydrated}
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return json.dumps(payload, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_update_work_item(
    project: str,
    work_item_id: int,
    title: Optional[str] = None,
    state: Optional[str] = None,
    description: Optional[str] = None,
    description_format: str = "markdown",
    remaining_work: Optional[float] = None,
    completed_work: Optional[float] = None,
    original_estimate: Optional[float] = None,
    priority: Optional[int] = None,
    due_date: Optional[str] = None,
    target_date: Optional[str] = None,
    tags: Optional[List[str]] = None,
    iteration_path: Optional[str] = None,
    stack_rank: Optional[float] = None,
    assigned_to: Optional[str] = None,
    parent_id: Optional[int] = None,
    clear_parent: bool = False,
    add_predecessor_ids: Optional[List[int]] = None,
    remove_predecessor_ids: Optional[List[int]] = None,
    add_successor_ids: Optional[List[int]] = None,
    remove_successor_ids: Optional[List[int]] = None,
    comment: Optional[str] = None,
) -> str:
    """
    Directly updates any existing work item's fields, state, priority/stack_rank, dates, tags,
    assignee, parent relationship (safely replacing any prior parent), or dependency links.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        title: New title.
        state: New state (e.g., "New", "Active", "Resolved", "Closed", "Done", "Removed").
        description: New description. Uses native Azure DevOps Markdown by default (note: saving a field as Markdown in ADO is irreversible).
        description_format: Format for description when updating it: "markdown" (default) or "html". Ignored if description is omitted.
        remaining_work: Updated remaining hours (passing 0 when moving to Closed/Done/Removed clears the field to satisfy ADO process rules).
        completed_work: Updated completed hours.
        original_estimate: Updated original estimate hours.
        priority: Priority 1 (highest) to 4 (lowest).
        due_date: Due date (YYYY-MM-DD), or "" to clear.
        target_date: Target date (YYYY-MM-DD), or "" to clear.
        tags: Full replacement list of tags.
        iteration_path: Full iteration path (e.g., "MyProject\\Iteration 4").
        stack_rank: New stack rank (lower number = higher priority on board).
        assigned_to: New assignee display name or email (e.g., "Alex Rivera <alex@example.com>"), or "" to unassign.
        parent_id: New parent work item ID (replaces existing parent safely).
        clear_parent: If True, removes the existing parent link.
        add_predecessor_ids: Work item IDs to add as predecessors.
        remove_predecessor_ids: Work item IDs to unlink as predecessors.
        add_successor_ids: Work item IDs to add as successors.
        remove_successor_ids: Work item IDs to unlink as successors.
        comment: Optional progress comment appended to work item history.
    """
    try:
        fields: Dict[str, Any] = {
            "title": title,
            "state": state,
            "description": description,
            "description_format": description_format,
            "remaining_work": float(remaining_work) if remaining_work is not None else None,
            "completed_work": float(completed_work) if completed_work is not None else None,
            "original_estimate": float(original_estimate) if original_estimate is not None else None,
            "priority": priority,
            "due_date": due_date,
            "target_date": target_date,
            "tags": tags,
            "iteration_path": iteration_path,
            "stack_rank": float(stack_rank) if stack_rank is not None else None,
            "assigned_to": assigned_to,
            "comment": comment,
        }
        iter_warnings: List[str] = []
        with httpx.Client(timeout=30.0) as client:
            updated = patch_work_item(
                client,
                project=project,
                work_item_id=work_item_id,
                fields=fields,
                parent_id=parent_id,
                clear_parent=clear_parent,
                add_predecessor_ids=add_predecessor_ids,
                remove_predecessor_ids=remove_predecessor_ids,
                add_successor_ids=add_successor_ids,
                remove_successor_ids=remove_successor_ids,
                warnings=iter_warnings,
            )
            hydrated = hydrate_work_item(updated, project, include_description=True)
        payload: Dict[str, Any] = {"status": "updated", "work_item": hydrated}
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return json.dumps(payload, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_complete_work_item(
    project: str,
    work_item_id: int,
    completed_work: Optional[float] = None,
    comment: Optional[str] = None,
    done_state: Optional[str] = None,
) -> str:
    """
    Marks a work item as completed (auto-detecting 'Closed' vs 'Done' from the project's process template),
    clears RemainingWork on Tasks, optionally logs CompletedWork, and optionally adds a closing note.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        completed_work: Optional hours spent. If omitted on a Task, preserves existing CompletedWork or logs OriginalEstimate/RemainingWork.
        comment: Optional completion note.
        done_state: Optional explicit completion state override (e.g., "Closed" or "Done").
    """
    try:
        with httpx.Client(timeout=30.0) as client:
            raw = fetch_raw_work_item(client, project, work_item_id)
            current = hydrate_work_item(raw, project)
            wi_type = current.get("type") or "Task"

            target_state = done_state or get_completed_state_for_type(client, project, wi_type)
            fields: Dict[str, Any] = {"state": target_state}
            if comment:
                fields["comment"] = comment

            if wi_type == "Task":
                raw_fields = raw.get("fields") or {}
                if raw_fields.get("Microsoft.VSTS.Scheduling.RemainingWork") is not None:
                    fields["clear_remaining_work"] = True
                if completed_work is not None:
                    fields["completed_work"] = float(completed_work)
                elif current["completed_work"] == 0.0:
                    inferred = current["original_estimate"] or current["remaining_work"]
                    if inferred > 0:
                        fields["completed_work"] = inferred

            updated = patch_work_item(
                client, project, work_item_id, fields=fields, work_item_type=wi_type
            )
            hydrated = hydrate_work_item(updated, project)
        return json.dumps(
            {
                "status": "completed",
                "applied_state": target_state,
                "work_item": hydrated,
            },
            indent=2,
        )
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_split_work_item(
    project: str,
    parent_work_item_id: int,
    subtasks: List[Dict[str, Any]],
    chain_sequentially: bool = False,
    zero_parent_remaining_work: bool = True,
    update_parent_state: Optional[str] = None,
    assigned_to: Optional[str] = None,
    description_format: str = "markdown",
) -> str:
    """
    Splits a large Epic, Feature, User Story, or Task into smaller child Tasks in an Agile way.
    Links every new subtask under parent_work_item_id, optionally chains them sequentially with
    Predecessor/Successor links, and avoids double-counting hours if splitting an existing Task.

    Args:
        project: Exact ADO project name.
        parent_work_item_id: The ID of the large work item being broken down.
        subtasks: List of subtask dicts. Each supports:
            - title (required): str
            - remaining_work (optional, default 1.0): float
            - description (optional): str (Markdown by default)
            - description_format (optional): "markdown" or "html" (overrides top-level description_format)
            - priority (optional): int (1-4)
            - due_date (optional): YYYY-MM-DD
            - target_date (optional): YYYY-MM-DD
            - tags (optional): list[str]
            - iteration_path (optional): defaults to parent's iteration_path
            - work_item_type (optional, default "Task"): str
            - assigned_to (optional): str (overrides top-level assigned_to)
        chain_sequentially: If True, links subtask[i] as a predecessor of subtask[i+1].
        zero_parent_remaining_work: If True and parent is a Task with remaining_work > 0, sets parent RemainingWork to 0 so hours aren't double-counted.
        update_parent_state: Optional new state for the parent (e.g., "Active").
        assigned_to: Optional default assignee applied to created subtasks unless overridden per subtask. Omit to leave unassigned.
        description_format: Default format for subtask descriptions: "markdown" (default) or "html".
    """
    if not subtasks:
        raise ToolError("ERROR: subtasks must be a non-empty list.")

    # Validate all subtask specs upfront BEFORE making any write API calls to Azure DevOps
    normalized_specs: List[Dict[str, Any]] = []
    try:
        default_desc_fmt = normalize_field_format(description_format).lower()
        for idx, spec in enumerate(subtasks):
            if not isinstance(spec, dict):
                raise ValueError(f"Subtask at index {idx} must be an object/dict.")
            title = spec.get("title")
            if not title or not str(title).strip():
                raise ValueError(f"Subtask at index {idx} is missing required field 'title'.")
            wi_type = spec.get("work_item_type", "Task")
            rem = float(spec.get("remaining_work", 1.0)) if wi_type == "Task" else None
            orig_est = (
                float(spec.get("original_estimate", rem))
                if rem is not None
                else None
            )
            stack_rank = float(spec.get("stack_rank", float((idx + 1) * 1000)))
            sub_desc_fmt = (
                normalize_field_format(spec["description_format"]).lower()
                if spec.get("description_format") is not None
                else default_desc_fmt
            )
            if spec.get("due_date") is not None:
                normalize_date_input(spec["due_date"])
            if spec.get("target_date") is not None:
                normalize_date_input(spec["target_date"])
            normalized_specs.append(
                {
                    "spec": spec,
                    "title": str(title).strip(),
                    "wi_type": wi_type,
                    "rem": rem,
                    "orig_est": orig_est,
                    "stack_rank": stack_rank,
                    "description_format": sub_desc_fmt,
                }
            )
    except Exception as exc:
        _raise_tool_error(exc)

    created_children: List[Dict[str, Any]] = []
    iter_warnings: List[str] = []
    current_step = f"fetching parent #{parent_work_item_id}"
    try:
        with httpx.Client(timeout=30.0) as client:
            raw_parent = fetch_raw_work_item(client, project, parent_work_item_id)
            parent = hydrate_work_item(raw_parent, project)

            prev_child_id: Optional[int] = None

            for idx, item_cfg in enumerate(normalized_specs):
                spec = item_cfg["spec"]
                current_step = f"creating subtask #{idx + 1} ('{item_cfg['title']}')"
                subtask_assignee = spec["assigned_to"] if "assigned_to" in spec else assigned_to
                fields: Dict[str, Any] = {
                    "title": item_cfg["title"],
                    "description": spec.get("description"),
                    "description_format": item_cfg["description_format"],
                    "priority": spec.get("priority", parent.get("priority")),
                    "due_date": spec.get("due_date"),
                    "target_date": spec.get("target_date"),
                    "tags": spec.get("tags") if "tags" in spec else (parent.get("tags") or None),
                    "iteration_path": spec.get("iteration_path") or parent.get("iteration_path"),
                    "stack_rank": item_cfg["stack_rank"],
                    "assigned_to": subtask_assignee,
                }
                if item_cfg["rem"] is not None:
                    fields["remaining_work"] = item_cfg["rem"]
                    fields["original_estimate"] = item_cfg["orig_est"]

                preds: List[int] = list(spec.get("predecessor_ids") or [])
                if chain_sequentially and prev_child_id is not None and prev_child_id not in preds:
                    preds.append(prev_child_id)

                created = create_work_item(
                    client,
                    project=project,
                    work_item_type=item_cfg["wi_type"],
                    fields=fields,
                    parent_id=parent_work_item_id,
                    predecessor_ids=preds or None,
                    warnings=iter_warnings,
                )
                hydrated = hydrate_work_item(created, project)
                created_children.append(hydrated)
                prev_child_id = hydrated["id"]

            parent_patch: Dict[str, Any] = {}
            if update_parent_state:
                parent_patch["state"] = update_parent_state
            if (
                zero_parent_remaining_work
                and parent.get("type") == "Task"
                and parent.get("remaining_work", 0.0) > 0
            ):
                parent_patch["remaining_work"] = 0.0
            if parent_patch:
                current_step = f"updating parent #{parent_work_item_id}"
                patch_work_item(client, project, parent_work_item_id, fields=parent_patch)

        payload: Dict[str, Any] = {
            "status": "split_complete",
            "parent_id": parent_work_item_id,
            "parent_title": parent.get("title"),
            "chained_sequentially": chain_sequentially,
            "created_subtasks": created_children,
        }
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return json.dumps(payload, indent=2)
    except Exception as exc:
        if created_children:
            created_summary = ", ".join(
                f"#{c['id']} ({c['title']})" for c in created_children
            )
            raise ToolError(
                f"ERROR: Split failed while {current_step}: {exc}. "
                f"Partial writes remain in Azure DevOps: {len(created_children)} subtask(s) already created "
                f"[{created_summary}]; parent #{parent_work_item_id} was not updated."
            ) from exc
        _raise_tool_error(exc)


@mcp.tool()
def ado_add_comment(project: str, work_item_id: int, text: str) -> str:
    """
    Adds a comment/progress note to a work item's discussion history.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        text: Comment body (plain text or HTML).
    """
    try:
        with httpx.Client(timeout=30.0) as client:
            patch_work_item(client, project, work_item_id, fields={"comment": text})
        return json.dumps({"status": "comment_added", "project": project, "work_item_id": work_item_id}, indent=2)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_preview_rebalance(
    weekly_caps: Dict[str, float],
    mutations: Optional[List[Dict[str, Any]]] = None,
    global_weekly_limit: Optional[float] = None,
    start_iteration: Optional[str] = None,
    timezone: Optional[str] = None,
) -> str:
    """
    Simulates adding, updating, closing, reordering, or re-parenting work items and re-packs all open Tasks
    into 1-week Sunday-Saturday Iterations respecting dependency order and weekly hour caps.
    Automatically anchors on the current Sunday-Saturday week (skipping past iterations) and flags deadline/capacity risks.
    Caches the staged update set (scoped to the caller's tenant) and returns a human-readable diff + plan_id.

    Args:
        weekly_caps: Map of exact project name -> weekly hour budget (e.g., {"MyProject": 15.0}).
        mutations: Optional list of mutation dicts. Supported actions:
            - "create_epic" / "create_feature" / "create_user_story" / "create_story" / "create_issue" / "create_task" / "create_item":
              {action, project, title, temp_id?, work_item_type?, remaining_work?, description?,
               description_format? ("markdown" default or "html"), assigned_to?, priority?,
               due_date?, target_date?, tags?, stack_rank?, parent_ref?, after_refs?, before_refs?}
            - "update_task" / "update_item":
              {action, project, id, title?, state?, remaining_work?, completed_work?, stack_rank?,
               description?, description_format? ("markdown" default or "html"), assigned_to?,
               priority?, due_date?, target_date?, tags?, parent_ref?, clear_parent?,
               after_refs?, before_refs?}
        global_weekly_limit: Optional cross-project maximum total hours per week. Omit to use sum(weekly_caps.values()).
        start_iteration: Optional iteration name/path to anchor packing (defaults to current Sun-Sat week).
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles") for computing today's date.
    """
    try:
        with httpx.Client(timeout=30.0) as client:
            result = preview_rebalance(
                client,
                weekly_caps=weekly_caps,
                mutations=mutations,
                global_weekly_limit=global_weekly_limit,
                start_iteration=start_iteration,
                timezone=timezone,
            )
        if result.startswith("ERROR:"):
            raise ToolError(result)
        return result
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_commit_update_set(plan_id: str) -> str:
    """
    Commits a previously previewed rebalance update set (by plan_id) to Azure DevOps,
    creating missing Sunday-Saturday iterations, creating new items in parent-before-child order,
    wiring parent/dependency links, safely re-parenting, and patching states/fields/IterationPath/StackRank.
    If any operation fails, completed work is checkpointed and the plan is retained for safe retry.

    Args:
        plan_id: The staged plan_id returned by ado_preview_rebalance.
    """
    try:
        with httpx.Client(timeout=30.0) as client:
            result = commit_update_set(client, plan_id=plan_id)
        if result.startswith("ERROR:") or "\nErrors encountered:" in result:
            raise ToolError(result)
        return result
    except Exception as exc:
        _raise_tool_error(exc)


def _parse_csv_env(name: str, default: List[str]) -> List[str]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    return [v.strip() for v in raw.split(",") if v.strip()]


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off")


def create_http_app(
    *,
    host: str = "127.0.0.1",
    mcp_path: str = "/mcp",
    stateless_http: bool = True,
    auth_token: Optional[str] = None,
    auth_tokens: Optional[Sequence[str]] = None,
    require_server_token: Optional[bool] = None,
    allow_unauthenticated: bool = False,
    allowed_hosts: Optional[List[str]] = None,
    allowed_origins: Optional[List[str]] = None,
) -> ASGIApp:
    """
    Builds the Streamable HTTP ASGI app with DNS-rebinding protection, multi-tenant `/orgs/<org>/mcp`
    routing, revocable server invite-token auth, and per-request Azure DevOps credential isolation.
    """
    raw_token_entries: List[str] = []
    if auth_tokens is not None:
        raw_token_entries.extend(str(t) for t in auth_tokens)
    if auth_token is not None:
        raw_token_entries.append(auth_token)
    if auth_tokens is None and auth_token is None:
        env_multi = os.environ.get("MCP_AUTH_TOKENS", "").strip()
        env_single = os.environ.get("MCP_AUTH_TOKEN", "").strip()
        if env_multi:
            raw_token_entries.extend(env_multi.split(","))
        if env_single:
            raw_token_entries.append(env_single)

    tokens = parse_auth_tokens(raw_token_entries)

    allow_no_auth = allow_unauthenticated or _parse_bool_env("MCP_ALLOW_UNAUTHENTICATED", False)
    if require_server_token is not None:
        enforce_server_token = require_server_token
    else:
        enforce_server_token = _parse_bool_env("MCP_REQUIRE_SERVER_TOKEN", True) and not allow_no_auth

    if enforce_server_token and not tokens:
        raise RuntimeError(
            "MCP_AUTH_TOKENS (or MCP_AUTH_TOKEN) must be set when running HTTP transport "
            "(or explicitly set MCP_REQUIRE_SERVER_TOKEN=false for PAT-only multi-tenant mode, "
            "or MCP_ALLOW_UNAUTHENTICATED=true for local-only testing)."
        )

    hosts = allowed_hosts if allowed_hosts is not None else _parse_csv_env(
        "MCP_ALLOWED_HOSTS", ["127.0.0.1:*", "localhost:*"]
    )
    origins = allowed_origins if allowed_origins is not None else _parse_csv_env(
        "MCP_ALLOWED_ORIGINS", ["https://claude.ai", "http://127.0.0.1:*", "http://localhost:*"]
    )

    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=hosts,
        allowed_origins=origins,
    )

    app: ASGIApp = mcp.streamable_http_app(
        streamable_http_path=mcp_path,
        stateless_http=stateless_http,
        transport_security=security,
        host=host,
    )

    app = MultiTenantMCPMiddleware(
        app,
        expected_tokens=tokens,
        mcp_path=mcp_path,
        require_server_token=enforce_server_token,
        allow_unauthenticated=allow_no_auth,
    )

    return app


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Azure DevOps Agile Organizer & Rebalancer MCP Server")
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default=os.environ.get("MCP_TRANSPORT", "stdio"),
        help="MCP transport mode (default: $MCP_TRANSPORT or 'stdio')",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("MCP_HOST", "127.0.0.1"),
        help="Bind host for streamable-http (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("MCP_PORT", "8000")),
        help="Bind port for streamable-http (default: 8000)",
    )
    parser.add_argument(
        "--path",
        default=os.environ.get("MCP_PATH", "/mcp"),
        help="HTTP endpoint path for streamable-http (default: /mcp)",
    )
    args = parser.parse_args(argv)

    if args.transport == "stdio":
        mcp.run(transport="stdio")
        return

    stateless = _parse_bool_env("MCP_STATELESS_HTTP", True)
    app = create_http_app(
        host=args.host,
        mcp_path=args.path,
        stateless_http=stateless,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level=os.environ.get("MCP_LOG_LEVEL", "info"))


if __name__ == "__main__":
    main()
