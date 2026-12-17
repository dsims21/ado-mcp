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
    BOARD_DEFAULT_OMITTED_FIELDS,
    DEFAULT_CLOSED_FIELDS,
    DEFAULT_SEARCH_FIELDS,
    _resolve_iteration_filter,
    classify_iteration_timeframe,
    create_work_item,
    ensure_iteration_exists,
    fetch_children_items,
    fetch_comments_batch,
    fetch_open_task_hours,
    fetch_raw_work_item,
    fetch_work_item_comments,
    fetch_work_items_by_ids,
    filter_hydrated_items,
    format_write_summary,
    get_ado_config,
    get_completed_state_for_type,
    get_iteration_nodes,
    hydrate_work_item,
    is_closed_state,
    list_projects,
    normalize_date_input,
    normalize_field_format,
    parse_ado_date,
    parse_ado_datetime,
    patch_work_item,
    query_project_items,
    resolve_date_keyword,
    resolve_datetime_bound,
    shape_work_item,
    validate_fields,
)
from ado_mcp.auth import MultiTenantMCPMiddleware, parse_auth_tokens
from ado_mcp.entra import EntraTokenVerifier, parse_entra_tenants
from ado_mcp.context import resolve_timezone, resolve_today
from ado_mcp.rebalancer import commit_update_set, preview_rebalance

SERVER_INSTRUCTIONS = """
You are connected to an Azure DevOps Agile organizer & sprint rebalancer MCP server (ado-mcp).
Prefer the smallest, most targeted tool for each task to keep responses fast and compact:
1. Discovery & morning brief: call ado_list_projects() to discover project names; call ado_get_today_items(projects, tags=..., timezone=...) for today's due/overdue items with descriptions instead of reading the full board.
2. Weekly capacity check: call ado_get_week_hours_summary(projects, weekly_cap=..., timezone=...) before adding work to check remaining hours per week against a cap with zero work items returned.
3. Finding parents or checking duplicates: call ado_search_work_items(projects, query=..., tags=..., parent_id=..., work_item_types=...) instead of reading the full board.
4. Reviewing closed work & notes: call ado_get_closed_items(projects, since=..., tags=..., include_comments=True, timezone=...) for "what closed today" or weekly retro notes with comments in one call.
5. Filtered board snapshot: call ado_get_board_state(projects, ...) with filters (states, tags, iteration, due_on/due_before/due_after, changed_since, closed_since), fields=[...], and include_deadlines=True only when needed.
6. Day-to-day & batch writes: use ado_batch_create_work_items() and ado_batch_complete_work_items() for multi-item creates/closes, ado_split_work_item() to decompose a parent into child Tasks, or ado_create_work_item / ado_update_work_item / ado_complete_work_item / ado_add_comment for single-item updates. All items expose a single canonical `due_date` field.
7. Capacity-aware rebalancing: use ado_preview_rebalance() first, show the proposed diff and any deadline/capacity warnings to the user, and call ado_commit_update_set(plan_id) once approved.
8. Descriptions use native Azure DevOps Markdown by default (`description_format="markdown"`). Write clean Markdown unless the user asks for HTML (`description_format="html"`).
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


def _json_dumps(payload: Any) -> str:
    """Serializes tool responses as compact JSON with no wasted indentation whitespace."""
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def _raise_tool_error(exc: Exception) -> NoReturn:
    if isinstance(exc, ToolError):
        raise exc
    raise ToolError(f"ERROR: {exc}") from exc


def _fields_require_description(fields: Optional[Sequence[str]]) -> bool:
    if not fields:
        return False
    return any(f in ("description", "description_format", "acceptance_criteria") for f in fields)


def _board_hours_are_subset(
    *,
    states: Optional[Sequence[str]],
    work_item_types: Optional[Sequence[str]],
    tags: Optional[Sequence[str]],
    due_on: Optional[str],
    due_before: Optional[str],
    due_after: Optional[str],
    changed_since: Optional[str],
    closed_since: Optional[str],
) -> bool:
    """True when the returned rows are a subset of the iteration's open tasks."""
    return bool(
        states
        or work_item_types
        or tags
        or due_on
        or due_before
        or due_after
        or changed_since
        or closed_since
    )


def _stack_rank_sort_key(item: Dict[str, Any]) -> tuple[float, int]:
    raw = item.get("stack_rank")
    try:
        rank = float(raw) if raw is not None else 1_000_000.0
    except (TypeError, ValueError):
        rank = 1_000_000.0
    return (rank, int(item["id"]))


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
        return _json_dumps({"organization": org, "projects": projects})
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_board_state(
    projects: List[str],
    include_done: bool = False,
    include_descriptions: bool = False,
    states: Optional[List[str]] = None,
    work_item_types: Optional[List[str]] = None,
    tags: Optional[List[str]] = None,
    tag_match: str = "any",
    iteration: Optional[str] = None,
    due_on: Optional[str] = None,
    due_before: Optional[str] = None,
    due_after: Optional[str] = None,
    changed_since: Optional[str] = None,
    closed_since: Optional[str] = None,
    fields: Optional[List[str]] = None,
    drop_nulls: bool = True,
    include_deadlines: bool = False,
    include_iterations: bool = True,
    timezone: Optional[str] = None,
) -> str:
    """
    Reads work items across one or more Azure DevOps projects with server-side and client-side
    filtering, caller-selected field projection, null pruning, compact JSON, and optional
    iteration schedules and upcoming_deadlines.

    Args:
        projects: Exact ADO project names (e.g., ["MyProject"]).
        include_done: If True, also includes Closed/Done/Removed items. Auto-enabled if closed_since is set or states includes closed states.
        include_descriptions: If True, includes System.Description and description_format. Auto-enabled if fields includes "description".
        states: Optional list of states to include (e.g., ["New", "Active"] or ["Closed", "Done"]).
        work_item_types: Optional list of types to include (e.g., ["Task", "User Story"]).
        tags: Optional list of tags to filter by (case-insensitive).
        tag_match: "any" (default) matches items with at least one tag; "all" requires every tag.
        iteration: Optional iteration filter: full path, relative path, leaf name, "@current", or "@previous".
        due_on: Optional exact due date filter (YYYY-MM-DD, "today", "tomorrow", "yesterday").
        due_before: Optional upper due date bound (inclusive: due_date <= date).
        due_after: Optional lower due date bound (inclusive: due_date >= date).
        changed_since: Optional lower bound on System.ChangedDate (YYYY-MM-DD, ISO timestamp, "today", "yesterday", "7d", etc.).
        closed_since: Optional lower bound on ClosedDate (YYYY-MM-DD, ISO timestamp, "today", "yesterday", "7d", etc.).
        fields: Optional list of item fields to return (e.g., ["id", "title", "state", "due_date", "tags"]). When omitted, the full item is returned except stack_rank, created_date, changed_date, and assigned_to.
        drop_nulls: If True (default), omits null, empty list/string, default area_path, and zero non-Task hour fields.
        include_deadlines: If True, includes top-level sorted `upcoming_deadlines` list. Defaults to False to avoid duplicating item data.
        include_iterations: If True (default), includes `current_iteration`, `available_iterations`, and hour totals per project. Unfiltered reads label those hours `iteration_hour_totals`. Reads narrowed by state, type, tags, due date, or changed/closed bounds label them `matching_remaining_hours` instead.
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles") for today's date, iteration timeframes, and date/timestamp filters.
    """
    try:
        validated_fields = validate_fields(fields) if fields is not None else None
        eff_include_desc = include_descriptions or _fields_require_description(validated_fields)
        org, _ = get_ado_config()
        eff_tz = resolve_timezone(timezone)
        today = resolve_today(eff_tz)

        with httpx.Client(timeout=30.0) as client:
            output: Dict[str, Any] = {
                "organization": org,
                "as_of_date": today.isoformat(),
                "projects": {},
            }
            deadlines: List[Dict[str, Any]] = []

            for proj in projects:
                nodes: Optional[List[Dict[str, Any]]] = None
                if include_iterations or iteration:
                    nodes = get_iteration_nodes(client, proj)

                items = query_project_items(
                    client,
                    proj,
                    include_done=include_done,
                    include_descriptions=eff_include_desc,
                    states=states,
                    work_item_types=work_item_types,
                    tags=tags,
                    tag_match=tag_match,
                    iteration=iteration,
                    iteration_nodes=nodes,
                    due_on=due_on,
                    due_before=due_before,
                    due_after=due_after,
                    changed_since=changed_since,
                    closed_since=closed_since,
                    today=today,
                    timezone_name=eff_tz,
                )

                iteration_hours: Dict[str, float] = defaultdict(float)
                for it in items:
                    if it["type"] == "Task" and not is_closed_state(it.get("state")):
                        iteration_hours[it["iteration_path"] or f"{proj}\\Backlog"] += it["remaining_work"]

                    if include_deadlines:
                        deadline_iso = it.get("due_date") or it.get("target_date")
                        if deadline_iso and not is_closed_state(it.get("state")):
                            dl_date = parse_ado_date(deadline_iso)
                            if dl_date:
                                deadlines.append(
                                    {
                                        "project": proj,
                                        "id": it["id"],
                                        "type": it["type"],
                                        "title": it["title"],
                                        "state": it["state"],
                                        "due_date": dl_date.isoformat(),
                                        "days_until": (dl_date - today).days,
                                        "iteration_path": it["iteration_path"],
                                    }
                                )

                proj_entry: Dict[str, Any] = {}
                if include_iterations and nodes is not None:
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
                    proj_entry["current_iteration"] = current_iteration
                    proj_entry["available_iterations"] = iterations_detail

                if iteration_hours or include_iterations:
                    hours_key = (
                        "matching_remaining_hours"
                        if _board_hours_are_subset(
                            states=states,
                            work_item_types=work_item_types,
                            tags=tags,
                            due_on=due_on,
                            due_before=due_before,
                            due_after=due_after,
                            changed_since=changed_since,
                            closed_since=closed_since,
                        )
                        else "iteration_hour_totals"
                    )
                    proj_entry[hours_key] = {
                        k: round(v, 2) for k, v in iteration_hours.items()
                    }
                work_items = [
                    shape_work_item(
                        it,
                        fields=validated_fields,
                        drop_nulls=drop_nulls,
                        omit_project=True,
                    )
                    for it in items
                ]
                if validated_fields is None:
                    for shaped in work_items:
                        for omitted in BOARD_DEFAULT_OMITTED_FIELDS:
                            shaped.pop(omitted, None)
                proj_entry["work_items"] = work_items
                output["projects"][proj] = proj_entry

            if include_deadlines:
                deadlines.sort(key=lambda d: (d["days_until"], d["id"]))
                output["upcoming_deadlines"] = deadlines

        return _json_dumps(output)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_today_items(
    projects: List[str],
    date: Optional[str] = None,
    tags: Optional[List[str]] = None,
    tag_match: str = "any",
    include_overdue: bool = True,
    include_descriptions: bool = True,
    include_done: bool = False,
    fields: Optional[List[str]] = None,
    timezone: Optional[str] = None,
) -> str:
    """
    Lightweight morning-brief call returning items due today (plus overdue open items by default),
    optionally filtered by tags, with full descriptions included, resolved in the caller's timezone.

    Args:
        projects: Exact ADO project names (e.g., ["MyProject"]).
        date: Target date (YYYY-MM-DD, "today", "tomorrow", "yesterday"). Defaults to today in caller's timezone.
        tags: Optional list of tags to filter by (e.g., ["workout", "cleaning"]). Omit to return all items due.
        tag_match: "any" (default) matches any tag in `tags`; "all" requires every tag.
        include_overdue: If True (default), also returns open items with due_date < target date (annotated with `days_overdue`).
        include_descriptions: If True (default), includes Markdown/HTML descriptions (e.g., checklists/routines).
        include_done: If True, also includes items due on target date that are already Closed/Done. Defaults to False.
        fields: Optional explicit list of item fields to return.
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles").
    """
    try:
        validated_fields = validate_fields(fields) if fields is not None else None
        eff_include_desc = include_descriptions or _fields_require_description(validated_fields)
        eff_tz = resolve_timezone(timezone)
        today = resolve_today(eff_tz)
        target_date = resolve_date_keyword(date, today) if date else today

        default_fields: List[str] = [
            "id",
            "type",
            "title",
            "state",
            "iteration_path",
            "due_date",
            "days_overdue",
            "remaining_work",
            "priority",
            "tags",
            "parent_id",
        ]
        if len(projects) > 1:
            default_fields.insert(1, "project")
        if eff_include_desc:
            default_fields.extend(["description", "description_format"])

        selected_fields = validated_fields if validated_fields is not None else default_fields

        collected: List[Dict[str, Any]] = []
        with httpx.Client(timeout=30.0) as client:
            for proj in projects:
                items = query_project_items(
                    client,
                    proj,
                    include_done=include_done,
                    include_descriptions=eff_include_desc,
                    tags=tags,
                    tag_match=tag_match,
                    due_before=target_date.isoformat() if include_overdue else None,
                    due_on=None if include_overdue else target_date.isoformat(),
                    today=today,
                    timezone_name=eff_tz,
                )
                for it in items:
                    it_due = parse_ado_date(it.get("due_date"))
                    if it_due is None:
                        continue
                    if it_due < target_date:
                        if is_closed_state(it.get("state")):
                            continue
                        it["days_overdue"] = (target_date - it_due).days
                    collected.append(it)

        collected.sort(
            key=lambda it: (
                0 if (parse_ado_date(it.get("due_date")) or target_date) < target_date else 1,
                it.get("due_date") or "",
                it.get("priority") if it.get("priority") is not None else 99,
                float(it.get("stack_rank") or 1000000.0),
                int(it["id"]),
            )
        )

        shaped = [shape_work_item(it, fields=selected_fields, drop_nulls=True) for it in collected]
        payload: Dict[str, Any] = {
            "as_of_date": today.isoformat(),
            "target_date": target_date.isoformat(),
            "count": len(shaped),
            "items": shaped,
        }
        if eff_tz:
            payload["timezone"] = eff_tz
        return _json_dumps(payload)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_week_hours_summary(
    projects: List[str],
    weekly_cap: Optional[float] = None,
    project_caps: Optional[Dict[str, float]] = None,
    include_past: bool = False,
    timezone: Optional[str] = None,
) -> str:
    """
    Returns a compact per-week remaining hours summary against optional weekly hour caps,
    with ZERO work items returned. Uses a fast 3-field ADO fetch (no relations or descriptions).

    Args:
        projects: Exact ADO project names (e.g., ["MyProject"]).
        weekly_cap: Optional total weekly hour cap (applied to single project directly, or to `combined_weeks` across multiple projects).
        project_caps: Optional per-project weekly hour caps (e.g., {"Life": 15.0, "Work": 5.0}).
        include_past: If True, includes all past iterations (past iterations with open tasks are always surfaced). Defaults to False.
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles") for classifying past/current/future weeks.
    """
    try:
        if weekly_cap is not None and float(weekly_cap) < 0:
            raise ValueError(f"weekly_cap cannot be negative ({weekly_cap}).")
        caps_by_proj: Dict[str, float] = {}
        for k, v in (project_caps or {}).items():
            fv = float(v)
            if fv < 0:
                raise ValueError(f"project_caps['{k}'] cannot be negative ({v}).")
            caps_by_proj[k] = fv

        eff_tz = resolve_timezone(timezone)
        today = resolve_today(eff_tz)

        projects_out: Dict[str, Any] = {}
        combined_map: Dict[tuple[str, str], Dict[str, Any]] = {}

        with httpx.Client(timeout=30.0) as client:
            for proj in projects:
                nodes = get_iteration_nodes(client, proj)
                tasks = fetch_open_task_hours(client, proj)

                hours_by_path: Dict[str, float] = defaultdict(float)
                count_by_path: Dict[str, int] = defaultdict(int)
                for t in tasks:
                    key = (t.get("iteration_path") or "").strip().lower()
                    hours_by_path[key] += float(t.get("remaining_work") or 0.0)
                    count_by_path[key] += 1

                known_paths_lower: set[str] = set()
                current_iter: Optional[str] = None
                weeks_list: List[Dict[str, Any]] = []

                eff_proj_cap: Optional[float] = caps_by_proj.get(proj)
                if eff_proj_cap is None and len(projects) == 1 and weekly_cap is not None:
                    eff_proj_cap = float(weekly_cap)

                for n in nodes:
                    attrs = n.get("attributes") or {}
                    path = n.get("iteration_path") or f"{proj}\\{n['name']}"
                    path_low = path.lower()
                    known_paths_lower.add(path_low)

                    timeframe = classify_iteration_timeframe(
                        attrs.get("startDate"), attrs.get("finishDate"), today=today
                    )
                    if timeframe == "current" and current_iter is None:
                        current_iter = path

                    rem_hrs = round(hours_by_path.get(path_low, 0.0), 2)
                    t_count = count_by_path.get(path_low, 0)

                    if timeframe == "past" and not include_past and t_count == 0:
                        continue

                    s_dt = parse_ado_date(attrs.get("startDate"))
                    f_dt = parse_ado_date(attrs.get("finishDate"))
                    s_iso = s_dt.isoformat() if s_dt else None
                    f_iso = f_dt.isoformat() if f_dt else None

                    wk_entry: Dict[str, Any] = {
                        "iteration": path,
                        "time_frame": timeframe,
                        "remaining_hours": rem_hrs,
                        "task_count": t_count,
                    }
                    if s_iso:
                        wk_entry["start_date"] = s_iso
                    if f_iso:
                        wk_entry["finish_date"] = f_iso
                    if eff_proj_cap is not None:
                        wk_entry["cap"] = eff_proj_cap
                        wk_entry["headroom"] = round(eff_proj_cap - rem_hrs, 2)
                        wk_entry["over_cap"] = rem_hrs > eff_proj_cap + 1e-6
                    weeks_list.append(wk_entry)

                    if len(projects) > 1 and s_iso and f_iso:
                        ckey = (s_iso, f_iso)
                        if ckey not in combined_map:
                            combined_map[ckey] = {
                                "start_date": s_iso,
                                "finish_date": f_iso,
                                "time_frame": timeframe,
                                "remaining_hours": 0.0,
                                "task_count": 0,
                            }
                        combined_map[ckey]["remaining_hours"] = round(
                            combined_map[ckey]["remaining_hours"] + rem_hrs, 2
                        )
                        combined_map[ckey]["task_count"] += t_count

                backlog_hours = 0.0
                backlog_tasks = 0
                for path_low, hrs in hours_by_path.items():
                    if path_low not in known_paths_lower:
                        backlog_hours += hrs
                        backlog_tasks += count_by_path[path_low]

                proj_summary: Dict[str, Any] = {
                    "weeks": weeks_list,
                }
                if current_iter:
                    proj_summary["current_iteration"] = current_iter
                if backlog_tasks > 0:
                    proj_summary["backlog_hours"] = round(backlog_hours, 2)
                    proj_summary["backlog_tasks"] = backlog_tasks
                projects_out[proj] = proj_summary

        payload: Dict[str, Any] = {
            "as_of_date": today.isoformat(),
            "projects": projects_out,
        }
        if weekly_cap is not None:
            payload["weekly_cap"] = float(weekly_cap)
        if len(projects) > 1 and combined_map:
            combined_weeks: List[Dict[str, Any]] = []
            for _, entry in sorted(combined_map.items()):
                if weekly_cap is not None:
                    cap_f = float(weekly_cap)
                    entry["cap"] = cap_f
                    entry["headroom"] = round(cap_f - entry["remaining_hours"], 2)
                    entry["over_cap"] = entry["remaining_hours"] > cap_f + 1e-6
                combined_weeks.append(entry)
            payload["combined_weeks"] = combined_weeks

        return _json_dumps(payload)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_search_work_items(
    projects: List[str],
    query: Optional[str] = None,
    tags: Optional[List[str]] = None,
    tag_match: str = "any",
    parent_id: Optional[int] = None,
    work_item_types: Optional[List[str]] = None,
    states: Optional[List[str]] = None,
    include_done: bool = False,
    iteration: Optional[str] = None,
    due_on: Optional[str] = None,
    due_before: Optional[str] = None,
    due_after: Optional[str] = None,
    changed_since: Optional[str] = None,
    closed_since: Optional[str] = None,
    search_descriptions: bool = False,
    include_descriptions: bool = False,
    fields: Optional[List[str]] = None,
    limit: int = 50,
    timezone: Optional[str] = None,
) -> str:
    """
    Searches work items by title/description query, tags, direct parent_id, work item type,
    state, iteration, or dates without reading the entire board. Ideal for finding a parent
    (e.g., Epic/Feature/Story), listing a parent's children, or checking whether an item exists.

    Args:
        projects: Exact ADO project names.
        query: Case-insensitive substring to match against item titles (and descriptions if search_descriptions=True).
        tags: Optional list of tags to filter by.
        tag_match: "any" (default) or "all".
        parent_id: Optional parent work item ID; uses fast-path parent relation lookup instead of scanning the board.
        work_item_types: Optional list of types (e.g., ["Epic", "Feature", "User Story"]).
        states: Optional list of states to match.
        include_done: If True, includes Closed/Done/Removed items. Defaults to False.
        iteration: Optional iteration filter (full path, leaf name, "@current", or "@previous").
        due_on: Optional exact due date filter (YYYY-MM-DD, "today", "tomorrow", "yesterday").
        due_before: Optional upper due date bound (inclusive).
        due_after: Optional lower due date bound (inclusive).
        changed_since: Optional lower bound on System.ChangedDate.
        closed_since: Optional lower bound on ClosedDate.
        search_descriptions: If True, also matches `query` against System.Description.
        include_descriptions: If True, returns description and description_format on matched items.
        fields: Optional explicit list of fields to return. Defaults to compact summary fields.
        limit: Maximum items returned (default 50). Matches are ordered by stack rank, then id, before the limit is applied. Response reports `total_matches`, `returned`, and `truncated`.
        timezone: Optional IANA timezone name.
    """
    try:
        if limit < 1:
            raise ValueError("limit must be at least 1.")
        norm_tag_match = (tag_match or "any").strip().lower()
        if norm_tag_match not in ("any", "all"):
            raise ValueError(f"Invalid tag_match '{tag_match}'. Expected 'any' or 'all'.")

        validated_fields = validate_fields(fields) if fields is not None else None
        eff_include_desc = include_descriptions or _fields_require_description(validated_fields)
        eff_tz = resolve_timezone(timezone)
        today = resolve_today(eff_tz)

        default_fields = list(DEFAULT_SEARCH_FIELDS)
        if len(projects) == 1 and "project" in default_fields:
            default_fields.remove("project")
        if eff_include_desc:
            default_fields.extend(["description", "description_format"])
        selected_fields = validated_fields if validated_fields is not None else default_fields

        matches: List[Dict[str, Any]] = []
        with httpx.Client(timeout=30.0) as client:
            if parent_id is not None:
                due_on_dt = resolve_date_keyword(due_on, today) if due_on else None
                due_before_dt = resolve_date_keyword(due_before, today) if due_before else None
                due_after_dt = resolve_date_keyword(due_after, today) if due_after else None
                changed_since_dt = (
                    resolve_datetime_bound(changed_since, today=today, tz_name=eff_tz, end_of_day=False)
                    if changed_since
                    else None
                )
                closed_since_dt = (
                    resolve_datetime_bound(closed_since, today=today, tz_name=eff_tz, end_of_day=False)
                    if closed_since
                    else None
                )
                norm_states = [s.strip() for s in (states or []) if s and str(s).strip()]
                eff_done = bool(
                    include_done
                    or closed_since_dt is not None
                    or any(is_closed_state(s) for s in norm_states)
                )
                need_desc = eff_include_desc or bool(query and search_descriptions)

                found_parent = False
                for proj in projects:
                    try:
                        children = fetch_children_items(
                            client, proj, parent_id, include_descriptions=need_desc
                        )
                        found_parent = True
                    except ADOError as exc:
                        if len(projects) > 1 and "HTTP 404" in str(exc):
                            continue
                        raise

                    res_iter_path: Optional[str] = None
                    res_iter_leaf: Optional[str] = None
                    if iteration:
                        nodes = get_iteration_nodes(client, proj)
                        res_iter_path, iter_exists = _resolve_iteration_filter(
                            client, proj, iteration, today=today, iteration_nodes=nodes
                        )
                        if not iter_exists:
                            continue
                        if res_iter_path is None:
                            res_iter_leaf = iteration.strip().strip("\\").lower()

                    filtered = filter_hydrated_items(
                        children,
                        include_done=eff_done,
                        states=norm_states or None,
                        work_item_types=work_item_types,
                        tags=tags,
                        tag_match=norm_tag_match,
                        iteration_path=res_iter_path,
                        iteration_leaf=res_iter_leaf,
                        query=query.strip() if query and query.strip() else None,
                        search_descriptions=search_descriptions,
                        due_on=due_on_dt,
                        due_before=due_before_dt,
                        due_after=due_after_dt,
                        changed_since=changed_since_dt,
                        closed_since=closed_since_dt,
                    )
                    if need_desc and not eff_include_desc:
                        for it in filtered:
                            it.pop("description", None)
                            it.pop("description_format", None)
                            it.pop("acceptance_criteria", None)
                    matches.extend(filtered)
                    if found_parent:
                        break
            else:
                for proj in projects:
                    nodes = get_iteration_nodes(client, proj) if iteration else None
                    items = query_project_items(
                        client,
                        proj,
                        include_done=include_done,
                        include_descriptions=eff_include_desc,
                        states=states,
                        work_item_types=work_item_types,
                        tags=tags,
                        tag_match=norm_tag_match,
                        iteration=iteration,
                        iteration_nodes=nodes,
                        query=query,
                        search_descriptions=search_descriptions,
                        due_on=due_on,
                        due_before=due_before,
                        due_after=due_after,
                        changed_since=changed_since,
                        closed_since=closed_since,
                        today=today,
                        timezone_name=eff_tz,
                    )
                    matches.extend(items)

        matches.sort(key=_stack_rank_sort_key)
        total = len(matches)
        page = [
            shape_work_item(it, fields=selected_fields, drop_nulls=True)
            for it in matches[:limit]
        ]
        return _json_dumps(
            {
                "total_matches": total,
                "returned": len(page),
                "truncated": total > limit,
                "items": page,
            }
        )
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_closed_items(
    projects: List[str],
    since: Optional[str] = None,
    until: Optional[str] = None,
    tags: Optional[List[str]] = None,
    tag_match: str = "any",
    work_item_types: Optional[List[str]] = None,
    iteration: Optional[str] = None,
    include_comments: bool = True,
    include_descriptions: bool = False,
    fields: Optional[List[str]] = None,
    timezone: Optional[str] = None,
) -> str:
    """
    Returns closed/done work items from a time window or iteration along with their discussion
    comments in a single call. Skips comment API calls for items with System.CommentCount == 0
    and fetches remaining comments concurrently. Ideal for "what closed today" and weekly retros.

    Args:
        projects: Exact ADO project names.
        since: Lower bound on ClosedDate (YYYY-MM-DD, ISO timestamp, "today", "yesterday", "this_week", "last_week", "7d", etc.).
            Defaults to "7d" (last 7 days) when `iteration` is omitted; if `iteration` is given and `since` is omitted, returns all closed items in that iteration.
        until: Optional inclusive upper bound on ClosedDate (YYYY-MM-DD, ISO timestamp, or keyword).
        tags: Optional list of tags to filter by (e.g., ["workout", "cleaning"]).
        tag_match: "any" (default) or "all".
        work_item_types: Optional list of types (e.g., ["Task"]).
        iteration: Optional iteration filter (full path, leaf name, "@current", or "@previous").
        include_comments: If True (default), fetches discussion comments for matching closed items in one call.
        include_descriptions: If True, includes item descriptions. Defaults to False.
        fields: Optional explicit list of fields to return.
        timezone: Optional IANA timezone name (e.g., "America/Los_Angeles") for date boundaries.
    """
    try:
        validated_fields = validate_fields(fields) if fields is not None else None
        eff_include_desc = include_descriptions or _fields_require_description(validated_fields)
        eff_tz = resolve_timezone(timezone)
        today = resolve_today(eff_tz)
        effective_since = since if since is not None else (None if iteration else "7d")

        default_fields = list(DEFAULT_CLOSED_FIELDS)
        if len(projects) == 1 and "project" in default_fields:
            default_fields.remove("project")
        if eff_include_desc:
            default_fields.extend(["description", "description_format"])
        if include_comments:
            default_fields.extend(["comments", "comments_error"])
        selected_fields = validated_fields if validated_fields is not None else default_fields

        want_comments = include_comments and (
            validated_fields is None
            or "comments" in validated_fields
            or "comments_error" in validated_fields
        )

        collected: List[Dict[str, Any]] = []
        with httpx.Client(timeout=30.0) as client:
            for proj in projects:
                nodes = get_iteration_nodes(client, proj) if iteration else None
                comment_counts: Dict[int, int] = {}
                items = query_project_items(
                    client,
                    proj,
                    include_done=True,
                    include_descriptions=eff_include_desc,
                    states=["Closed", "Done"],
                    work_item_types=work_item_types,
                    tags=tags,
                    tag_match=tag_match,
                    iteration=iteration,
                    iteration_nodes=nodes,
                    closed_since=effective_since,
                    closed_until=until,
                    today=today,
                    timezone_name=eff_tz,
                    comment_counts_out=comment_counts,
                )

                if want_comments and items:
                    comments_map = fetch_comments_batch(
                        client,
                        proj,
                        [int(it["id"]) for it in items],
                        comment_counts=comment_counts,
                    )
                    for it in items:
                        cmts, err = comments_map.get(int(it["id"]), ([], None))
                        cleaned_cmts = [
                            {k: v for k, v in c.items() if v is not None and v != ""}
                            for c in cmts
                        ]
                        if cleaned_cmts:
                            it["comments"] = cleaned_cmts
                        if err:
                            it["comments"] = cleaned_cmts
                            it["comments_error"] = err

                collected.extend(items)

        def _closed_sort_key(it: Dict[str, Any]) -> tuple[float, int]:
            dt = parse_ado_datetime(it.get("closed_date")) or parse_ado_datetime(it.get("changed_date"))
            ts = dt.timestamp() if dt else 0.0
            return (-ts, int(it["id"]))

        collected.sort(key=_closed_sort_key)
        shaped = [shape_work_item(it, fields=selected_fields, drop_nulls=True) for it in collected]

        payload: Dict[str, Any] = {
            "as_of_date": today.isoformat(),
            "count": len(shaped),
            "items": shaped,
        }
        if effective_since is not None:
            payload["since"] = effective_since
        if until is not None:
            payload["until"] = until
        if iteration is not None:
            payload["iteration"] = iteration
        if eff_tz:
            payload["timezone"] = eff_tz
        return _json_dumps(payload)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_get_work_item(
    project: str,
    work_item_id: int,
    include_comments: bool = True,
    fields: Optional[List[str]] = None,
    drop_nulls: bool = True,
) -> str:
    """
    Fetches details of a single work item including its description (and description_format:
    'markdown' or 'html'), acceptance criteria, hierarchy/dependency links, unified due_date,
    tags, and discussion comments.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        include_comments: Whether to fetch discussion comments. Defaults to True.
        fields: Optional list of fields to return.
        drop_nulls: If True (default), omits null and empty fields.
    """
    try:
        validated_fields = validate_fields(fields) if fields is not None else None
        want_comments = include_comments and (
            validated_fields is None
            or "comments" in validated_fields
            or "comments_error" in validated_fields
        )
        with httpx.Client(timeout=30.0) as client:
            raw = fetch_raw_work_item(client, project, work_item_id)
            item = hydrate_work_item(raw, project, include_description=True)
            if want_comments:
                try:
                    item["comments"] = fetch_work_item_comments(client, project, work_item_id)
                except ADOError as exc:
                    item["comments"] = []
                    item["comments_error"] = str(exc)
        shaped = shape_work_item(item, fields=validated_fields, drop_nulls=drop_nulls)
        return _json_dumps(shaped)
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
    return_full_item: bool = False,
) -> str:
    """
    Directly creates a single Azure DevOps work item (Epic, Feature, User Story, Issue, Task, etc.)
    with optional Markdown description, hours, unified due_date (YYYY-MM-DD), priority (1-4), tags,
    assignee, parent, and dependencies. Returns a compact write summary by default.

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
        return_full_item: If True, returns the full hydrated work item (including description) instead of a compact summary.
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
            hydrated = hydrate_work_item(
                created, project, include_description=(description is not None or return_full_item)
            )
        reply_item = (
            shape_work_item(hydrated, drop_nulls=True)
            if return_full_item
            else format_write_summary(hydrated, include_description_format=(description is not None))
        )
        payload: Dict[str, Any] = {"status": "created", "work_item": reply_item}
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return _json_dumps(payload)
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
    return_full_item: bool = False,
) -> str:
    """
    Directly updates any existing work item's fields, state, priority/stack_rank, dates, tags,
    assignee, parent relationship (safely replacing any prior parent), or dependency links.
    Returns a compact write summary by default.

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
        return_full_item: If True, returns the full hydrated work item (including description) instead of a compact summary.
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
            hydrated = hydrate_work_item(
                updated, project, include_description=(description is not None or return_full_item)
            )
        reply_item = (
            shape_work_item(hydrated, drop_nulls=True)
            if return_full_item
            else format_write_summary(hydrated, include_description_format=(description is not None))
        )
        payload: Dict[str, Any] = {"status": "updated", "work_item": reply_item}
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return _json_dumps(payload)
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_complete_work_item(
    project: str,
    work_item_id: int,
    completed_work: Optional[float] = None,
    comment: Optional[str] = None,
    done_state: Optional[str] = None,
    return_full_item: bool = False,
) -> str:
    """
    Marks a work item as completed (auto-detecting 'Closed' vs 'Done' from the project's process template),
    clears RemainingWork on Tasks, optionally logs CompletedWork, and optionally adds a closing note.
    Returns a compact write summary by default.

    Args:
        project: Exact ADO project name.
        work_item_id: Numeric ADO work item ID.
        completed_work: Optional hours spent. If omitted on a Task, preserves existing CompletedWork or logs OriginalEstimate/RemainingWork.
        comment: Optional completion note.
        done_state: Optional explicit completion state override (e.g., "Closed" or "Done").
        return_full_item: If True, returns the full hydrated work item instead of a compact summary.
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
            hydrated = hydrate_work_item(updated, project, include_description=return_full_item)
        reply_item = (
            shape_work_item(hydrated, drop_nulls=True)
            if return_full_item
            else format_write_summary(hydrated)
        )
        return _json_dumps(
            {
                "status": "completed",
                "applied_state": target_state,
                "work_item": reply_item,
            }
        )
    except Exception as exc:
        _raise_tool_error(exc)


@mcp.tool()
def ado_batch_create_work_items(
    project: str,
    items: List[Dict[str, Any]],
    default_work_item_type: str = "Task",
    default_iteration_path: Optional[str] = None,
    default_tags: Optional[List[str]] = None,
    default_parent_id: Optional[int] = None,
    default_assigned_to: Optional[str] = None,
    description_format: str = "markdown",
    chain_sequentially: bool = False,
) -> str:
    """
    Creates multiple work items in a single tool call with upfront validation, deduplicated
    iteration creation/subscription, optional within-batch `temp_id` references, and compact
    write replies. Ideal for scheduling a week of recurring workouts, cleaning, or routines.

    Args:
        project: Exact ADO project name.
        items: Non-empty list of item spec dicts. Each supports:
            - title (required): str
            - work_item_type (optional): defaults to `default_work_item_type` ("Task")
            - description (optional): str (Markdown by default)
            - description_format (optional): "markdown" or "html"
            - remaining_work (optional): float
            - original_estimate (optional): float (defaults to remaining_work for Tasks)
            - priority (optional): int (1-4)
            - due_date (optional): YYYY-MM-DD
            - target_date (optional): YYYY-MM-DD
            - start_date (optional): YYYY-MM-DD
            - tags (optional): list[str] (defaults to `default_tags` if omitted)
            - iteration_path (optional): defaults to `default_iteration_path`
            - state (optional): str
            - parent_id (optional): int or earlier item's `temp_id` (defaults to `default_parent_id`)
            - predecessor_ids (optional): list[int | temp_id]
            - successor_ids (optional): list[int]
            - stack_rank (optional): float
            - assigned_to (optional): str (defaults to `default_assigned_to` if omitted)
            - temp_id (optional): str identifier referenced by later items' parent_id/predecessor_ids
        default_work_item_type: Default work item type (default "Task").
        default_iteration_path: Optional default full iteration path applied to items without one.
        default_tags: Optional default tags applied to items that omit `tags`.
        default_parent_id: Optional default parent ID applied to items that omit `parent_id`.
        default_assigned_to: Optional default assignee applied to items that omit `assigned_to`.
        description_format: Default description format ("markdown" or "html").
        chain_sequentially: If True, links item[i] as a predecessor of item[i+1].
    """
    if not items:
        raise ToolError("ERROR: items must be a non-empty list.")

    normalized_specs: List[Dict[str, Any]] = []
    seen_temp_ids: set[str] = set()
    try:
        default_desc_fmt = normalize_field_format(description_format).lower()
        for idx, spec in enumerate(items):
            if not isinstance(spec, dict):
                raise ValueError(f"Item at index {idx} must be an object/dict.")
            title = spec.get("title")
            if not title or not str(title).strip():
                raise ValueError(f"Item at index {idx} is missing required field 'title'.")

            wi_type = str(spec.get("work_item_type") or default_work_item_type).strip()
            if not wi_type:
                raise ValueError(f"Item at index {idx} has empty work_item_type.")

            sub_desc_fmt = (
                normalize_field_format(spec["description_format"]).lower()
                if spec.get("description_format") is not None
                else default_desc_fmt
            )

            for dk in ("due_date", "target_date", "start_date"):
                if spec.get(dk) is not None:
                    normalize_date_input(spec[dk])

            rem = float(spec["remaining_work"]) if spec.get("remaining_work") is not None else None
            orig_est = (
                float(spec["original_estimate"])
                if spec.get("original_estimate") is not None
                else (rem if rem is not None and wi_type == "Task" else None)
            )
            stack_rank = float(spec["stack_rank"]) if spec.get("stack_rank") is not None else None

            raw_temp_id = spec.get("temp_id")
            temp_id: Optional[str] = None
            if raw_temp_id is not None:
                temp_id = str(raw_temp_id).strip()
                if not temp_id:
                    raise ValueError(f"Item at index {idx} has empty temp_id.")
                if temp_id in seen_temp_ids:
                    raise ValueError(f"Duplicate temp_id '{temp_id}' at index {idx}.")

            raw_parent = spec["parent_id"] if "parent_id" in spec else default_parent_id
            if raw_parent is not None and not isinstance(raw_parent, int):
                p_str = str(raw_parent).strip()
                if not p_str.isdigit() and p_str not in seen_temp_ids:
                    raise ValueError(
                        f"Item at index {idx} references unknown or forward parent_id '{raw_parent}' "
                        "(must be a numeric ID or an earlier item's temp_id)."
                    )

            raw_preds = list(spec.get("predecessor_ids") or [])
            for p in raw_preds:
                if not isinstance(p, int):
                    p_str = str(p).strip()
                    if not p_str.isdigit() and p_str not in seen_temp_ids:
                        raise ValueError(
                            f"Item at index {idx} references unknown or forward predecessor '{p}' "
                            "(must be a numeric ID or an earlier item's temp_id)."
                        )

            raw_succs = [int(s) for s in (spec.get("successor_ids") or [])]

            if temp_id is not None:
                seen_temp_ids.add(temp_id)

            normalized_specs.append(
                {
                    "spec": spec,
                    "title": str(title).strip(),
                    "wi_type": wi_type,
                    "rem": rem,
                    "orig_est": orig_est,
                    "stack_rank": stack_rank,
                    "description_format": sub_desc_fmt,
                    "temp_id": temp_id,
                    "parent_ref": raw_parent,
                    "pred_refs": raw_preds,
                    "succ_ids": raw_succs,
                    "iteration_path": spec.get("iteration_path") or default_iteration_path,
                    "tags": spec["tags"] if "tags" in spec else default_tags,
                    "assigned_to": spec["assigned_to"] if "assigned_to" in spec else default_assigned_to,
                }
            )
    except Exception as exc:
        _raise_tool_error(exc)

    created_summaries: List[Dict[str, Any]] = []
    iter_warnings: List[str] = []
    temp_to_real: Dict[str, int] = {}
    current_step = "initializing batch create"

    try:
        with httpx.Client(timeout=60.0) as client:
            ensured_iters: set[str] = set()
            for cfg in normalized_specs:
                ipath = cfg["iteration_path"]
                if ipath and "\\" in ipath:
                    iter_name = ipath.split("\\", 1)[1]
                    if iter_name not in ensured_iters:
                        current_step = f"ensuring iteration '{iter_name}'"
                        ensure_iteration_exists(client, project, iter_name, warnings=iter_warnings)
                        ensured_iters.add(iter_name)

            prev_id: Optional[int] = None
            for idx, cfg in enumerate(normalized_specs):
                spec = cfg["spec"]
                current_step = f"creating item #{idx + 1} ('{cfg['title']}')"

                resolved_parent: Optional[int] = None
                pref = cfg["parent_ref"]
                if pref is not None:
                    if isinstance(pref, int):
                        resolved_parent = pref
                    elif str(pref) in temp_to_real:
                        resolved_parent = temp_to_real[str(pref)]
                    else:
                        resolved_parent = int(str(pref))

                resolved_preds: List[int] = []
                for p in cfg["pred_refs"]:
                    if isinstance(p, int):
                        pid = p
                    elif str(p) in temp_to_real:
                        pid = temp_to_real[str(p)]
                    else:
                        pid = int(str(p))
                    if pid not in resolved_preds:
                        resolved_preds.append(pid)
                if chain_sequentially and prev_id is not None and prev_id not in resolved_preds:
                    resolved_preds.append(prev_id)

                fields: Dict[str, Any] = {
                    "title": cfg["title"],
                    "description": spec.get("description"),
                    "description_format": cfg["description_format"],
                    "priority": spec.get("priority"),
                    "due_date": spec.get("due_date"),
                    "target_date": spec.get("target_date"),
                    "start_date": spec.get("start_date"),
                    "tags": cfg["tags"],
                    "iteration_path": cfg["iteration_path"],
                    "state": spec.get("state"),
                    "stack_rank": cfg["stack_rank"],
                    "assigned_to": cfg["assigned_to"],
                }
                if cfg["rem"] is not None:
                    fields["remaining_work"] = cfg["rem"]
                if cfg["orig_est"] is not None:
                    fields["original_estimate"] = cfg["orig_est"]

                created = create_work_item(
                    client,
                    project=project,
                    work_item_type=cfg["wi_type"],
                    fields=fields,
                    parent_id=resolved_parent,
                    predecessor_ids=resolved_preds or None,
                    successor_ids=cfg["succ_ids"] or None,
                    ensure_iteration=False,
                    warnings=iter_warnings,
                )
                hydrated = hydrate_work_item(
                    created, project, include_description=(spec.get("description") is not None)
                )
                summary = format_write_summary(
                    hydrated, include_description_format=(spec.get("description") is not None)
                )
                if cfg["temp_id"] is not None:
                    temp_to_real[cfg["temp_id"]] = hydrated["id"]
                    summary["temp_id"] = cfg["temp_id"]
                created_summaries.append(summary)
                prev_id = hydrated["id"]

        payload: Dict[str, Any] = {
            "status": "batch_created",
            "count": len(created_summaries),
            "created": created_summaries,
        }
        if iter_warnings:
            payload["warnings"] = list(dict.fromkeys(iter_warnings))
        return _json_dumps(payload)
    except Exception as exc:
        if created_summaries:
            created_desc = ", ".join(f"#{c['id']} ({c['title']})" for c in created_summaries)
            raise ToolError(
                f"ERROR: Batch create failed while {current_step}: {exc}. "
                f"Partial writes remain in Azure DevOps: {len(created_summaries)} item(s) created "
                f"[{created_desc}]."
            ) from exc
        _raise_tool_error(exc)


@mcp.tool()
def ado_batch_complete_work_items(
    project: str,
    work_item_ids: Optional[List[int]] = None,
    items: Optional[List[Dict[str, Any]]] = None,
    comment: Optional[str] = None,
    done_state: Optional[str] = None,
) -> str:
    """
    Completes/closes multiple work items in a single call using one batch GET and cached
    completion-state lookup per work item type. Clears RemainingWork on Tasks via JSON Patch
    remove (TF401320-safe), logs or infers CompletedWork, and adds optional closing comments.

    Args:
        project: Exact ADO project name.
        work_item_ids: Optional simple list of work item IDs to close with default hours/comment (e.g., [101, 102, 103]).
        items: Optional list of per-item specs for custom hours or comments:
            [{"id": 101, "completed_work": 0.75, "comment": "Notes", "done_state": "Closed"}, ...].
        comment: Optional default completion comment applied to any item that does not specify its own comment.
        done_state: Optional default completion state override (e.g., "Closed" or "Done").
    """
    specs: List[Dict[str, Any]] = []
    seen_ids: set[int] = set()
    try:
        for wid in work_item_ids or []:
            int_id = int(wid)
            if int_id <= 0:
                raise ValueError(f"Invalid work item ID: {wid}.")
            if int_id in seen_ids:
                raise ValueError(f"Duplicate work item ID #{int_id} in batch.")
            seen_ids.add(int_id)
            specs.append(
                {
                    "id": int_id,
                    "completed_work": None,
                    "comment": comment,
                    "done_state": done_state,
                }
            )
        for idx, spec in enumerate(items or []):
            if not isinstance(spec, dict):
                raise ValueError(f"Item at index {idx} must be an object/dict.")
            if "id" not in spec or spec["id"] is None:
                raise ValueError(f"Item at index {idx} is missing required field 'id'.")
            int_id = int(spec["id"])
            if int_id <= 0:
                raise ValueError(f"Invalid work item ID at index {idx}: {spec['id']}.")
            if int_id in seen_ids:
                raise ValueError(f"Duplicate work item ID #{int_id} in batch.")
            seen_ids.add(int_id)
            comp = float(spec["completed_work"]) if spec.get("completed_work") is not None else None
            specs.append(
                {
                    "id": int_id,
                    "completed_work": comp,
                    "comment": spec["comment"] if "comment" in spec else comment,
                    "done_state": spec.get("done_state") or done_state,
                }
            )
        if not specs:
            raise ValueError("Provide at least one work item via `work_item_ids` or `items`.")
    except Exception as exc:
        _raise_tool_error(exc)

    completed_summaries: List[Dict[str, Any]] = []
    current_step = "fetching work items for batch complete"

    try:
        with httpx.Client(timeout=60.0) as client:
            raw_list = fetch_work_items_by_ids(
                client,
                project,
                [s["id"] for s in specs],
                fields=(
                    "System.WorkItemType",
                    "System.Title",
                    "System.State",
                    "System.IterationPath",
                    "Microsoft.VSTS.Scheduling.RemainingWork",
                    "Microsoft.VSTS.Scheduling.OriginalEstimate",
                    "Microsoft.VSTS.Scheduling.CompletedWork",
                ),
            )
            raw_by_id = {int(r["id"]): r for r in raw_list}
            missing = [s["id"] for s in specs if s["id"] not in raw_by_id]
            if missing:
                raise ValueError(
                    f"Work item(s) not found in project '{project}': {', '.join(f'#{m}' for m in missing)}."
                )

            state_cache: Dict[str, str] = {}
            for spec in specs:
                wid = spec["id"]
                raw = raw_by_id[wid]
                current = hydrate_work_item(raw, project)
                wi_type = current.get("type") or "Task"
                current_step = f"completing #{wid} ('{current.get('title')}')"

                target_state = spec["done_state"]
                if not target_state:
                    if wi_type not in state_cache:
                        state_cache[wi_type] = get_completed_state_for_type(client, project, wi_type)
                    target_state = state_cache[wi_type]

                fields: Dict[str, Any] = {"state": target_state}
                if spec["comment"]:
                    fields["comment"] = spec["comment"]

                if wi_type == "Task":
                    raw_fields = raw.get("fields") or {}
                    if raw_fields.get("Microsoft.VSTS.Scheduling.RemainingWork") is not None:
                        fields["clear_remaining_work"] = True
                    if spec["completed_work"] is not None:
                        fields["completed_work"] = spec["completed_work"]
                    elif current["completed_work"] == 0.0:
                        inferred = current["original_estimate"] or current["remaining_work"]
                        if inferred > 0:
                            fields["completed_work"] = inferred

                updated = patch_work_item(
                    client, project, wid, fields=fields, work_item_type=wi_type
                )
                hydrated = hydrate_work_item(updated, project)
                completed_summaries.append(format_write_summary(hydrated))

        return _json_dumps(
            {
                "status": "batch_completed",
                "count": len(completed_summaries),
                "completed": completed_summaries,
            }
        )
    except Exception as exc:
        if completed_summaries:
            done_desc = ", ".join(f"#{c['id']} ({c['title']})" for c in completed_summaries)
            raise ToolError(
                f"ERROR: Batch complete failed while {current_step}: {exc}. "
                f"Partial writes remain in Azure DevOps: {len(completed_summaries)} item(s) completed "
                f"[{done_desc}]."
            ) from exc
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
                created_children.append(format_write_summary(hydrated))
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
        return _json_dumps(payload)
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
        return _json_dumps({"status": "comment_added", "project": project, "work_item_id": work_item_id})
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
    entra_mode: Optional[bool] = None,
    entra_tenants: Optional[Sequence[str]] = None,
    entra_verifier: Optional[EntraTokenVerifier] = None,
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

    if entra_verifier is None:
        if entra_mode is None:
            entra_mode = os.environ.get("ADO_TOKEN_MODE", "").strip().lower() == "entra"
        if entra_mode:
            if entra_tenants is None:
                entra_tenants = _parse_csv_env("ADO_ENTRA_TENANTS", [])
            try:
                entra_verifier = EntraTokenVerifier(parse_entra_tenants(entra_tenants))
            except ValueError as exc:
                raise RuntimeError(str(exc)) from exc

    if enforce_server_token and not tokens and entra_verifier is None:
        raise RuntimeError(
            "MCP_AUTH_TOKENS (or MCP_AUTH_TOKEN) must be set when running HTTP transport "
            "(or explicitly set MCP_REQUIRE_SERVER_TOKEN=false for PAT-only multi-tenant mode, "
            "or MCP_ALLOW_UNAUTHENTICATED=true for local-only testing, "
            "or ADO_TOKEN_MODE=entra with ADO_ENTRA_TENANTS for Gemini)."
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
        entra_verifier=entra_verifier,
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
