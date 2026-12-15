"""Azure DevOps REST API v7.1 client helpers."""

from __future__ import annotations

import base64
import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence
from urllib.parse import quote

import httpx

from ado_mcp.context import resolve_ado_config, resolve_assigned_to, resolve_today

logger = logging.getLogger(__name__)

API_VERSION = "7.1"
COMMENTS_API_VERSION = "7.1-preview.4"

CLOSED_STATES = frozenset({"Closed", "Removed", "Done"})
CLOSED_STATES_LOWER = frozenset(s.lower() for s in CLOSED_STATES)
COMPLETED_WORK_STATES = frozenset({"Closed", "Done"})
COMPLETED_WORK_STATES_LOWER = frozenset(s.lower() for s in COMPLETED_WORK_STATES)


def is_closed_state(state: Optional[str]) -> bool:
    """Returns True if state is a canonical closed/terminal state (case-insensitive)."""
    return bool(state and str(state).strip().lower() in CLOSED_STATES_LOWER)


def is_completed_work_state(state: Optional[str]) -> bool:
    """Returns True if state represents completed work (Closed/Done, case-insensitive)."""
    return bool(state and str(state).strip().lower() in COMPLETED_WORK_STATES_LOWER)

HIERARCHY_PARENT_REL = "System.LinkTypes.Hierarchy-Reverse"
HIERARCHY_CHILD_REL = "System.LinkTypes.Hierarchy-Forward"
DEPENDENCY_PRED_REL = "System.LinkTypes.Dependency-Reverse"
DEPENDENCY_SUCC_REL = "System.LinkTypes.Dependency-Forward"


class ADOError(RuntimeError):
    """Structured error raised when an Azure DevOps REST API request fails."""


def get_ado_config() -> tuple[str, str]:
    return resolve_ado_config()


def auth_headers(content_type: str = "application/json") -> Dict[str, str]:
    _, pat = get_ado_config()
    token = base64.b64encode(f":{pat}".encode("utf-8")).decode("utf-8")
    return {
        "Authorization": f"Basic {token}",
        "Content-Type": content_type,
        "Accept": "application/json",
    }


def org_url() -> str:
    org, _ = get_ado_config()
    return f"https://dev.azure.com/{quote(org, safe='')}"


def project_api_url(project: str) -> str:
    return f"{org_url()}/{quote(project, safe='')}/_apis"


def work_item_url(project: str, work_item_id: int) -> str:
    return f"{project_api_url(project)}/wit/workItems/{work_item_id}"


def raise_for_ado_status(resp: httpx.Response, context: str = "") -> None:
    if resp.is_success:
        return
    detail = ""
    try:
        body = resp.json()
        detail = body.get("message") or str(body)
    except Exception:
        detail = resp.text[:500]
    prefix = f"{context}: " if context else ""
    raise ADOError(f"{prefix}Azure DevOps API error HTTP {resp.status_code}: {detail}")


def extract_id_from_url(url: str) -> Optional[int]:
    try:
        return int(url.rstrip("/").split("/")[-1])
    except (ValueError, IndexError):
        return None


def current_or_previous_sunday(ref_date: Optional[date] = None) -> date:
    """Returns the Sunday that starts the Sunday-Saturday week containing ref_date."""
    d = ref_date or resolve_today()
    # Python weekday(): Mon=0 .. Sat=5, Sun=6 -> days since Sunday = (weekday + 1) % 7
    days_since_sun = (d.weekday() + 1) % 7
    return d - timedelta(days=days_since_sun)


def next_sunday(ref_date: Optional[date] = None) -> date:
    """Returns ref_date if it is a Sunday, otherwise the upcoming Sunday."""
    d = ref_date or resolve_today()
    days_until_sun = (6 - d.weekday()) % 7
    return d + timedelta(days=days_until_sun)


def format_ado_iso(d: date) -> str:
    """Formats a date as midnight UTC ISO-8601 string required by Azure DevOps."""
    return f"{d.isoformat()}T00:00:00Z"


def normalize_date_input(value: Optional[str]) -> Optional[str]:
    """Normalizes YYYY-MM-DD or ISO-8601 datetime strings to ADO UTC ISO format."""
    if value is None:
        return None
    s = value.strip()
    if not s:
        return ""
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        parsed = date.fromisoformat(s)
        return format_ado_iso(parsed)
    # Validate ISO datetime
    datetime.fromisoformat(s.replace("Z", "+00:00"))
    return s


def parse_ado_date(iso_str: Optional[str]) -> Optional[date]:
    if not iso_str:
        return None
    try:
        return datetime.fromisoformat(iso_str.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def format_tags(tags: Optional[Sequence[str] | str]) -> Optional[str]:
    if tags is None:
        return None
    if isinstance(tags, str):
        return tags
    cleaned = [t.strip() for t in tags if t and t.strip()]
    return "; ".join(cleaned)


def parse_tags(raw_tags: Optional[str]) -> List[str]:
    if not raw_tags:
        return []
    return [t.strip() for t in raw_tags.split(";") if t.strip()]


VALID_MULTILINE_FORMATS = {
    "markdown": "Markdown",
    "html": "Html",
}


def normalize_field_format(
    value: Optional[str],
    *,
    default: str = "markdown",
) -> str:
    """Validates a rich-text field format and returns Azure DevOps's canonical value ('Markdown' or 'Html')."""
    raw = default if value is None else str(value).strip()
    if not raw:
        raw = default
    normalized = VALID_MULTILINE_FORMATS.get(raw.lower())
    if normalized is None:
        raise ValueError(
            f"Invalid description_format '{value}'. Expected 'markdown' or 'html'."
        )
    return normalized


def hydrate_work_item(
    raw: Dict[str, Any],
    project: str,
    include_description: bool = False,
) -> Dict[str, Any]:
    fields = raw.get("fields") or {}
    relations = raw.get("relations") or []

    parent_id: Optional[int] = None
    children_ids: List[int] = []
    predecessors: List[int] = []
    successors: List[int] = []

    for rel in relations:
        rel_type = rel.get("rel", "")
        target_id = extract_id_from_url(rel.get("url", ""))
        if not target_id:
            continue
        if rel_type == HIERARCHY_PARENT_REL:
            parent_id = target_id
        elif rel_type == HIERARCHY_CHILD_REL:
            children_ids.append(target_id)
        elif rel_type == DEPENDENCY_PRED_REL:
            predecessors.append(target_id)
        elif rel_type == DEPENDENCY_SUCC_REL:
            successors.append(target_id)

    due_date_raw = fields.get("Microsoft.VSTS.Scheduling.DueDate")
    finish_date_raw = fields.get("Microsoft.VSTS.Scheduling.FinishDate")
    target_date_raw = fields.get("Microsoft.VSTS.Scheduling.TargetDate")
    start_date_raw = fields.get("Microsoft.VSTS.Scheduling.StartDate")

    due_iso = parse_ado_date(due_date_raw).isoformat() if due_date_raw and parse_ado_date(due_date_raw) else None
    finish_iso = parse_ado_date(finish_date_raw).isoformat() if finish_date_raw and parse_ado_date(finish_date_raw) else None
    target_iso = parse_ado_date(target_date_raw).isoformat() if target_date_raw and parse_ado_date(target_date_raw) else None
    start_iso = parse_ado_date(start_date_raw).isoformat() if start_date_raw and parse_ado_date(start_date_raw) else None

    assigned_raw = fields.get("System.AssignedTo")
    if isinstance(assigned_raw, dict):
        dname = assigned_raw.get("displayName") or ""
        uname = assigned_raw.get("uniqueName") or ""
        assigned_to: Optional[str] = (
            f"{dname} <{uname}>".strip() if (dname and uname) else (dname or uname or None)
        )
    elif isinstance(assigned_raw, str) and assigned_raw.strip():
        assigned_to = assigned_raw.strip()
    else:
        assigned_to = None

    item: Dict[str, Any] = {
        "id": raw["id"],
        "project": project,
        "type": fields.get("System.WorkItemType"),
        "title": fields.get("System.Title"),
        "state": fields.get("System.State"),
        "assigned_to": assigned_to,
        "iteration_path": fields.get("System.IterationPath"),
        "area_path": fields.get("System.AreaPath"),
        "remaining_work": float(fields.get("Microsoft.VSTS.Scheduling.RemainingWork") or 0.0),
        "original_estimate": float(fields.get("Microsoft.VSTS.Scheduling.OriginalEstimate") or 0.0),
        "completed_work": float(fields.get("Microsoft.VSTS.Scheduling.CompletedWork") or 0.0),
        "stack_rank": float(fields.get("Microsoft.VSTS.Common.StackRank") or 1000000.0),
        "priority": fields.get("Microsoft.VSTS.Common.Priority"),
        "due_date": due_iso,
        "finish_date": finish_iso,
        "target_date": target_iso,
        "start_date": start_iso,
        "deadline": due_iso or finish_iso or target_iso,
        "tags": parse_tags(fields.get("System.Tags")),
        "parent_id": parent_id,
        "children_ids": children_ids,
        "predecessors": predecessors,
        "successors": successors,
    }
    if include_description:
        item["description"] = fields.get("System.Description") or ""
        raw_formats = raw.get("multilineFieldsFormat") or {}
        desc_fmt = str(raw_formats.get("System.Description") or "").strip().lower()
        item["description_format"] = "markdown" if desc_fmt == "markdown" else "html"
        if fields.get("Microsoft.VSTS.Common.AcceptanceCriteria"):
            item["acceptance_criteria"] = fields.get("Microsoft.VSTS.Common.AcceptanceCriteria")
    return item


def list_projects(client: httpx.Client) -> List[Dict[str, Any]]:
    projects: List[Dict[str, Any]] = []
    continuation_token: Optional[str] = None
    seen_tokens: set[str] = set()

    for _ in range(100):
        url = f"{org_url()}/_apis/projects?api-version={API_VERSION}"
        if continuation_token:
            url += f"&continuationToken={quote(continuation_token, safe='')}"
        resp = client.get(url, headers=auth_headers())
        raise_for_ado_status(resp, "list_projects")
        for p in resp.json().get("value", []):
            projects.append(
                {
                    "id": p.get("id"),
                    "name": p.get("name"),
                    "description": p.get("description") or "",
                    "state": p.get("state"),
                    "visibility": p.get("visibility"),
                }
            )
        next_token = (resp.headers.get("x-ms-continuationtoken") or "").strip()
        if not next_token or next_token in seen_tokens:
            break
        seen_tokens.add(next_token)
        continuation_token = next_token

    return projects


def fetch_project_items(
    client: httpx.Client,
    project: str,
    include_done: bool = False,
    include_descriptions: bool = False,
) -> List[Dict[str, Any]]:
    """Queries work items in a project via WIQL and hydrates fields + relations."""
    wiql_url = f"{project_api_url(project)}/wit/wiql?api-version={API_VERSION}"
    state_clause = "" if include_done else "AND [System.State] NOT IN ('Closed', 'Removed', 'Done') "
    query = {
        "query": (
            "SELECT [System.Id] FROM WorkItems "
            "WHERE [System.TeamProject] = @project "
            f"{state_clause}"
            "ORDER BY [Microsoft.VSTS.Common.StackRank] ASC, [System.Id] ASC"
        )
    }
    resp = client.post(wiql_url, headers=auth_headers(), json=query)
    raise_for_ado_status(resp, f"fetch_project_items({project})")
    work_items_ref = resp.json().get("workItems", [])
    if not work_items_ref:
        return []

    ids = [str(w["id"]) for w in work_items_ref]
    hydrated: List[Dict[str, Any]] = []

    for i in range(0, len(ids), 200):
        chunk = ",".join(ids[i : i + 200])
        items_url = (
            f"{project_api_url(project)}/wit/workitems"
            f"?ids={chunk}&$expand=relations&api-version={API_VERSION}"
        )
        r = client.get(items_url, headers=auth_headers())
        raise_for_ado_status(r, f"hydrate_work_items({project})")
        for raw in r.json().get("value", []):
            hydrated.append(hydrate_work_item(raw, project, include_description=include_descriptions))
    return hydrated


def fetch_raw_work_item(client: httpx.Client, project: str, work_item_id: int) -> Dict[str, Any]:
    url = f"{project_api_url(project)}/wit/workitems/{work_item_id}?$expand=relations&api-version={API_VERSION}"
    resp = client.get(url, headers=auth_headers())
    raise_for_ado_status(resp, f"get_work_item(#{work_item_id})")
    return resp.json()


def fetch_work_item_comments(client: httpx.Client, project: str, work_item_id: int) -> List[Dict[str, Any]]:
    url = f"{project_api_url(project)}/wit/workItems/{work_item_id}/comments?api-version={COMMENTS_API_VERSION}"
    resp = client.get(url, headers=auth_headers())
    raise_for_ado_status(resp, f"fetch_work_item_comments(#{work_item_id})")
    comments = []
    for c in resp.json().get("comments", []):
        comments.append(
            {
                "id": c.get("id"),
                "text": c.get("text", ""),
                "created_by": (c.get("createdBy") or {}).get("displayName"),
                "created_date": c.get("createdDate"),
            }
        )
    return comments


def get_completed_state_for_type(client: httpx.Client, project: str, work_item_type: str) -> str:
    """Queries ADO work item type states to find the canonical Completed state (Closed/Done)."""
    url = (
        f"{project_api_url(project)}/wit/workitemtypes/"
        f"{quote(work_item_type, safe='')}/states?api-version={API_VERSION}"
    )
    resp = client.get(url, headers=auth_headers())
    raise_for_ado_status(resp, f"get_completed_state_for_type({project}, {work_item_type})")
    states = resp.json().get("value", [])
    for st in states:
        if st.get("category") == "Completed" and st.get("name"):
            return str(st["name"])
    raise ADOError(
        f"No Completed-category state found for work item type '{work_item_type}' in project '{project}'. "
        "Pass done_state explicitly."
    )


def _flatten_iteration_nodes(
    children: List[Dict[str, Any]],
    project: str,
    parent_rel: str = "",
) -> List[Dict[str, Any]]:
    """Recursively flattens nested iteration nodes, skipping pure undated folder containers."""
    flattened: List[Dict[str, Any]] = []
    for node in children:
        name = str(node.get("name") or "").strip()
        if not name:
            continue
        rel_path = f"{parent_rel}\\{name}" if parent_rel else name
        attrs = node.get("attributes") or {}
        has_dates = bool(attrs.get("startDate") or attrs.get("finishDate"))
        sub_children = node.get("children") or []

        entry = dict(node)
        entry["relative_path"] = rel_path
        entry["iteration_path"] = f"{project}\\{rel_path}"

        if sub_children:
            if has_dates:
                flattened.append(entry)
            flattened.extend(_flatten_iteration_nodes(sub_children, project, parent_rel=rel_path))
        else:
            flattened.append(entry)
    return flattened


def get_iteration_nodes(client: httpx.Client, project: str) -> List[Dict[str, Any]]:
    """Fetches flattened iteration classification nodes (including nested sprints) sorted chronologically."""
    url = f"{project_api_url(project)}/wit/classificationnodes/Iterations?$depth=10&api-version={API_VERSION}"
    resp = client.get(url, headers=auth_headers())
    raise_for_ado_status(resp, f"get_iteration_nodes({project})")
    root = resp.json()
    flattened = _flatten_iteration_nodes(root.get("children") or [], project)
    flattened.sort(
        key=lambda c: (
            (c.get("attributes") or {}).get("startDate") or "9999-12-31",
            c.get("relative_path") or c.get("name", ""),
        )
    )
    return flattened


def get_project_iterations(client: httpx.Client, project: str) -> List[str]:
    """Returns ordered iteration paths (e.g. ['MyProject\\Iteration 1', 'MyProject\\Release 1\\Sprint 1'])."""
    return [c["iteration_path"] for c in get_iteration_nodes(client, project)]


def classify_iteration_timeframe(
    start_iso: Optional[str],
    finish_iso: Optional[str],
    today: Optional[date] = None,
) -> str:
    ref = today or resolve_today()
    s = parse_ado_date(start_iso)
    f = parse_ado_date(finish_iso)
    if s and f:
        if f < ref:
            return "past"
        if s <= ref <= f:
            return "current"
        return "future"
    return "undated"


def get_default_team_name(client: httpx.Client, project: str) -> Optional[str]:
    """Looks up the project's real default team name from Azure DevOps project metadata."""
    url = f"{org_url()}/_apis/projects/{quote(project, safe='')}?api-version={API_VERSION}"
    try:
        resp = client.get(url, headers=auth_headers())
    except Exception as exc:
        logger.warning("Failed to fetch project metadata for '%s': %s", project, exc)
        return None
    if not resp.is_success:
        return None
    default_team = resp.json().get("defaultTeam") or {}
    name = default_team.get("name") or default_team.get("id")
    return str(name) if name else None


def subscribe_team_to_iteration(
    client: httpx.Client,
    project: str,
    identifier: str,
    *,
    team_name: Optional[str] = None,
) -> Optional[str]:
    """
    Adds the iteration GUID to the project's default team so it shows on Sprint boards.
    Returns None on success (including 409 already-subscribed), or a warning string on failure.
    """
    resolved_team = team_name or get_default_team_name(client, project) or f"{project} Team"
    team_url = (
        f"{org_url()}/{quote(project, safe='')}/{quote(resolved_team, safe='')}"
        f"/_apis/work/teamsettings/iterations?api-version={API_VERSION}"
    )
    resp = client.post(team_url, headers=auth_headers(), json={"id": identifier})
    if resp.is_success or resp.status_code == 409:
        return None

    detail = ""
    try:
        body = resp.json()
        detail = body.get("message") or str(body)
    except Exception:
        detail = resp.text[:300]
    warning = (
        f"Sprint board subscription failed for team '{resolved_team}' in project '{project}' "
        f"(iteration {identifier}): HTTP {resp.status_code} {detail}".strip()
    )
    logger.warning(warning)
    return warning


def _ensure_parent_iteration_containers(
    client: httpx.Client,
    project: str,
    parent_parts: Sequence[str],
) -> None:
    """Ensures intermediate folder nodes exist for nested iteration paths (e.g. Release 1\\Sprint 1)."""
    prefix_segments: List[str] = []
    for segment in parent_parts:
        if prefix_segments:
            encoded_parent = "/".join(quote(p, safe="") for p in prefix_segments)
            url = (
                f"{project_api_url(project)}/wit/classificationnodes/Iterations/"
                f"{encoded_parent}?api-version={API_VERSION}"
            )
        else:
            url = f"{project_api_url(project)}/wit/classificationnodes/Iterations?api-version={API_VERSION}"
        resp = client.post(url, headers=auth_headers(), json={"name": segment})
        if not resp.is_success and resp.status_code != 409:
            raise_for_ado_status(resp, f"create_iteration_container({segment})")
        prefix_segments.append(segment)


def ensure_iteration_exists(
    client: httpx.Client,
    project: str,
    iteration_name: str,
    *,
    start_date: Optional[date] = None,
    finish_date: Optional[date] = None,
    today: Optional[date] = None,
    backfill_undated: bool = False,
    warnings: Optional[List[str]] = None,
) -> str:
    """
    Ensures an iteration node exists (supporting both flat and nested paths like 'Release 1\\Sprint 1').
    When creating a missing node, uses explicit start_date/finish_date if supplied, otherwise anchors
    a 7-day Sunday-Saturday sprint strictly in the current or future week (never in the past).
    Existing undated nodes are left untouched unless backfill_undated=True.
    """
    rel_path = iteration_name.strip("\\")
    nodes = get_iteration_nodes(client, project)
    full_path = f"{project}\\{rel_path}"
    ref = today or resolve_today()

    latest_finish: Optional[date] = None
    for node in nodes:
        attrs = node.get("attributes") or {}
        f_date = parse_ado_date(attrs.get("finishDate"))
        if f_date and (latest_finish is None or f_date > latest_finish):
            latest_finish = f_date

    if start_date is not None and finish_date is not None:
        start_sun = start_date
        finish_sat = finish_date
    elif latest_finish is not None and latest_finish >= ref:
        candidate = latest_finish + timedelta(days=1)
        start_sun = next_sunday(candidate)
        finish_sat = start_sun + timedelta(days=6)
    else:
        start_sun = current_or_previous_sunday(ref)
        finish_sat = start_sun + timedelta(days=6)

    date_attributes = {
        "startDate": format_ado_iso(start_sun),
        "finishDate": format_ado_iso(finish_sat),
    }

    for node in nodes:
        node_rel = node.get("relative_path") or node.get("name")
        if node_rel == rel_path:
            attrs = node.get("attributes") or {}
            if backfill_undated and (not attrs.get("startDate") or not attrs.get("finishDate")):
                encoded_rel = "/".join(quote(p, safe="") for p in rel_path.split("\\") if p)
                patch_url = (
                    f"{project_api_url(project)}/wit/classificationnodes/Iterations/"
                    f"{encoded_rel}?api-version={API_VERSION}"
                )
                r = client.patch(
                    patch_url, headers=auth_headers(), json={"attributes": date_attributes}
                )
                raise_for_ado_status(r, f"patch_iteration({rel_path})")
            if node.get("identifier"):
                warn = subscribe_team_to_iteration(client, project, node["identifier"])
                if warn and warnings is not None:
                    warnings.append(warn)
            return full_path

    parts = [p for p in rel_path.split("\\") if p]
    if len(parts) > 1:
        _ensure_parent_iteration_containers(client, project, parts[:-1])
        encoded_parent = "/".join(quote(p, safe="") for p in parts[:-1])
        url = (
            f"{project_api_url(project)}/wit/classificationnodes/Iterations/"
            f"{encoded_parent}?api-version={API_VERSION}"
        )
        leaf_name = parts[-1]
    else:
        url = f"{project_api_url(project)}/wit/classificationnodes/Iterations?api-version={API_VERSION}"
        leaf_name = rel_path

    payload = {"name": leaf_name, "attributes": date_attributes}
    resp = client.post(url, headers=auth_headers(), json=payload)
    raise_for_ado_status(resp, f"create_iteration({rel_path})")
    created = resp.json()
    if created.get("identifier"):
        warn = subscribe_team_to_iteration(client, project, created["identifier"])
        if warn and warnings is not None:
            warnings.append(warn)
    return full_path


def build_field_patches(
    fields: Dict[str, Any],
    work_item_type: Optional[str] = None,
    *,
    is_create: bool = False,
) -> List[Dict[str, Any]]:
    """Converts normalized high-level field names to Azure DevOps JSON Patch operations."""
    clear_remaining = bool(fields.get("clear_remaining_work"))
    raw_remaining = fields.get("remaining_work")
    if (
        not clear_remaining
        and raw_remaining is not None
        and float(raw_remaining) == 0.0
        and is_closed_state(fields.get("state"))
    ):
        clear_remaining = True

    field_map = {
        "title": "/fields/System.Title",
        "state": "/fields/System.State",
        "iteration_path": "/fields/System.IterationPath",
        "area_path": "/fields/System.AreaPath",
        "stack_rank": "/fields/Microsoft.VSTS.Common.StackRank",
        "priority": "/fields/Microsoft.VSTS.Common.Priority",
        "remaining_work": "/fields/Microsoft.VSTS.Scheduling.RemainingWork",
        "original_estimate": "/fields/Microsoft.VSTS.Scheduling.OriginalEstimate",
        "completed_work": "/fields/Microsoft.VSTS.Scheduling.CompletedWork",
        "comment": "/fields/System.History",
    }
    patch_doc: List[Dict[str, Any]] = []
    for key, path in field_map.items():
        if key == "remaining_work" and clear_remaining:
            if not is_create:
                patch_doc.append({"op": "remove", "path": path})
            continue
        if key in fields and fields[key] is not None:
            patch_doc.append({"op": "add", "path": path, "value": fields[key]})

    # Validate description_format upfront whenever explicitly supplied
    raw_desc_format = fields.get("description_format")
    resolved_desc_format = (
        normalize_field_format(raw_desc_format)
        if raw_desc_format is not None
        else normalize_field_format(None)
    )

    if "description" in fields and fields["description"] is not None:
        patch_doc.append(
            {"op": "add", "path": "/fields/System.Description", "value": fields["description"]}
        )
        if resolved_desc_format == "Markdown":
            patch_doc.append(
                {
                    "op": "add",
                    "path": "/multilineFieldsFormat/System.Description",
                    "value": "Markdown",
                }
            )

    # In ADO Agile templates: Task/User Story use FinishDate, Feature/Epic use TargetDate, Issue uses DueDate.
    # Resolve `due_date` to the native scheduling date field for that type unless explicit finish_date/target_date is given.
    resolved_dates = dict(fields)
    if resolved_dates.get("due_date") is not None and work_item_type:
        if work_item_type in ("Task", "User Story") and resolved_dates.get("finish_date") is None:
            resolved_dates["finish_date"] = resolved_dates.pop("due_date")
        elif work_item_type in ("Feature", "Epic") and resolved_dates.get("target_date") is None:
            resolved_dates["target_date"] = resolved_dates.pop("due_date")

    for date_key, path in (
        ("due_date", "/fields/Microsoft.VSTS.Scheduling.DueDate"),
        ("finish_date", "/fields/Microsoft.VSTS.Scheduling.FinishDate"),
        ("target_date", "/fields/Microsoft.VSTS.Scheduling.TargetDate"),
        ("start_date", "/fields/Microsoft.VSTS.Scheduling.StartDate"),
    ):
        if date_key in resolved_dates and resolved_dates[date_key] is not None:
            norm = normalize_date_input(resolved_dates[date_key])
            if norm == "":
                patch_doc.append({"op": "remove", "path": path})
            else:
                patch_doc.append({"op": "add", "path": path, "value": norm})

    if "assigned_to" in fields and fields["assigned_to"] is not None:
        assignee = str(fields["assigned_to"]).strip()
        if assignee == "":
            patch_doc.append({"op": "remove", "path": "/fields/System.AssignedTo"})
        else:
            patch_doc.append({"op": "add", "path": "/fields/System.AssignedTo", "value": assignee})

    if "tags" in fields and fields["tags"] is not None:
        patch_doc.append({"op": "add", "path": "/fields/System.Tags", "value": format_tags(fields["tags"])})

    return patch_doc


def create_work_item(
    client: httpx.Client,
    project: str,
    work_item_type: str,
    fields: Dict[str, Any],
    parent_id: Optional[int] = None,
    predecessor_ids: Optional[Sequence[int]] = None,
    successor_ids: Optional[Sequence[int]] = None,
    *,
    ensure_iteration: bool = True,
    warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    fields = dict(fields)
    resolved_assignee = resolve_assigned_to(fields.get("assigned_to"))
    if resolved_assignee is None or str(resolved_assignee).strip() == "":
        fields.pop("assigned_to", None)
    else:
        fields["assigned_to"] = str(resolved_assignee).strip()

    iteration_path = fields.get("iteration_path")
    if ensure_iteration and iteration_path and "\\" in iteration_path:
        iter_name = iteration_path.split("\\", 1)[1]
        ensure_iteration_exists(client, project, iter_name, warnings=warnings)

    patch_doc = build_field_patches(fields, work_item_type=work_item_type, is_create=True)
    if parent_id:
        patch_doc.append(
            {
                "op": "add",
                "path": "/relations/-",
                "value": {
                    "rel": HIERARCHY_PARENT_REL,
                    "url": work_item_url(project, parent_id),
                },
            }
        )
    for pid in predecessor_ids or []:
        patch_doc.append(
            {
                "op": "add",
                "path": "/relations/-",
                "value": {
                    "rel": DEPENDENCY_PRED_REL,
                    "url": work_item_url(project, pid),
                },
            }
        )
    for sid in successor_ids or []:
        patch_doc.append(
            {
                "op": "add",
                "path": "/relations/-",
                "value": {
                    "rel": DEPENDENCY_SUCC_REL,
                    "url": work_item_url(project, sid),
                },
            }
        )

    url = (
        f"{project_api_url(project)}/wit/workitems/"
        f"${quote(work_item_type, safe='')}?api-version={API_VERSION}"
    )
    resp = client.post(url, headers=auth_headers("application/json-patch+json"), json=patch_doc)
    raise_for_ado_status(resp, f"create_work_item({work_item_type})")
    return resp.json()


def patch_work_item(
    client: httpx.Client,
    project: str,
    work_item_id: int,
    fields: Optional[Dict[str, Any]] = None,
    work_item_type: Optional[str] = None,
    parent_id: Optional[int] = None,
    clear_parent: bool = False,
    add_predecessor_ids: Optional[Sequence[int]] = None,
    remove_predecessor_ids: Optional[Sequence[int]] = None,
    add_successor_ids: Optional[Sequence[int]] = None,
    remove_successor_ids: Optional[Sequence[int]] = None,
    *,
    ensure_iteration: bool = True,
    warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    fields = dict(fields or {})
    iteration_path = fields.get("iteration_path")
    if ensure_iteration and iteration_path and "\\" in iteration_path:
        iter_name = iteration_path.split("\\", 1)[1]
        ensure_iteration_exists(client, project, iter_name, warnings=warnings)

    needs_relation_inspection = bool(
        parent_id is not None
        or clear_parent
        or add_predecessor_ids
        or remove_predecessor_ids
        or add_successor_ids
        or remove_successor_ids
    )
    needs_type_lookup = bool(fields.get("due_date") is not None and not work_item_type)

    raw: Optional[Dict[str, Any]] = None
    if needs_relation_inspection or needs_type_lookup:
        raw = fetch_raw_work_item(client, project, work_item_id)
        if not work_item_type:
            work_item_type = (raw.get("fields") or {}).get("System.WorkItemType")

    patch_doc = build_field_patches(fields, work_item_type=work_item_type)

    if needs_relation_inspection and raw is not None:
        existing_rels = raw.get("relations") or []

        indices_to_remove: set[int] = set()
        existing_pred_ids: set[int] = set()
        existing_succ_ids: set[int] = set()
        existing_parent_id: Optional[int] = None

        remove_preds = set(remove_predecessor_ids or [])
        remove_succs = set(remove_successor_ids or [])

        for idx, rel in enumerate(existing_rels):
            rel_type = rel.get("rel", "")
            target = extract_id_from_url(rel.get("url", ""))
            if rel_type == HIERARCHY_PARENT_REL:
                existing_parent_id = target
                if clear_parent or (parent_id is not None and target != parent_id):
                    indices_to_remove.add(idx)
            elif rel_type == DEPENDENCY_PRED_REL and target is not None:
                existing_pred_ids.add(target)
                if target in remove_preds:
                    indices_to_remove.add(idx)
            elif rel_type == DEPENDENCY_SUCC_REL and target is not None:
                existing_succ_ids.add(target)
                if target in remove_succs:
                    indices_to_remove.add(idx)

        # Remove relations in descending index order so indices don't shift
        for idx in sorted(indices_to_remove, reverse=True):
            patch_doc.append({"op": "remove", "path": f"/relations/{idx}"})

        if parent_id is not None and not clear_parent and parent_id != existing_parent_id:
            patch_doc.append(
                {
                    "op": "add",
                    "path": "/relations/-",
                    "value": {
                        "rel": HIERARCHY_PARENT_REL,
                        "url": work_item_url(project, parent_id),
                    },
                }
            )

        for pid in add_predecessor_ids or []:
            if pid != work_item_id and pid not in existing_pred_ids:
                patch_doc.append(
                    {
                        "op": "add",
                        "path": "/relations/-",
                        "value": {
                            "rel": DEPENDENCY_PRED_REL,
                            "url": work_item_url(project, pid),
                        },
                    }
                )
                existing_pred_ids.add(pid)

        for sid in add_successor_ids or []:
            if sid != work_item_id and sid not in existing_succ_ids:
                patch_doc.append(
                    {
                        "op": "add",
                        "path": "/relations/-",
                        "value": {
                            "rel": DEPENDENCY_SUCC_REL,
                            "url": work_item_url(project, sid),
                        },
                    }
                )
                existing_succ_ids.add(sid)

    if not patch_doc:
        return fetch_raw_work_item(client, project, work_item_id)

    url = f"{project_api_url(project)}/wit/workitems/{work_item_id}?api-version={API_VERSION}"
    resp = client.patch(url, headers=auth_headers("application/json-patch+json"), json=patch_doc)
    raise_for_ado_status(resp, f"patch_work_item(#{work_item_id})")
    return resp.json()
