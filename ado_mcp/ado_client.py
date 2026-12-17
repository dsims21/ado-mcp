"""Azure DevOps REST API v7.1 client helpers."""

from __future__ import annotations

import base64
import contextvars
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from ado_mcp.context import (
    get_request_context,
    resolve_ado_config,
    resolve_assigned_to,
    resolve_timezone,
    resolve_today,
)

logger = logging.getLogger(__name__)

API_VERSION = "7.1"
COMMENTS_API_VERSION = "7.1-preview.4"

CLOSED_STATES = frozenset({"Closed", "Removed", "Done"})
CLOSED_STATES_LOWER = frozenset(s.lower() for s in CLOSED_STATES)
COMPLETED_WORK_STATES = frozenset({"Closed", "Done"})
COMPLETED_WORK_STATES_LOWER = frozenset(s.lower() for s in COMPLETED_WORK_STATES)

VALID_ITEM_FIELDS = frozenset(
    {
        "id",
        "project",
        "type",
        "title",
        "state",
        "assigned_to",
        "iteration_path",
        "area_path",
        "remaining_work",
        "original_estimate",
        "completed_work",
        "stack_rank",
        "priority",
        "due_date",
        "target_date",
        "start_date",
        "created_date",
        "changed_date",
        "closed_date",
        "tags",
        "parent_id",
        "children_ids",
        "predecessors",
        "successors",
        "description",
        "description_format",
        "acceptance_criteria",
        "comments",
        "comments_error",
        "days_overdue",
    }
)

# Present on a full hydrate, but noisy when repeated on every board row.
BOARD_DEFAULT_OMITTED_FIELDS: Tuple[str, ...] = (
    "stack_rank",
    "created_date",
    "changed_date",
    "assigned_to",
)

DEFAULT_SEARCH_FIELDS: Tuple[str, ...] = (
    "id",
    "project",
    "type",
    "title",
    "state",
    "parent_id",
    "iteration_path",
    "due_date",
    "remaining_work",
    "tags",
)

DEFAULT_CLOSED_FIELDS: Tuple[str, ...] = (
    "id",
    "project",
    "type",
    "title",
    "state",
    "iteration_path",
    "due_date",
    "closed_date",
    "completed_work",
    "tags",
    "parent_id",
)

_RELATIVE_DAYS_RE = re.compile(r"^(\d+)d$", re.IGNORECASE)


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
    """
    Authorization for Azure DevOps.

    PAT credentials use Basic auth with an empty username. Entra access tokens are
    forwarded unchanged as Bearer; they are not base64-encoded as a PAT.
    """
    _, secret = get_ado_config()
    ctx = get_request_context()
    if ctx and ctx.credential_scheme == "bearer":
        authorization = f"Bearer {secret}"
    else:
        token = base64.b64encode(f":{secret}".encode("utf-8")).decode("utf-8")
        authorization = f"Basic {token}"
    return {
        "Authorization": authorization,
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


def parse_ado_datetime(iso_str: Optional[str]) -> Optional[datetime]:
    """Parses an ADO ISO-8601 timestamp into a timezone-aware UTC datetime."""
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def resolve_date_keyword(value: str, today: date) -> date:
    """
    Resolves a YYYY-MM-DD date, ISO timestamp, or relative keyword
    ('today', 'yesterday', 'tomorrow', 'this_week', 'last_week', 'Nd') to a calendar date.
    """
    s = value.strip()
    if not s:
        raise ValueError("Date filter value cannot be empty.")
    low = s.lower()
    if low == "today":
        return today
    if low == "yesterday":
        return today - timedelta(days=1)
    if low == "tomorrow":
        return today + timedelta(days=1)
    if low == "this_week":
        return current_or_previous_sunday(today)
    if low == "last_week":
        return current_or_previous_sunday(today) - timedelta(days=7)
    rel_match = _RELATIVE_DAYS_RE.fullmatch(low)
    if rel_match:
        return today - timedelta(days=int(rel_match.group(1)))
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        return date.fromisoformat(s)
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError as exc:
        raise ValueError(
            f"Invalid date value '{value}'. Use YYYY-MM-DD, ISO-8601 datetime, or one of: "
            "'today', 'yesterday', 'tomorrow', 'this_week', 'last_week', '<N>d' (e.g. '7d')."
        ) from exc


def resolve_datetime_bound(
    value: str,
    *,
    today: date,
    tz_name: Optional[str] = None,
    end_of_day: bool = False,
) -> datetime:
    """
    Resolves a date keyword, YYYY-MM-DD, or ISO-8601 timestamp into a UTC-aware datetime
    anchored in the caller's IANA timezone (or local timezone if unconfigured).
    """
    s = value.strip()
    if not s:
        raise ValueError("Datetime filter value cannot be empty.")
    tz = ZoneInfo(tz_name) if tz_name else datetime.now().astimezone().tzinfo
    assert tz is not None

    if s[0].isdigit() and ("T" in s or "t" in s or (" " in s and ":" in s)):
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"Invalid ISO-8601 datetime '{value}'.") from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return dt.astimezone(timezone.utc)

    cal_date = resolve_date_keyword(s, today)
    bound_time = time(23, 59, 59, 999999) if end_of_day else time.min
    return datetime.combine(cal_date, bound_time, tzinfo=tz).astimezone(timezone.utc)


def format_ado_utc_timestamp(dt: datetime) -> str:
    """Formats a datetime as an ADO WIQL UTC timestamp string (YYYY-MM-DDTHH:MM:SSZ)."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _escape_wiql_str(value: str) -> str:
    """Escapes single quotes for safe interpolation inside WIQL single-quoted literals."""
    return value.replace("'", "''")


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


def validate_fields(fields: Sequence[str]) -> List[str]:
    """Validates requested work item projection field names and preserves order."""
    cleaned: List[str] = []
    unknown: List[str] = []
    for f in fields:
        name = str(f).strip()
        if not name:
            continue
        if name not in VALID_ITEM_FIELDS:
            unknown.append(name)
        elif name not in cleaned:
            cleaned.append(name)
    if unknown:
        valid_str = ", ".join(sorted(VALID_ITEM_FIELDS))
        raise ValueError(
            f"Unknown work item field(s): {', '.join(unknown)}. Valid fields: {valid_str}."
        )
    if not cleaned:
        raise ValueError("fields must contain at least one valid field name when provided.")
    return cleaned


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

    wi_type = fields.get("System.WorkItemType")

    due_date_raw = fields.get("Microsoft.VSTS.Scheduling.DueDate")
    finish_date_raw = fields.get("Microsoft.VSTS.Scheduling.FinishDate")
    target_date_raw = fields.get("Microsoft.VSTS.Scheduling.TargetDate")
    start_date_raw = fields.get("Microsoft.VSTS.Scheduling.StartDate")

    due_dt = parse_ado_date(due_date_raw)
    finish_dt = parse_ado_date(finish_date_raw)
    target_dt = parse_ado_date(target_date_raw)
    start_dt = parse_ado_date(start_date_raw)

    due_iso = due_dt.isoformat() if due_dt else None
    finish_iso = finish_dt.isoformat() if finish_dt else None
    target_iso = target_dt.isoformat() if target_dt else None
    start_iso = start_dt.isoformat() if start_dt else None

    # Unify ADO's type-specific scheduling date fields into a single canonical `due_date`
    # matching build_field_patches: Task/User Story -> FinishDate, Feature/Epic -> TargetDate, others -> DueDate.
    if wi_type in ("Task", "User Story"):
        effective_due = finish_iso or due_iso or target_iso
    elif wi_type in ("Feature", "Epic"):
        effective_due = target_iso or due_iso or finish_iso
    else:
        effective_due = due_iso or finish_iso or target_iso

    distinct_target = target_iso if (target_iso and target_iso != effective_due) else None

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
        "type": wi_type,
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
        "due_date": effective_due,
        "target_date": distinct_target,
        "start_date": start_iso,
        "created_date": fields.get("System.CreatedDate"),
        "changed_date": fields.get("System.ChangedDate"),
        "closed_date": fields.get("Microsoft.VSTS.Common.ClosedDate"),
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


def shape_work_item(
    item: Dict[str, Any],
    *,
    fields: Optional[Sequence[str]] = None,
    drop_nulls: bool = True,
    omit_project: bool = False,
    omit_default_area: bool = True,
) -> Dict[str, Any]:
    """
    Projects a hydrated work item to caller-selected fields and optionally prunes
    nulls, empty collections/strings, redundant project/area values, and zero non-Task hours.
    """
    if fields is not None:
        selected = validate_fields(fields)
        out: Dict[str, Any] = {}
        for k in selected:
            if k in item:
                out[k] = item[k]
        if not drop_nulls:
            return out
        pruned: Dict[str, Any] = {}
        has_comments_err = bool(item.get("comments_error"))
        for k, v in out.items():
            if k == "comments" and has_comments_err:
                pruned[k] = v
                continue
            if v is None or v == [] or v == "":
                continue
            pruned[k] = v
        return pruned

    result = dict(item)
    if omit_project:
        result.pop("project", None)

    if not drop_nulls:
        return result

    proj_name = item.get("project")
    if omit_default_area and proj_name and result.get("area_path") == proj_name:
        result.pop("area_path", None)

    wi_type = item.get("type")
    if wi_type != "Task":
        for wk in ("remaining_work", "original_estimate", "completed_work"):
            if result.get(wk) == 0.0:
                result.pop(wk, None)
    else:
        for wk in ("original_estimate", "completed_work"):
            if result.get(wk) == 0.0:
                result.pop(wk, None)
        if result.get("remaining_work") == 0.0 and is_closed_state(item.get("state")):
            result.pop("remaining_work", None)

    has_comments_err = bool(result.get("comments_error"))
    pruned_full: Dict[str, Any] = {}
    for k, v in result.items():
        if k == "comments" and has_comments_err:
            pruned_full[k] = v
            continue
        if v is None or v == [] or v == "":
            continue
        pruned_full[k] = v
    return pruned_full


def format_write_summary(
    item: Dict[str, Any],
    *,
    include_description_format: bool = False,
) -> Dict[str, Any]:
    """Returns a compact confirmation summary for create/update/complete/split write replies."""
    summary: Dict[str, Any] = {
        "id": item["id"],
        "title": item.get("title"),
        "state": item.get("state"),
    }
    if item.get("iteration_path"):
        summary["iteration_path"] = item["iteration_path"]
    if item.get("due_date"):
        summary["due_date"] = item["due_date"]
    if item.get("parent_id") is not None:
        summary["parent_id"] = item["parent_id"]

    wi_type = item.get("type")
    rem = float(item.get("remaining_work") or 0.0)
    comp = float(item.get("completed_work") or 0.0)
    if wi_type == "Task" or rem > 0.0:
        summary["remaining_work"] = rem
    if comp > 0.0 or (wi_type == "Task" and is_completed_work_state(item.get("state"))):
        summary["completed_work"] = comp
    if include_description_format and item.get("description_format"):
        summary["description_format"] = item["description_format"]
    return summary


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


def fetch_work_items_by_ids(
    client: httpx.Client,
    project: str,
    ids: Sequence[int],
    *,
    include_descriptions: bool = False,
    fields: Optional[Sequence[str]] = None,
    comment_counts_out: Optional[Dict[int, int]] = None,
) -> List[Dict[str, Any]]:
    """
    Batch-fetches work items by ID (chunks of 200).
    When `fields` is provided, requests only those raw ADO field reference names (no $expand=relations)
    and returns raw ADO dicts; otherwise expands relations and returns hydrated work item dicts.
    """
    unique_ids = list(dict.fromkeys(int(i) for i in ids))
    if not unique_ids:
        return []

    results: List[Dict[str, Any]] = []
    for i in range(0, len(unique_ids), 200):
        chunk = ",".join(str(x) for x in unique_ids[i : i + 200])
        if fields:
            fields_param = ",".join(fields)
            items_url = (
                f"{project_api_url(project)}/wit/workitems"
                f"?ids={chunk}&fields={quote(fields_param, safe=',.')}&api-version={API_VERSION}"
            )
        else:
            items_url = (
                f"{project_api_url(project)}/wit/workitems"
                f"?ids={chunk}&$expand=relations&api-version={API_VERSION}"
            )
        r = client.get(items_url, headers=auth_headers())
        raise_for_ado_status(r, f"hydrate_work_items({project})")
        for raw in r.json().get("value", []):
            if fields:
                results.append(raw)
            else:
                raw_fields = raw.get("fields") or {}
                if comment_counts_out is not None and "System.CommentCount" in raw_fields:
                    try:
                        comment_counts_out[raw["id"]] = int(raw_fields["System.CommentCount"])
                    except (TypeError, ValueError):
                        pass
                results.append(hydrate_work_item(raw, project, include_description=include_descriptions))
    return results


def _resolve_iteration_filter(
    client: httpx.Client,
    project: str,
    iteration: str,
    *,
    today: date,
    iteration_nodes: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[Optional[str], bool]:
    """
    Resolves an iteration filter ('@current', '@previous', full path, relative path, or leaf name)
    to `(exact_iteration_path, matched_or_unresolvable)`.
    Returns `(None, False)` when '@current' or '@previous' does not exist in the project.
    """
    cleaned = iteration.strip().strip("\\")
    if not cleaned:
        raise ValueError("iteration filter cannot be empty.")
    low = cleaned.lower()

    if low in ("@current", "@previous"):
        nodes = iteration_nodes if iteration_nodes is not None else get_iteration_nodes(client, project)
        if low == "@current":
            for n in nodes:
                attrs = n.get("attributes") or {}
                if classify_iteration_timeframe(attrs.get("startDate"), attrs.get("finishDate"), today=today) == "current":
                    return n.get("iteration_path") or f"{project}\\{n['name']}", True
            return None, False
        past_nodes: List[Tuple[date, str]] = []
        for n in nodes:
            attrs = n.get("attributes") or {}
            if classify_iteration_timeframe(attrs.get("startDate"), attrs.get("finishDate"), today=today) == "past":
                f_dt = parse_ado_date(attrs.get("finishDate")) or date.min
                path = n.get("iteration_path") or f"{project}\\{n['name']}"
                past_nodes.append((f_dt, path))
        if not past_nodes:
            return None, False
        past_nodes.sort(key=lambda pair: pair[0])
        return past_nodes[-1][1], True

    if low.startswith(f"{project.lower()}\\") or low == project.lower():
        return cleaned, True

    if iteration_nodes is not None:
        for n in iteration_nodes:
            path = n.get("iteration_path") or f"{project}\\{n['name']}"
            rel = (n.get("relative_path") or n.get("name") or "").strip("\\")
            leaf = path.split("\\")[-1]
            if rel.lower() == low or leaf.lower() == low or path.lower() == low:
                return path, True

    if "\\" in cleaned:
        return f"{project}\\{cleaned}", True
    return None, True


def query_project_items(
    client: httpx.Client,
    project: str,
    *,
    include_done: bool = False,
    include_descriptions: bool = False,
    states: Optional[Sequence[str]] = None,
    work_item_types: Optional[Sequence[str]] = None,
    tags: Optional[Sequence[str]] = None,
    tag_match: str = "any",
    iteration: Optional[str] = None,
    iteration_nodes: Optional[List[Dict[str, Any]]] = None,
    query: Optional[str] = None,
    search_descriptions: bool = False,
    due_on: Optional[str] = None,
    due_before: Optional[str] = None,
    due_after: Optional[str] = None,
    changed_since: Optional[str] = None,
    closed_since: Optional[str] = None,
    closed_until: Optional[str] = None,
    today: Optional[date] = None,
    timezone_name: Optional[str] = None,
    comment_counts_out: Optional[Dict[int, int]] = None,
) -> List[Dict[str, Any]]:
    """
    Queries work items in a project using server-side WIQL filtering (with automatic fallback
    for process templates missing optional scheduling date fields) plus exact Python post-filtering.
    """
    norm_tag_match = (tag_match or "any").strip().lower()
    if norm_tag_match not in ("any", "all"):
        raise ValueError(f"Invalid tag_match '{tag_match}'. Expected 'any' or 'all'.")

    eff_tz = resolve_timezone(timezone_name)
    ref_today = today or resolve_today(eff_tz)

    norm_states = [s.strip() for s in (states or []) if s and str(s).strip()]
    norm_types = [t.strip() for t in (work_item_types or []) if t and str(t).strip()]
    norm_tags = [t.strip() for t in (tags or []) if t and str(t).strip()]
    norm_query = query.strip() if query and query.strip() else None

    due_on_dt = resolve_date_keyword(due_on, ref_today) if due_on else None
    due_before_dt = resolve_date_keyword(due_before, ref_today) if due_before else None
    due_after_dt = resolve_date_keyword(due_after, ref_today) if due_after else None

    changed_since_dt = (
        resolve_datetime_bound(changed_since, today=ref_today, tz_name=eff_tz, end_of_day=False)
        if changed_since
        else None
    )
    closed_since_dt = (
        resolve_datetime_bound(closed_since, today=ref_today, tz_name=eff_tz, end_of_day=False)
        if closed_since
        else None
    )
    closed_until_dt = (
        resolve_datetime_bound(closed_until, today=ref_today, tz_name=eff_tz, end_of_day=True)
        if closed_until
        else None
    )

    resolved_iter_path: Optional[str] = None
    raw_iter_leaf: Optional[str] = None
    if iteration:
        resolved_iter_path, iter_exists = _resolve_iteration_filter(
            client, project, iteration, today=ref_today, iteration_nodes=iteration_nodes
        )
        if not iter_exists:
            return []
        if resolved_iter_path is None:
            raw_iter_leaf = iteration.strip().strip("\\").lower()

    effective_include_done = bool(
        include_done
        or closed_since_dt is not None
        or closed_until_dt is not None
        or any(is_closed_state(s) for s in norm_states)
    )

    base_clauses: List[str] = ["[System.TeamProject] = @project"]
    if norm_states:
        quoted = ", ".join(f"'{_escape_wiql_str(s)}'" for s in norm_states)
        base_clauses.append(f"[System.State] IN ({quoted})")
    elif not effective_include_done:
        base_clauses.append("[System.State] NOT IN ('Closed', 'Removed', 'Done')")

    if norm_types:
        quoted = ", ".join(f"'{_escape_wiql_str(t)}'" for t in norm_types)
        base_clauses.append(f"[System.WorkItemType] IN ({quoted})")

    if norm_tags:
        joiner = " AND " if norm_tag_match == "all" else " OR "
        tag_expr = joiner.join(f"[System.Tags] CONTAINS '{_escape_wiql_str(t)}'" for t in norm_tags)
        base_clauses.append(f"({tag_expr})")

    if resolved_iter_path:
        base_clauses.append(f"[System.IterationPath] = '{_escape_wiql_str(resolved_iter_path)}'")

    if norm_query:
        esc_q = _escape_wiql_str(norm_query)
        if search_descriptions:
            base_clauses.append(
                f"([System.Title] CONTAINS '{esc_q}' OR [System.Description] CONTAINS '{esc_q}')"
            )
        else:
            base_clauses.append(f"[System.Title] CONTAINS '{esc_q}'")

    uses_time_precision = False
    if changed_since_dt is not None:
        base_clauses.append(f"[System.ChangedDate] >= '{format_ado_utc_timestamp(changed_since_dt)}'")
        uses_time_precision = True
    if closed_since_dt is not None:
        base_clauses.append(
            f"[Microsoft.VSTS.Common.ClosedDate] >= '{format_ado_utc_timestamp(closed_since_dt)}'"
        )
        uses_time_precision = True
    if closed_until_dt is not None:
        base_clauses.append(
            f"[Microsoft.VSTS.Common.ClosedDate] <= '{format_ado_utc_timestamp(closed_until_dt)}'"
        )
        uses_time_precision = True

    due_clauses: List[str] = []
    date_fields = (
        "[Microsoft.VSTS.Scheduling.DueDate]",
        "[Microsoft.VSTS.Scheduling.FinishDate]",
        "[Microsoft.VSTS.Scheduling.TargetDate]",
    )
    if due_on_dt is not None:
        lo = (due_on_dt - timedelta(days=1)).isoformat()
        hi = (due_on_dt + timedelta(days=1)).isoformat()
        due_clauses.append(
            "(" + " OR ".join(f"({f} >= '{lo}' AND {f} <= '{hi}')" for f in date_fields) + ")"
        )
    if due_before_dt is not None:
        hi = (due_before_dt + timedelta(days=1)).isoformat()
        due_clauses.append("(" + " OR ".join(f"{f} <= '{hi}'" for f in date_fields) + ")")
    if due_after_dt is not None:
        lo = (due_after_dt - timedelta(days=1)).isoformat()
        due_clauses.append("(" + " OR ".join(f"{f} >= '{lo}'" for f in date_fields) + ")")

    def _run_wiql(clauses: List[str]) -> List[int]:
        tp_param = "timePrecision=true&" if uses_time_precision else ""
        wiql_url = f"{project_api_url(project)}/wit/wiql?{tp_param}api-version={API_VERSION}"
        wiql_body = {
            "query": (
                "SELECT [System.Id] FROM WorkItems "
                "WHERE " + " AND ".join(clauses) + " "
                "ORDER BY [Microsoft.VSTS.Common.StackRank] ASC, [System.Id] ASC"
            )
        }
        resp = client.post(wiql_url, headers=auth_headers(), json=wiql_body)
        if not resp.is_success:
            raise_for_ado_status(resp, f"fetch_project_items({project})")
        return [int(w["id"]) for w in resp.json().get("workItems", [])]

    try:
        matched_ids = _run_wiql(base_clauses + due_clauses)
    except ADOError as exc:
        err_msg = str(exc)
        if due_clauses and "HTTP 400" in err_msg and (
            "TF51005" in err_msg or "does not exist" in err_msg or "Cannot find field" in err_msg
        ):
            logger.debug("Falling back to client-side due date filter for project '%s': %s", project, exc)
            matched_ids = _run_wiql(base_clauses)
        else:
            raise

    if not matched_ids:
        return []

    need_desc = include_descriptions or bool(norm_query and search_descriptions)
    items = fetch_work_items_by_ids(
        client,
        project,
        matched_ids,
        include_descriptions=need_desc,
        comment_counts_out=comment_counts_out,
    )

    filtered = filter_hydrated_items(
        items,
        include_done=effective_include_done,
        states=norm_states or None,
        work_item_types=norm_types or None,
        tags=norm_tags or None,
        tag_match=norm_tag_match,
        iteration_path=resolved_iter_path,
        iteration_leaf=raw_iter_leaf,
        query=norm_query,
        search_descriptions=search_descriptions,
        due_on=due_on_dt,
        due_before=due_before_dt,
        due_after=due_after_dt,
        changed_since=changed_since_dt,
        closed_since=closed_since_dt,
        closed_until=closed_until_dt,
    )

    if need_desc and not include_descriptions:
        for it in filtered:
            it.pop("description", None)
            it.pop("description_format", None)
            it.pop("acceptance_criteria", None)

    return filtered


def filter_hydrated_items(
    items: Sequence[Dict[str, Any]],
    *,
    include_done: bool = True,
    states: Optional[Sequence[str]] = None,
    work_item_types: Optional[Sequence[str]] = None,
    tags: Optional[Sequence[str]] = None,
    tag_match: str = "any",
    iteration_path: Optional[str] = None,
    iteration_leaf: Optional[str] = None,
    query: Optional[str] = None,
    search_descriptions: bool = False,
    due_on: Optional[date] = None,
    due_before: Optional[date] = None,
    due_after: Optional[date] = None,
    changed_since: Optional[datetime] = None,
    closed_since: Optional[datetime] = None,
    closed_until: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Exact Python-side post-filtering on hydrated work items (timezone-accurate & mock-safe)."""
    states_lower = {s.lower() for s in states} if states else None
    types_lower = {t.lower() for t in work_item_types} if work_item_types else None
    tags_lower = [t.lower() for t in tags] if tags else None
    iter_path_lower = iteration_path.lower() if iteration_path else None
    iter_leaf_lower = iteration_leaf.lower() if iteration_leaf else None
    query_lower = query.lower() if query else None

    out: List[Dict[str, Any]] = []
    for it in items:
        st = (it.get("state") or "").strip()
        if states_lower is not None:
            if st.lower() not in states_lower:
                continue
        elif not include_done and is_closed_state(st):
            continue

        if types_lower is not None:
            if (it.get("type") or "").strip().lower() not in types_lower:
                continue

        if tags_lower is not None:
            item_tags = {t.lower() for t in (it.get("tags") or [])}
            if tag_match == "all":
                if not all(t in item_tags for t in tags_lower):
                    continue
            else:
                if not any(t in item_tags for t in tags_lower):
                    continue

        if iter_path_lower is not None:
            it_iter = (it.get("iteration_path") or "").strip().lower()
            if it_iter != iter_path_lower:
                continue
        elif iter_leaf_lower is not None:
            it_iter = (it.get("iteration_path") or "").strip().lower()
            if it_iter != iter_leaf_lower and not it_iter.endswith("\\" + iter_leaf_lower):
                continue

        if query_lower is not None:
            title_match = query_lower in (it.get("title") or "").lower()
            desc_match = bool(search_descriptions and query_lower in (it.get("description") or "").lower())
            if not (title_match or desc_match):
                continue

        if due_on is not None or due_before is not None or due_after is not None:
            it_due = parse_ado_date(it.get("due_date"))
            if it_due is None:
                continue
            if due_on is not None and it_due != due_on:
                continue
            if due_before is not None and it_due > due_before:
                continue
            if due_after is not None and it_due < due_after:
                continue

        if changed_since is not None:
            ch_dt = parse_ado_datetime(it.get("changed_date"))
            if ch_dt is None or ch_dt < changed_since:
                continue

        if closed_since is not None or closed_until is not None:
            cl_dt = parse_ado_datetime(it.get("closed_date"))
            if cl_dt is None and is_closed_state(st):
                cl_dt = parse_ado_datetime(it.get("changed_date"))
            if cl_dt is None:
                continue
            if closed_since is not None and cl_dt < closed_since:
                continue
            if closed_until is not None and cl_dt > closed_until:
                continue

        out.append(it)
    return out


def fetch_project_items(
    client: httpx.Client,
    project: str,
    include_done: bool = False,
    include_descriptions: bool = False,
) -> List[Dict[str, Any]]:
    """Queries work items in a project via WIQL and hydrates fields + relations."""
    return query_project_items(
        client,
        project,
        include_done=include_done,
        include_descriptions=include_descriptions,
    )


def fetch_open_task_hours(client: httpx.Client, project: str) -> List[Dict[str, Any]]:
    """
    Lightweight fetch of open Tasks requesting only IterationPath, RemainingWork, and State
    (no relations or descriptions) for fast weekly capacity summaries.
    """
    wiql_url = f"{project_api_url(project)}/wit/wiql?api-version={API_VERSION}"
    wiql_body = {
        "query": (
            "SELECT [System.Id] FROM WorkItems "
            "WHERE [System.TeamProject] = @project "
            "AND [System.WorkItemType] = 'Task' "
            "AND [System.State] NOT IN ('Closed', 'Removed', 'Done')"
        )
    }
    resp = client.post(wiql_url, headers=auth_headers(), json=wiql_body)
    raise_for_ado_status(resp, f"fetch_open_task_hours({project})")
    ids = [int(w["id"]) for w in resp.json().get("workItems", [])]
    if not ids:
        return []

    raw_items = fetch_work_items_by_ids(
        client,
        project,
        ids,
        fields=(
            "System.WorkItemType",
            "System.State",
            "System.IterationPath",
            "Microsoft.VSTS.Scheduling.RemainingWork",
        ),
    )
    tasks: List[Dict[str, Any]] = []
    for raw in raw_items:
        f = raw.get("fields") or {}
        wi_type = f.get("System.WorkItemType")
        if wi_type and wi_type != "Task":
            continue
        if is_closed_state(f.get("System.State")):
            continue
        tasks.append(
            {
                "id": raw["id"],
                "iteration_path": f.get("System.IterationPath"),
                "remaining_work": float(f.get("Microsoft.VSTS.Scheduling.RemainingWork") or 0.0),
            }
        )
    return tasks


def fetch_children_items(
    client: httpx.Client,
    project: str,
    parent_id: int,
    *,
    include_descriptions: bool = False,
    comment_counts_out: Optional[Dict[int, int]] = None,
) -> List[Dict[str, Any]]:
    """Fast-path fetch of direct children of a parent work item via its Hierarchy-Forward relations."""
    raw_parent = fetch_raw_work_item(client, project, parent_id)
    child_ids: List[int] = []
    for rel in raw_parent.get("relations") or []:
        if rel.get("rel") == HIERARCHY_CHILD_REL:
            cid = extract_id_from_url(rel.get("url", ""))
            if cid:
                child_ids.append(cid)
    if not child_ids:
        return []
    return fetch_work_items_by_ids(
        client,
        project,
        child_ids,
        include_descriptions=include_descriptions,
        comment_counts_out=comment_counts_out,
    )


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


def fetch_comments_batch(
    client: httpx.Client,
    project: str,
    work_item_ids: Sequence[int],
    *,
    comment_counts: Optional[Dict[int, int]] = None,
    max_workers: int = 8,
) -> Dict[int, Tuple[List[Dict[str, Any]], Optional[str]]]:
    """
    Fetches comments for multiple work items in a project, skipping items known to have
    System.CommentCount == 0 and executing remaining requests concurrently while preserving
    multi-tenant ContextVar isolation across worker threads.
    """
    results: Dict[int, Tuple[List[Dict[str, Any]], Optional[str]]] = {}
    to_fetch: List[int] = []
    for wid in dict.fromkeys(int(i) for i in work_item_ids):
        if comment_counts is not None and comment_counts.get(wid) == 0:
            results[wid] = ([], None)
        else:
            to_fetch.append(wid)

    if not to_fetch:
        return results

    def _fetch_one(wid: int) -> Tuple[int, List[Dict[str, Any]], Optional[str]]:
        try:
            return wid, fetch_work_item_comments(client, project, wid), None
        except ADOError as exc:
            return wid, [], str(exc)

    worker_count = min(max_workers, len(to_fetch))
    if worker_count <= 1:
        for wid in to_fetch:
            _, cmts, err = _fetch_one(wid)
            results[wid] = (cmts, err)
        return results

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        futures = [
            pool.submit(contextvars.copy_context().run, _fetch_one, wid)
            for wid in to_fetch
        ]
        for fut in futures:
            wid, cmts, err = fut.result()
            results[wid] = (cmts, err)
    return results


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
    remap_due_date: bool = True,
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
    if remap_due_date and resolved_dates.get("due_date") is not None and work_item_type:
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
    clearing_due_date = fields.get("due_date") is not None and str(fields.get("due_date")).strip() == ""
    needs_type_lookup = bool((fields.get("due_date") is not None and not work_item_type) or clearing_due_date)

    raw: Optional[Dict[str, Any]] = None
    if needs_relation_inspection or needs_type_lookup:
        raw = fetch_raw_work_item(client, project, work_item_id)
        if not work_item_type:
            work_item_type = (raw.get("fields") or {}).get("System.WorkItemType")

    explicit_due_clear = False
    if clearing_due_date and raw is not None:
        raw_fields = raw.get("fields") or {}
        populated_keys: List[str] = []
        if raw_fields.get("Microsoft.VSTS.Scheduling.DueDate"):
            populated_keys.append("due_date")
        if raw_fields.get("Microsoft.VSTS.Scheduling.FinishDate") and fields.get("finish_date") is None:
            populated_keys.append("finish_date")
        if (
            work_item_type in ("Feature", "Epic")
            and raw_fields.get("Microsoft.VSTS.Scheduling.TargetDate")
            and fields.get("target_date") is None
        ):
            populated_keys.append("target_date")
        if populated_keys:
            fields.pop("due_date", None)
            for dk in populated_keys:
                fields[dk] = ""
            explicit_due_clear = True

    patch_doc = build_field_patches(
        fields, work_item_type=work_item_type, remap_due_date=not explicit_due_clear
    )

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
