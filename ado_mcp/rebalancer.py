"""Topological sorting, weekly Sunday-Saturday bin-packing, and staged plan store."""

from __future__ import annotations

import copy
import hmac
import json
import logging
import os
import re
import secrets
import threading
import time
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

from ado_mcp.ado_client import (
    CLOSED_STATES,
    COMPLETED_WORK_STATES,
    create_work_item,
    current_or_previous_sunday,
    ensure_iteration_exists,
    fetch_project_items,
    get_ado_config,
    get_iteration_nodes,
    is_closed_state,
    is_completed_work_state,
    next_sunday,
    normalize_field_format,
    parse_ado_date,
    patch_work_item,
)
from ado_mcp.context import compute_tenant_fingerprint, resolve_assigned_to, resolve_today

logger = logging.getLogger(__name__)

PLAN_TTL_SECONDS = 24 * 60 * 60

HIERARCHY_CREATE_ORDER = {
    "Epic": 0,
    "Feature": 1,
    "User Story": 2,
    "Product Backlog Item": 2,
    "Issue": 2,
    "Task": 3,
}

MUTATION_TYPE_MAP = {
    "create_epic": "Epic",
    "create_feature": "Feature",
    "create_user_story": "User Story",
    "create_story": "User Story",
    "create_issue": "Issue",
    "create_task": "Task",
}


class PlanStore:
    """Thread-safe in-memory + optional JSON-file tenant-scoped staged plan cache with TTL expiry."""

    def __init__(self, path: Optional[str] = None) -> None:
        self._lock = threading.RLock()
        self._plans: Dict[str, Dict[str, Any]] = {}
        cleaned_path = (path or "").strip()
        self._path = Path(cleaned_path) if cleaned_path else None
        self._load()

    def _load(self) -> None:
        with self._lock:
            if not self._path or not self._path.exists():
                return
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._plans = data
                    self._prune()
            except Exception as exc:
                logger.warning("Failed to load staged plan cache from %s: %s", self._path, exc)
                self._plans = {}

    def _save(self) -> None:
        with self._lock:
            if not self._path:
                return
            tmp = self._path.with_name(
                f".{self._path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
            )
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(json.dumps(self._plans, indent=2))
                os.chmod(tmp, 0o600)
                tmp.replace(self._path)
            except Exception as exc:
                try:
                    if tmp.exists():
                        tmp.unlink()
                except OSError:
                    pass
                logger.error("Failed to persist staged plan cache at %s: %s", self._path, exc)
                raise RuntimeError(
                    f"Failed to persist staged plan cache at '{self._path}': {exc}. "
                    "Check directory permissions or set ADO_STAGED_PLANS_PATH=\"\" for memory-only mode."
                ) from exc

    def _prune(self) -> None:
        now = time.time()
        expired = [
            pid
            for pid, p in self._plans.items()
            if now - float(p.get("created_at", 0)) > PLAN_TTL_SECONDS
        ]
        for pid in expired:
            self._plans.pop(pid, None)

    def put(
        self,
        plan_id: str,
        plan: Dict[str, Any],
        *,
        tenant_key: Optional[str] = None,
    ) -> None:
        with self._lock:
            self._prune()
            plan_copy = copy.deepcopy(plan)
            plan_copy["created_at"] = time.time()
            if tenant_key is not None:
                plan_copy["tenant_key"] = tenant_key
            self._plans[plan_id] = plan_copy
            self._save()

    def get(
        self,
        plan_id: str,
        *,
        tenant_key: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            self._prune()
            plan = self._plans.get(plan_id)
            if not plan:
                return None
            stored_tenant = plan.get("tenant_key")
            if stored_tenant is not None or tenant_key is not None:
                if not stored_tenant or not tenant_key:
                    return None
                if not hmac.compare_digest(str(stored_tenant), str(tenant_key)):
                    return None
            return copy.deepcopy(plan)

    def delete(self, plan_id: str) -> None:
        with self._lock:
            self._plans.pop(plan_id, None)
            self._save()


def get_default_plan_store() -> PlanStore:
    env_val = os.environ.get("ADO_STAGED_PLANS_PATH")
    if env_val is None:
        default_path: Optional[str] = str(Path.home() / ".cache" / "ado-mcp" / "staged_plans.json")
    else:
        default_path = env_val.strip() or None
    return PlanStore(default_path)


STAGED_PLANS = get_default_plan_store()


def topological_sort_tasks(tasks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Sorts tasks respecting Predecessor/Successor dependencies while preserving
    Active-state stickiness and StackRank/creation order as tie-breakers.
    """
    task_map = {t["id"]: t for t in tasks}
    in_degree: Dict[Any, int] = {t["id"]: 0 for t in tasks}
    adj: Dict[Any, List[Any]] = defaultdict(list)

    for t in tasks:
        tid = t["id"]
        preds = set(t.get("predecessors") or [])
        for other in tasks:
            if tid in (other.get("successors") or []):
                preds.add(other["id"])
        for p in preds:
            if p in task_map and p != tid:
                adj[p].append(tid)
                in_degree[tid] += 1

    def _sort_key(tid: Any) -> Tuple[int, float, int]:
        item = task_map[tid]
        active_rank = 0 if item.get("state") in ("Active", "Doing", "In Progress") else 1
        id_rank = item["id"] if isinstance(item["id"], int) else 99999999
        return (active_rank, float(item.get("stack_rank", 1000000.0)), id_rank)

    ready = sorted([tid for tid, deg in in_degree.items() if deg == 0], key=_sort_key)
    ordered: List[Dict[str, Any]] = []

    while ready:
        curr = ready.pop(0)
        ordered.append(task_map[curr])
        for nxt in adj[curr]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                ready.append(nxt)
                ready.sort(key=_sort_key)

    if len(ordered) < len(tasks):
        seen = {t["id"] for t in ordered}
        leftovers = sorted(
            [t for t in tasks if t["id"] not in seen],
            key=lambda x: _sort_key(x["id"]),
        )
        ordered.extend(leftovers)

    return ordered


def _next_iteration_name(existing_names: List[str]) -> str:
    """Computes the next sequential 'Iteration N' name without colliding with existing ones."""
    max_num = 0
    leaf_names = set()
    for name in existing_names:
        leaf = name.split("\\")[-1].strip()
        leaf_names.add(leaf)
        m = re.match(r"^Iteration\s+(\d+)$", leaf, re.IGNORECASE)
        if m:
            max_num = max(max_num, int(m.group(1)))
    candidate = max_num + 1 if max_num > 0 else len(existing_names) + 1
    while f"Iteration {candidate}" in existing_names or f"Iteration {candidate}" in leaf_names:
        candidate += 1
    return f"Iteration {candidate}"


def _build_future_iteration_schedule(
    nodes: List[Dict[str, Any]],
    start_iteration: Optional[str] = None,
    today: Optional[date] = None,
    project: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Returns chronologically ordered iterations starting from the current (or requested)
    Sun-Sat week, skipping already-finished past iterations by default.
    Supports both flat ('Iteration 1') and nested ('Release 1\\Sprint 1') relative paths.
    """
    ref = today or resolve_today()
    all_names = [n.get("relative_path") or n["name"] for n in nodes]

    schedule: List[Dict[str, Any]] = []
    latest_finish: Optional[date] = None
    for n in nodes:
        attrs = n.get("attributes") or {}
        s_date = parse_ado_date(attrs.get("startDate"))
        f_date = parse_ado_date(attrs.get("finishDate"))
        if f_date and (latest_finish is None or f_date > latest_finish):
            latest_finish = f_date
        schedule.append(
            {
                "name": n.get("relative_path") or n["name"],
                "start_date": s_date,
                "finish_date": f_date,
                "exists": True,
            }
        )

    if start_iteration:
        cleaned_start = start_iteration.strip("\\")
        if project and cleaned_start.startswith(f"{project}\\"):
            rel_start = cleaned_start[len(project) + 1 :]
        else:
            rel_start = cleaned_start
        short_start = rel_start.split("\\")[-1]

        idx = next((i for i, it in enumerate(schedule) if it["name"] == rel_start), None)
        if idx is None:
            idx = next(
                (i for i, it in enumerate(schedule) if it["name"].split("\\")[-1] == short_start),
                None,
            )
        if idx is not None:
            active_schedule = schedule[idx:]
        else:
            start_sun = (
                next_sunday(latest_finish + timedelta(days=1))
                if latest_finish is not None and latest_finish >= ref
                else current_or_previous_sunday(ref)
            )
            active_schedule = [
                {
                    "name": rel_start,
                    "start_date": start_sun,
                    "finish_date": start_sun + timedelta(days=6),
                    "exists": False,
                }
            ]
    else:
        # Keep current, future, and undated iterations; skip iterations whose finish_date < today
        active_schedule = [
            it for it in schedule if it["finish_date"] is None or it["finish_date"] >= ref
        ]
        if not active_schedule:
            new_name = _next_iteration_name(all_names)
            start_sun = (
                next_sunday(latest_finish + timedelta(days=1))
                if latest_finish is not None and latest_finish >= ref
                else current_or_previous_sunday(ref)
            )
            active_schedule = [
                {
                    "name": new_name,
                    "start_date": start_sun,
                    "finish_date": start_sun + timedelta(days=6),
                    "exists": False,
                }
            ]

    # Attach metadata for generating additional future weeks dynamically
    for entry in active_schedule:
        entry.setdefault("_all_names", all_names)
    return active_schedule


def _ensure_schedule_length(
    active_schedule: List[Dict[str, Any]],
    all_existing_names: List[str],
    needed_index: int,
    today: Optional[date] = None,
) -> None:
    ref = today or resolve_today()
    known_names = list(all_existing_names) + [
        s["name"] for s in active_schedule if s["name"] not in all_existing_names
    ]
    while needed_index >= len(active_schedule):
        last = active_schedule[-1] if active_schedule else None
        if last and last.get("finish_date"):
            start_sun = next_sunday(last["finish_date"] + timedelta(days=1))
        else:
            start_sun = current_or_previous_sunday(ref) + timedelta(days=7 * len(active_schedule))
        new_name = _next_iteration_name(known_names)
        known_names.append(new_name)
        active_schedule.append(
            {
                "name": new_name,
                "start_date": start_sun,
                "finish_date": start_sun + timedelta(days=6),
                "exists": False,
            }
        )


def _validate_parent_refs(
    new_items: List[Dict[str, Any]],
    explicit_updates: Dict[int, Dict[str, Any]],
) -> Optional[str]:
    """Validates that string parent_refs resolve to known temp_ids/numeric IDs and contain no cycles."""
    new_temp_ids = {it["id"] for it in new_items}

    def _is_valid_ref(ref: Any) -> bool:
        if ref is None or isinstance(ref, int):
            return True
        if isinstance(ref, str):
            return ref.isdigit() or ref in new_temp_ids
        return False

    parent_map: Dict[str, str] = {}
    for it in new_items:
        pref = it.get("parent_id")
        if not _is_valid_ref(pref):
            return (
                f"ERROR: New item '{it['id']}' has unknown parent_ref '{pref}' "
                "(not a numeric work item ID or temp_id in this plan)."
            )
        if isinstance(pref, str) and pref in new_temp_ids:
            parent_map[str(it["id"])] = pref

    for wid, upd in explicit_updates.items():
        if "parent_ref" in upd:
            pref = upd["parent_ref"]
            if not _is_valid_ref(pref):
                return (
                    f"ERROR: Update to work item #{wid} has unknown parent_ref '{pref}' "
                    "(not a numeric work item ID or temp_id in this plan)."
                )

    # Detect cycles in parent_ref chains among newly created items
    for start in parent_map:
        visited: set[str] = set()
        curr: Optional[str] = start
        while curr is not None and curr in parent_map:
            if curr in visited:
                return f"ERROR: Circular parent_ref cycle detected involving '{curr}'."
            visited.add(curr)
            curr = parent_map[curr]

    return None


def _topological_sort_creates(create_ops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Orders create operations so every new parent is created before its children (including
    same-level parents like Feature->Feature or Task->Task), using hierarchy rank and
    original order as tie-breakers.
    """
    op_by_temp: Dict[str, Tuple[int, Dict[str, Any]]] = {
        op["temp_id"]: (idx, op) for idx, op in enumerate(create_ops)
    }
    in_degree: Dict[str, int] = {op["temp_id"]: 0 for op in create_ops}
    adj: Dict[str, List[str]] = defaultdict(list)

    for op in create_ops:
        tid = op["temp_id"]
        pref = op.get("parent_ref")
        if isinstance(pref, str) and pref in op_by_temp and pref != tid:
            adj[pref].append(tid)
            in_degree[tid] += 1

    def _sort_key(tid: str) -> Tuple[int, int]:
        idx, op = op_by_temp[tid]
        return (HIERARCHY_CREATE_ORDER.get(op["work_item_type"], 3), idx)

    ready = sorted([tid for tid, deg in in_degree.items() if deg == 0], key=_sort_key)
    ordered: List[Dict[str, Any]] = []

    while ready:
        curr = ready.pop(0)
        ordered.append(op_by_temp[curr][1])
        for child in adj[curr]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                ready.append(child)
                ready.sort(key=_sort_key)

    if len(ordered) < len(create_ops):
        seen = {op["temp_id"] for op in ordered}
        leftovers = sorted(
            [tid for tid in op_by_temp if tid not in seen],
            key=_sort_key,
        )
        ordered.extend(op_by_temp[tid][1] for tid in leftovers)

    return ordered


def preview_rebalance(
    client: httpx.Client,
    weekly_caps: Dict[str, float],
    mutations: Optional[List[Dict[str, Any]]] = None,
    global_weekly_limit: Optional[float] = None,
    start_iteration: Optional[str] = None,
    plan_store: Optional[PlanStore] = None,
    today: Optional[date] = None,
    timezone: Optional[str] = None,
) -> str:
    """
    Simulates adding, updating, closing, or re-parenting work items and re-packs all open Tasks
    into 1-week Sunday-Saturday Iterations respecting dependency order and weekly hour caps.
    """
    store = plan_store or STAGED_PLANS
    ref_today = today or resolve_today(timezone)
    org, pat = get_ado_config()
    tenant_key = compute_tenant_fingerprint(org, pat)

    if not weekly_caps:
        return "ERROR: weekly_caps must include at least one project."
    for proj_name, proj_cap in weekly_caps.items():
        if float(proj_cap) < 0:
            return f"ERROR: weekly_caps['{proj_name}'] cannot be negative ({proj_cap}h)."

    total_allocated = sum(float(v) for v in weekly_caps.values())
    if global_weekly_limit is not None and total_allocated > global_weekly_limit + 1e-6:
        return (
            f"ERROR: Sum of weekly_caps ({total_allocated}h) exceeds global_weekly_limit "
            f"({global_weekly_limit}h). Reduce project allocations before rebalancing."
        )

    mutations = mutations or []
    projects = list(weekly_caps.keys())

    all_items: List[Dict[str, Any]] = []
    nodes_by_proj: Dict[str, List[Dict[str, Any]]] = {}
    for proj in projects:
        all_items.extend(fetch_project_items(client, proj))
        nodes_by_proj[proj] = get_iteration_nodes(client, proj)

    item_by_id: Dict[Any, Dict[str, Any]] = {it["id"]: dict(it) for it in all_items}
    new_items: List[Dict[str, Any]] = []
    seen_temp_ids: set[str] = set()
    explicit_updates: Dict[int, Dict[str, Any]] = defaultdict(dict)
    explicit_add_preds: Dict[int, List[Any]] = defaultdict(list)
    explicit_add_succs: Dict[int, List[Any]] = defaultdict(list)

    for idx, mut in enumerate(mutations):
        action = mut.get("action", "")
        proj = mut.get("project")
        if not proj:
            return f"ERROR: Mutation #{idx + 1} is missing required field 'project'."
        if proj not in weekly_caps:
            return (
                f"ERROR: Mutation #{idx + 1} targets project '{proj}', which is not in weekly_caps "
                f"({projects}). Add '{proj}' to weekly_caps or fix the project name."
            )

        if action in MUTATION_TYPE_MAP or action == "create_item":
            title = mut.get("title")
            if not title:
                return f"ERROR: Mutation #{idx + 1} ({action}) is missing required field 'title'."
            wi_type = MUTATION_TYPE_MAP.get(action) or mut.get("work_item_type", "Task")
            prefix = wi_type.upper().replace(" ", "_")
            temp_id = mut.get("temp_id") or f"NEW_{prefix}_{idx + 1}"
            if temp_id in seen_temp_ids:
                return f"ERROR: Duplicate temp_id '{temp_id}' in mutations."
            seen_temp_ids.add(temp_id)

            after_refs = list(mut.get("after_refs") or [])
            before_refs = list(mut.get("before_refs") or [])
            default_hours = 1.0 if wi_type == "Task" else 0.0
            resolved_assignee = resolve_assigned_to(mut.get("assigned_to"))
            try:
                desc_format = (
                    normalize_field_format(mut["description_format"]).lower()
                    if mut.get("description_format") is not None
                    else "markdown"
                )
            except ValueError as exc:
                return f"ERROR: Mutation #{idx + 1} ({action}) has invalid description_format: {exc}"
            item = {
                "id": temp_id,
                "is_new": True,
                "project": proj,
                "type": wi_type,
                "title": title,
                "state": mut.get("state") or "New",
                "description": mut.get("description"),
                "description_format": desc_format,
                "assigned_to": resolved_assignee,
                "iteration_path": mut.get("iteration_path"),
                "remaining_work": float(mut.get("remaining_work", default_hours)),
                "original_estimate": float(
                    mut.get("original_estimate", mut.get("remaining_work", default_hours))
                ),
                "stack_rank": float(mut.get("stack_rank", 500000.0 + idx)),
                "priority": mut.get("priority"),
                "due_date": mut.get("due_date"),
                "target_date": mut.get("target_date"),
                "tags": mut.get("tags"),
                "parent_id": mut.get("parent_ref"),
                "predecessors": after_refs,
                "successors": before_refs,
            }
            for b_id in before_refs:
                if b_id in item_by_id:
                    item_by_id[b_id].setdefault("predecessors", []).append(temp_id)
            item_by_id[temp_id] = item
            new_items.append(item)

        elif action in ("update_task", "update_item"):
            tid = mut.get("id")
            if tid not in item_by_id:
                return f"ERROR: Work item #{tid} not found among open items in {projects}."
            target = item_by_id[tid]
            prev_remaining = float(target.get("remaining_work") or 0.0)

            upd_desc_format: Optional[str] = None
            if mut.get("description_format") is not None:
                try:
                    upd_desc_format = normalize_field_format(mut["description_format"]).lower()
                except ValueError as exc:
                    return f"ERROR: Mutation #{idx + 1} ({action}) has invalid description_format: {exc}"

            for field_name in (
                "title",
                "state",
                "description",
                "assigned_to",
                "priority",
                "due_date",
                "target_date",
                "tags",
            ):
                if field_name in mut and mut[field_name] is not None:
                    target[field_name] = mut[field_name]
                    explicit_updates[tid][field_name] = mut[field_name]
                    if field_name == "description":
                        explicit_updates[tid]["description_format"] = upd_desc_format or "markdown"

            if "remaining_work" in mut and mut["remaining_work"] is not None:
                val = float(mut["remaining_work"])
                target["remaining_work"] = val
                explicit_updates[tid]["remaining_work"] = val

            if "completed_work" in mut and mut["completed_work"] is not None:
                val = float(mut["completed_work"])
                target["completed_work"] = val
                explicit_updates[tid]["completed_work"] = val

            if "stack_rank" in mut and mut["stack_rank"] is not None:
                val = float(mut["stack_rank"])
                target["stack_rank"] = val
                explicit_updates[tid]["stack_rank"] = val

            if "parent_ref" in mut:
                target["parent_id"] = mut["parent_ref"]
                explicit_updates[tid]["parent_ref"] = mut["parent_ref"]

            if mut.get("clear_parent"):
                target["parent_id"] = None
                explicit_updates[tid]["clear_parent"] = True

            if "after_refs" in mut and mut["after_refs"]:
                target["predecessors"] = list(
                    dict.fromkeys(list(target.get("predecessors") or []) + list(mut["after_refs"]))
                )
                explicit_add_preds[tid].extend(mut["after_refs"])

            if "before_refs" in mut and mut["before_refs"]:
                target["successors"] = list(
                    dict.fromkeys(list(target.get("successors") or []) + list(mut["before_refs"]))
                )
                explicit_add_succs[tid].extend(mut["before_refs"])

            # If transitioning a Task to a closed/done state, clear remaining_work (using JSON Patch
            # "remove" so Agile EMPTY rules don't reject 0.0) and preserve completed_work (matching
            # ado_complete_work_item) unless explicitly overridden.
            if is_closed_state(target.get("state")) and target.get("type") == "Task":
                if "remaining_work" not in mut and prev_remaining > 0:
                    target["remaining_work"] = 0.0
                    explicit_updates[tid]["clear_remaining_work"] = True
                elif (
                    "remaining_work" in mut
                    and mut["remaining_work"] is not None
                    and float(mut["remaining_work"]) == 0.0
                ):
                    target["remaining_work"] = 0.0
                    explicit_updates[tid].pop("remaining_work", None)
                    explicit_updates[tid]["clear_remaining_work"] = True
                if (
                    is_completed_work_state(target.get("state"))
                    and "completed_work" not in mut
                    and float(target.get("completed_work") or 0.0) == 0.0
                ):
                    inferred_completed = float(target.get("original_estimate") or 0.0) or prev_remaining
                    if inferred_completed > 0:
                        target["completed_work"] = inferred_completed
                        explicit_updates[tid]["completed_work"] = inferred_completed

        else:
            return (
                f"ERROR: Unknown mutation action '{action}'. Supported actions: "
                "create_epic, create_feature, create_user_story, create_task, create_item, "
                "update_task, update_item."
            )

    parent_err = _validate_parent_refs(new_items, explicit_updates)
    if parent_err:
        return parent_err

    patch_operations: List[Dict[str, Any]] = []
    deadline_warnings: List[str] = []
    capacity_warnings: List[str] = []
    global_week_hours: Dict[str, float] = defaultdict(float)
    global_week_labels: Dict[str, str] = {}

    cap_header = (
        f"Global Cap: {global_weekly_limit}h/wk"
        if global_weekly_limit is not None
        else f"Weekly Total: {total_allocated:.1f}h/wk"
    )
    diff_lines: List[str] = [
        f"=== PROPOSED ADO UPDATE SET ({cap_header} | Sun–Sat Weeks) ==="
    ]

    for proj, cap_raw in weekly_caps.items():
        cap = float(cap_raw)
        nodes = nodes_by_proj.get(proj, [])
        all_existing_names = [n.get("relative_path") or n["name"] for n in nodes]
        active_schedule = _build_future_iteration_schedule(
            nodes, start_iteration=start_iteration, today=ref_today, project=proj
        )

        # Open tasks get packed into weekly iterations; closed/done tasks get patched directly without occupying capacity
        proj_open_tasks = [
            it
            for it in item_by_id.values()
            if it["project"] == proj
            and it["type"] == "Task"
            and not is_closed_state(it.get("state"))
        ]
        ordered_tasks = topological_sort_tasks(proj_open_tasks)

        week_idx = 0
        current_week_hours = 0.0
        week_buckets: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

        for rank_idx, task in enumerate(ordered_tasks):
            hrs = float(task.get("remaining_work") or 0.0)
            if current_week_hours > 0 and (current_week_hours + hrs) > (cap + 1e-6):
                week_idx += 1
                current_week_hours = 0.0

            _ensure_schedule_length(active_schedule, all_existing_names, week_idx, today=ref_today)
            slot = active_schedule[week_idx]
            target_iter_name = slot["name"]
            target_iter_path = f"{proj}\\{target_iter_name}"
            slot_start_iso = slot["start_date"].isoformat() if slot.get("start_date") else None
            slot_finish_iso = slot["finish_date"].isoformat() if slot.get("finish_date") else None
            new_stack_rank = float((rank_idx + 1) * 1000)

            old_iter = task.get("iteration_path")
            task["planned_iteration"] = target_iter_path
            task["planned_stack_rank"] = new_stack_rank
            current_week_hours += hrs
            week_buckets[target_iter_name].append(task)

            if hrs > cap + 1e-6:
                capacity_warnings.append(
                    f"  ⚠️ OVER CAP: {proj} {task['id']} ({task['title']}) requires {hrs:.1f}h "
                    f"> weekly cap {cap:.1f}h in {target_iter_name} — consider splitting with "
                    f"ado_split_work_item or raising weekly_caps['{proj}']"
                )

            if slot.get("start_date") and slot.get("finish_date"):
                week_key = slot["start_date"].isoformat()
                global_week_labels[week_key] = (
                    f"Week {slot['start_date'].isoformat()} to {slot['finish_date'].isoformat()}"
                )
            else:
                week_key = f"slot-{week_idx}"
                global_week_labels.setdefault(week_key, f"Slot #{week_idx + 1} (undated)")
            global_week_hours[week_key] += hrs

            # Check deadline risk (including undated iterations)
            deadline_str = task.get("due_date") or task.get("finish_date") or task.get("target_date")
            deadline_dt = parse_ado_date(deadline_str) if deadline_str else None
            if deadline_dt:
                slot_finish = slot.get("finish_date")
                if slot_finish is not None and slot_finish > deadline_dt:
                    deadline_warnings.append(
                        f"  ⚠️ DEADLINE RISK: {task['id']} ({task['title']}) due {deadline_dt.isoformat()} "
                        f"but scheduled in {target_iter_name} (ends {slot_finish.isoformat()})"
                    )
                elif slot_finish is None:
                    if deadline_dt < ref_today:
                        deadline_warnings.append(
                            f"  ⚠️ DEADLINE OVERDUE (UNDATED ITERATION): {task['id']} ({task['title']}) "
                            f"was due {deadline_dt.isoformat()} (past as of {ref_today.isoformat()}) "
                            f"and scheduled in undated iteration {target_iter_name}"
                        )
                    else:
                        deadline_warnings.append(
                            f"  ⚠️ DEADLINE UNVERIFIED (UNDATED ITERATION): {task['id']} ({task['title']}) "
                            f"due {deadline_dt.isoformat()} is scheduled in undated iteration "
                            f"{target_iter_name} (no finish date)"
                        )

            if task.get("is_new"):
                patch_operations.append(
                    {
                        "op": "create",
                        "project": proj,
                        "temp_id": task["id"],
                        "work_item_type": "Task",
                        "title": task["title"],
                        "state": task.get("state"),
                        "description": task.get("description"),
                        "description_format": task.get("description_format", "markdown"),
                        "assigned_to": task.get("assigned_to"),
                        "iteration_name": target_iter_name,
                        "iteration_path": target_iter_path,
                        "iteration_start_date": slot_start_iso,
                        "iteration_finish_date": slot_finish_iso,
                        "remaining_work": hrs,
                        "original_estimate": task.get("original_estimate", hrs),
                        "stack_rank": new_stack_rank,
                        "priority": task.get("priority"),
                        "due_date": task.get("due_date"),
                        "target_date": task.get("target_date"),
                        "tags": task.get("tags"),
                        "parent_ref": task.get("parent_id"),
                        "predecessors": list(task.get("predecessors") or []),
                        "successors": list(task.get("successors") or []),
                    }
                )
            else:
                changes: Dict[str, Any] = {}
                if old_iter != target_iter_path:
                    changes["iteration_path"] = target_iter_path
                    changes["iteration_name"] = target_iter_name
                    if slot_start_iso:
                        changes["iteration_start_date"] = slot_start_iso
                    if slot_finish_iso:
                        changes["iteration_finish_date"] = slot_finish_iso
                if abs(float(task.get("stack_rank", 0.0)) - new_stack_rank) > 1.0:
                    changes["stack_rank"] = new_stack_rank
                changes.update(explicit_updates.get(task["id"], {}))
                if explicit_add_preds.get(task["id"]):
                    changes["add_predecessors"] = list(dict.fromkeys(explicit_add_preds[task["id"]]))
                if explicit_add_succs.get(task["id"]):
                    changes["add_successors"] = list(dict.fromkeys(explicit_add_succs[task["id"]]))

                if changes:
                    patch_operations.append(
                        {
                            "op": "update",
                            "project": proj,
                            "id": task["id"],
                            "work_item_type": task["type"],
                            "title": task["title"],
                            "old_iteration": old_iter,
                            "changes": changes,
                        }
                    )

        # Handle existing items that were NOT in proj_open_tasks (e.g., Tasks marked Done/Closed,
        # or updated Features / User Stories / Epics)
        packed_existing_ids = {t["id"] for t in ordered_tasks if not t.get("is_new")}
        for wid, item in item_by_id.items():
            if item.get("is_new") or item["project"] != proj or wid in packed_existing_ids:
                continue
            changes = dict(explicit_updates.get(wid, {}))
            if explicit_add_preds.get(wid):
                changes["add_predecessors"] = list(dict.fromkeys(explicit_add_preds[wid]))
            if explicit_add_succs.get(wid):
                changes["add_successors"] = list(dict.fromkeys(explicit_add_succs[wid]))
            if changes:
                patch_operations.append(
                    {
                        "op": "update",
                        "project": proj,
                        "id": wid,
                        "work_item_type": item["type"],
                        "title": item["title"],
                        "old_iteration": item.get("iteration_path"),
                        "changes": changes,
                    }
                )

        # Handle newly created non-Task items (Epics, Features, User Stories, Issues)
        default_slot = active_schedule[0]
        default_iter_name = default_slot["name"]
        slot_by_path = {f"{proj}\\{s['name']}": (i, s) for i, s in enumerate(active_schedule)}
        for non_task in [
            it for it in new_items if it["project"] == proj and it["type"] != "Task"
        ]:
            child_iters = [
                t["planned_iteration"]
                for t in ordered_tasks
                if t.get("parent_id") == non_task["id"] and t.get("planned_iteration")
            ]
            if non_task.get("iteration_path"):
                nt_iter_path = non_task["iteration_path"]
            elif child_iters:
                nt_iter_path = min(
                    child_iters,
                    key=lambda p: slot_by_path[p][0] if p in slot_by_path else 999999,
                )
            else:
                nt_iter_path = f"{proj}\\{default_iter_name}"

            nt_iter_name = (
                nt_iter_path.split("\\", 1)[1] if "\\" in nt_iter_path else default_iter_name
            )
            matched_slot = slot_by_path.get(nt_iter_path, (0, default_slot))[1] if nt_iter_path in slot_by_path else None
            nt_start_iso = (
                matched_slot["start_date"].isoformat()
                if matched_slot and matched_slot.get("start_date")
                else None
            )
            nt_finish_iso = (
                matched_slot["finish_date"].isoformat()
                if matched_slot and matched_slot.get("finish_date")
                else None
            )
            patch_operations.append(
                {
                    "op": "create",
                    "project": proj,
                    "temp_id": non_task["id"],
                    "work_item_type": non_task["type"],
                    "title": non_task["title"],
                    "state": non_task.get("state"),
                    "description": non_task.get("description"),
                    "description_format": non_task.get("description_format", "markdown"),
                    "assigned_to": non_task.get("assigned_to"),
                    "iteration_name": nt_iter_name,
                    "iteration_path": nt_iter_path,
                    "iteration_start_date": nt_start_iso,
                    "iteration_finish_date": nt_finish_iso,
                    "stack_rank": non_task["stack_rank"],
                    "priority": non_task.get("priority"),
                    "due_date": non_task.get("due_date"),
                    "target_date": non_task.get("target_date"),
                    "tags": non_task.get("tags"),
                    "parent_ref": non_task.get("parent_id"),
                    "predecessors": list(non_task.get("predecessors") or []),
                    "successors": list(non_task.get("successors") or []),
                }
            )

        diff_lines.append(f"\nProject: {proj} (Cap: {cap:.1f}h/week)")
        new_ops = _topological_sort_creates(
            [p for p in patch_operations if p["project"] == proj and p["op"] == "create"]
        )
        upd_ops = [p for p in patch_operations if p["project"] == proj and p["op"] == "update"]

        if new_ops:
            diff_lines.append("  [+ NEW ITEMS]")
            for op in new_ops:
                hrs_str = (
                    f" ({op['remaining_work']:.1f}h)"
                    if op["work_item_type"] == "Task"
                    else ""
                )
                diff_lines.append(
                    f"    + [{op['work_item_type']}] {op['temp_id']}{hrs_str} -> {op['iteration_name']} | {op['title']}"
                )

        if upd_ops:
            diff_lines.append("  [~ SHIFTED / UPDATED ITEMS]")
            for op in upd_ops:
                ch = op["changes"]
                notes: List[str] = []
                if "iteration_path" in ch:
                    old_short = (
                        op["old_iteration"].split("\\", 1)[1]
                        if op.get("old_iteration") and "\\" in op["old_iteration"]
                        else (op.get("old_iteration") or "Backlog")
                    )
                    new_short = (
                        ch["iteration_path"].split("\\", 1)[1]
                        if "\\" in ch["iteration_path"]
                        else ch["iteration_path"]
                    )
                    notes.append(f"{old_short} -> {new_short}")
                if "state" in ch:
                    notes.append(f"State={ch['state']}")
                if "description" in ch:
                    notes.append(f"Desc({ch.get('description_format', 'markdown')})")
                if "assigned_to" in ch:
                    notes.append(f"Assigned={ch['assigned_to'] or '(unassigned)'}")
                if ch.get("clear_remaining_work"):
                    notes.append("Rem=cleared")
                elif "remaining_work" in ch:
                    notes.append(f"Rem={ch['remaining_work']}h")
                if "completed_work" in ch:
                    notes.append(f"Comp={ch['completed_work']}h")
                if "due_date" in ch:
                    notes.append(f"Due={ch['due_date']}")
                if "target_date" in ch:
                    notes.append(f"Target={ch['target_date']}")
                if "parent_ref" in ch:
                    notes.append(f"Parent={ch['parent_ref']}")
                if "add_predecessors" in ch:
                    notes.append(f"After={ch['add_predecessors']}")
                if "add_successors" in ch:
                    notes.append(f"Before={ch['add_successors']}")
                note_str = f" | {', '.join(notes)}" if notes else ""
                diff_lines.append(
                    f"    ~ {op.get('work_item_type', 'Item')} #{op['id']}: {op['title']}{note_str}"
                )

        diff_lines.append("  [Iteration Totals After Update]")
        for slot in active_schedule:
            iname = slot["name"]
            btasks = week_buckets.get(iname, [])
            if btasks:
                tot = sum(float(t.get("remaining_work") or 0.0) for t in btasks)
                date_range = ""
                if slot.get("start_date") and slot.get("finish_date"):
                    date_range = f" ({slot['start_date'].isoformat()} to {slot['finish_date'].isoformat()})"
                over_flag = " ⚠️ OVER CAP" if tot > cap + 1e-6 else ""
                diff_lines.append(
                    f"    {iname}{date_range}: {tot:.1f}h / {cap:.1f}h ({len(btasks)} tasks){over_flag}"
                )

    if global_weekly_limit is not None:
        for wk_key, tot_hrs in sorted(global_week_hours.items()):
            if tot_hrs > global_weekly_limit + 1e-6:
                capacity_warnings.append(
                    f"  ⚠️ GLOBAL LIMIT EXCEEDED: {global_week_labels[wk_key]} totals "
                    f"{tot_hrs:.1f}h across projects > global_weekly_limit ({global_weekly_limit:.1f}h)"
                )

    if capacity_warnings:
        diff_lines.append("\n[CAPACITY WARNINGS]")
        diff_lines.extend(capacity_warnings)

    if deadline_warnings:
        diff_lines.append("\n[DEADLINE WARNINGS]")
        diff_lines.extend(deadline_warnings)

    plan_id = secrets.token_urlsafe(16)
    store.put(
        plan_id,
        {
            "plan_id": plan_id,
            "weekly_caps": weekly_caps,
            "operations": patch_operations,
        },
        tenant_key=tenant_key,
    )

    diff_lines.append(f"\nStaged Plan ID: {plan_id}")
    diff_lines.append(
        "Review the update set above. Call ado_commit_update_set(plan_id) once approved."
    )
    return "\n".join(diff_lines)


def _resolve_ref(ref: Any, temp_to_real_id: Dict[str, int]) -> Optional[int]:
    if ref is None:
        return None
    if isinstance(ref, int):
        return ref
    if isinstance(ref, str):
        if ref in temp_to_real_id:
            return temp_to_real_id[ref]
        if ref.isdigit():
            return int(ref)
    return None


def commit_update_set(
    client: httpx.Client,
    plan_id: str,
    plan_store: Optional[PlanStore] = None,
) -> str:
    """
    Commits a tenant-scoped staged rebalance plan to Azure DevOps.
    Uses topological parent ordering, preview-faithful sprint dates, and checkpointed progress
    so partial failures retain the plan and can be safely retried without duplicating creates.
    """
    store = plan_store or STAGED_PLANS
    org, pat = get_ado_config()
    tenant_key = compute_tenant_fingerprint(org, pat)
    plan = store.get(plan_id, tenant_key=tenant_key)
    if not plan:
        return f"ERROR: Staged plan '{plan_id}' not found (or expired). Run ado_preview_rebalance first."

    operations = plan["operations"]
    if not operations:
        store.delete(plan_id)
        return f"Plan '{plan_id}' has 0 changes to apply—board is already balanced."

    progress = plan.get("progress") or {}
    temp_to_real_id: Dict[str, int] = dict(progress.get("created") or {})
    completed_links: set[str] = set(progress.get("linked") or [])
    completed_updates: set[int] = {int(i) for i in (progress.get("updated") or [])}

    ensured_iters: set[Tuple[str, str]] = set()
    warnings: List[str] = []
    results: List[str] = [f"=== COMMITTING PLAN {plan_id} TO AZURE DEVOPS ==="]
    errors: List[str] = []

    def _ensure_op_iteration(
        proj: str,
        iter_name: str,
        start_iso: Optional[str],
        finish_iso: Optional[str],
    ) -> None:
        key = (proj, iter_name)
        if key in ensured_iters:
            return
        start_dt = parse_ado_date(start_iso) if start_iso else None
        finish_dt = parse_ado_date(finish_iso) if finish_iso else None
        ensure_iteration_exists(
            client,
            proj,
            iter_name,
            start_date=start_dt,
            finish_date=finish_dt,
            warnings=warnings,
        )
        ensured_iters.add(key)

    create_ops = _topological_sort_creates([op for op in operations if op["op"] == "create"])
    update_ops = [op for op in operations if op["op"] == "update"]

    # Pass 1: Create new items in parent-before-child topological order
    for op in create_ops:
        proj = op["project"]
        tid = op["temp_id"]
        if tid in temp_to_real_id:
            results.append(
                f"  [SKIPPED - ALREADY CREATED] {op['work_item_type']} #{temp_to_real_id[tid]} ({tid})"
            )
            continue
        try:
            parent_ref = op.get("parent_ref")
            resolved_parent = _resolve_ref(parent_ref, temp_to_real_id)
            if parent_ref is not None and resolved_parent is None:
                errors.append(
                    f"  [ERROR creating {tid}] Unresolved parent_ref '{parent_ref}' "
                    "(parent item was not created)."
                )
                continue

            _ensure_op_iteration(
                proj,
                op["iteration_name"],
                op.get("iteration_start_date"),
                op.get("iteration_finish_date"),
            )
            fields: Dict[str, Any] = {
                "title": op["title"],
                "iteration_path": op["iteration_path"],
                "stack_rank": op["stack_rank"],
                "description": op.get("description"),
                "description_format": op.get("description_format"),
                "assigned_to": op.get("assigned_to"),
                "priority": op.get("priority"),
                "due_date": op.get("due_date"),
                "target_date": op.get("target_date"),
                "tags": op.get("tags"),
            }
            if op.get("state") and op["state"] != "New":
                fields["state"] = op["state"]
            if op["work_item_type"] == "Task":
                fields["remaining_work"] = op["remaining_work"]
                fields["original_estimate"] = op.get("original_estimate", op["remaining_work"])

            created = create_work_item(
                client,
                project=proj,
                work_item_type=op["work_item_type"],
                fields=fields,
                parent_id=resolved_parent,
                ensure_iteration=False,
            )
            real_id = created["id"]
            temp_to_real_id[tid] = real_id
            results.append(
                f"  [CREATED] {op['work_item_type']} #{real_id} ({tid}) -> {op['iteration_path']} | {op['title']}"
            )
        except Exception as exc:
            errors.append(f"  [ERROR creating {tid}] {exc}")

    # Pass 2: Wire dependency links (both predecessors AND successors) on newly created items
    for op in create_ops:
        tid = op["temp_id"]
        if tid in completed_links:
            continue
        real_id = temp_to_real_id.get(tid)
        if not real_id:
            continue

        raw_preds = list(op.get("predecessors") or [])
        raw_succs = list(op.get("successors") or [])
        if not raw_preds and not raw_succs:
            completed_links.add(tid)
            continue

        unresolved: List[str] = []
        preds: List[int] = []
        for p in raw_preds:
            rid = _resolve_ref(p, temp_to_real_id)
            if rid is None:
                unresolved.append(f"predecessor '{p}'")
            else:
                preds.append(rid)

        succs: List[int] = []
        for s in raw_succs:
            rid = _resolve_ref(s, temp_to_real_id)
            if rid is None:
                unresolved.append(f"successor '{s}'")
            else:
                succs.append(rid)

        if unresolved:
            errors.append(
                f"  [ERROR linking dependencies on #{real_id} ({tid})] Unresolved refs: {', '.join(unresolved)}"
            )
            continue

        try:
            patch_work_item(
                client,
                project=op["project"],
                work_item_id=real_id,
                add_predecessor_ids=preds or None,
                add_successor_ids=succs or None,
                ensure_iteration=False,
            )
            completed_links.add(tid)
        except Exception as exc:
            errors.append(f"  [ERROR linking dependencies on #{real_id}] {exc}")

    # Pass 3: Patch existing items (fields, safe re-parenting, and dependencies)
    for u_idx, op in enumerate(update_ops):
        proj = op["project"]
        wid = op["id"]
        ch = op["changes"]
        if u_idx in completed_updates:
            results.append(
                f"  [SKIPPED - ALREADY UPDATED] {op.get('work_item_type', 'Item')} #{wid}"
            )
            continue
        try:
            resolved_parent: Optional[int] = None
            if "parent_ref" in ch and ch["parent_ref"] is not None:
                resolved_parent = _resolve_ref(ch["parent_ref"], temp_to_real_id)
                if resolved_parent is None:
                    errors.append(
                        f"  [ERROR updating #{wid}] Unresolved parent_ref '{ch['parent_ref']}'."
                    )
                    continue

            unresolved_deps: List[str] = []
            preds: List[int] = []
            for p in ch.get("add_predecessors") or []:
                rid = _resolve_ref(p, temp_to_real_id)
                if rid is None:
                    unresolved_deps.append(f"predecessor '{p}'")
                else:
                    preds.append(rid)

            succs: List[int] = []
            for s in ch.get("add_successors") or []:
                rid = _resolve_ref(s, temp_to_real_id)
                if rid is None:
                    unresolved_deps.append(f"successor '{s}'")
                else:
                    succs.append(rid)

            if unresolved_deps:
                errors.append(
                    f"  [ERROR updating #{wid}] Unresolved dependency refs: {', '.join(unresolved_deps)}"
                )
                continue

            if "iteration_name" in ch:
                _ensure_op_iteration(
                    proj,
                    ch["iteration_name"],
                    ch.get("iteration_start_date"),
                    ch.get("iteration_finish_date"),
                )

            fields = {
                k: ch[k]
                for k in (
                    "iteration_path",
                    "stack_rank",
                    "remaining_work",
                    "clear_remaining_work",
                    "completed_work",
                    "title",
                    "state",
                    "description",
                    "description_format",
                    "assigned_to",
                    "priority",
                    "due_date",
                    "target_date",
                    "tags",
                )
                if k in ch
            }

            patch_work_item(
                client,
                project=proj,
                work_item_id=wid,
                fields=fields,
                work_item_type=op.get("work_item_type"),
                parent_id=resolved_parent,
                clear_parent=bool(ch.get("clear_parent", False)),
                add_predecessor_ids=preds or None,
                add_successor_ids=succs or None,
                ensure_iteration=False,
            )
            completed_updates.add(u_idx)
            results.append(f"  [UPDATED] {op.get('work_item_type', 'Item')} #{wid} -> {ch}")
        except Exception as exc:
            errors.append(f"  [ERROR updating #{wid}] {exc}")

    if warnings:
        deduped_warnings = list(dict.fromkeys(warnings))
        results.append("\nWarnings:")
        results.extend(f"  ⚠️ {w}" for w in deduped_warnings)

    if errors:
        plan["progress"] = {
            "created": temp_to_real_id,
            "linked": sorted(completed_links),
            "updated": sorted(completed_updates),
        }
        store.put(plan_id, plan, tenant_key=tenant_key)
        results.append("\nErrors encountered:")
        results.extend(errors)
        results.append(
            f"\nPlan '{plan_id}' retained with progress checkpointed. "
            f"Call ado_commit_update_set('{plan_id}') to retry only the failed/remaining "
            "operations without duplicating created items, or run ado_preview_rebalance for a fresh plan."
        )
        return "\n".join(results)

    store.delete(plan_id)
    results.append("\nAll updates committed cleanly to Azure DevOps.")
    return "\n".join(results)
