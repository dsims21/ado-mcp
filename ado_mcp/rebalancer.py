"""Topological sorting, weekly Sunday-Saturday bin-packing, and staged plan store."""

from __future__ import annotations

import hmac
import json
import os
import re
import secrets
import time
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

from ado_mcp.ado_client import (
    CLOSED_STATES,
    create_work_item,
    current_or_previous_sunday,
    ensure_iteration_exists,
    fetch_project_items,
    get_ado_config,
    get_iteration_nodes,
    next_sunday,
    parse_ado_date,
    patch_work_item,
)
from ado_mcp.context import compute_tenant_fingerprint, resolve_assigned_to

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
    """In-memory + optional JSON-file tenant-scoped staged plan cache with TTL expiry."""

    def __init__(self, path: Optional[str] = None) -> None:
        self._plans: Dict[str, Dict[str, Any]] = {}
        cleaned_path = (path or "").strip()
        self._path = Path(cleaned_path) if cleaned_path else None
        self._load()

    def _load(self) -> None:
        if not self._path or not self._path.exists():
            return
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                self._plans = data
                self._prune()
        except Exception:
            self._plans = {}

    def _save(self) -> None:
        if not self._path:
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".tmp")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(self._plans, indent=2))
            os.chmod(tmp, 0o600)
            tmp.replace(self._path)
        except Exception:
            pass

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
        self._prune()
        plan = dict(plan)
        plan["created_at"] = time.time()
        if tenant_key is not None:
            plan["tenant_key"] = tenant_key
        self._plans[plan_id] = plan
        self._save()

    def get(
        self,
        plan_id: str,
        *,
        tenant_key: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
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
        return plan

    def delete(self, plan_id: str) -> None:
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
    for name in existing_names:
        m = re.match(r"^Iteration\s+(\d+)$", name.strip(), re.IGNORECASE)
        if m:
            max_num = max(max_num, int(m.group(1)))
    candidate = max_num + 1 if max_num > 0 else len(existing_names) + 1
    while f"Iteration {candidate}" in existing_names:
        candidate += 1
    return f"Iteration {candidate}"


def _build_future_iteration_schedule(
    nodes: List[Dict[str, Any]],
    start_iteration: Optional[str] = None,
    today: Optional[date] = None,
) -> List[Dict[str, Any]]:
    """
    Returns chronologically ordered iterations starting from the current (or requested)
    Sun-Sat week, skipping already-finished past iterations by default.
    """
    ref = today or date.today()
    all_names = [n["name"] for n in nodes]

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
                "name": n["name"],
                "start_date": s_date,
                "finish_date": f_date,
                "exists": True,
            }
        )

    if start_iteration:
        short_start = start_iteration.split("\\")[-1]
        idx = next((i for i, it in enumerate(schedule) if it["name"] == short_start), None)
        if idx is not None:
            active_schedule = schedule[idx:]
        else:
            start_sun = next_sunday(latest_finish + timedelta(days=1)) if latest_finish else current_or_previous_sunday(ref)
            active_schedule = [
                {
                    "name": short_start,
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
                if latest_finish and latest_finish >= ref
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
    ref = today or date.today()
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


def preview_rebalance(
    client: httpx.Client,
    weekly_caps: Dict[str, float],
    mutations: Optional[List[Dict[str, Any]]] = None,
    global_weekly_limit: Optional[float] = None,
    start_iteration: Optional[str] = None,
    plan_store: Optional[PlanStore] = None,
    today: Optional[date] = None,
) -> str:
    """
    Simulates adding, updating, closing, or re-parenting work items and re-packs all open Tasks
    into 1-week Sunday-Saturday Iterations respecting dependency order and weekly hour caps.
    """
    store = plan_store or STAGED_PLANS
    ref_today = today or date.today()
    org, pat = get_ado_config()
    tenant_key = compute_tenant_fingerprint(org, pat)

    total_allocated = sum(weekly_caps.values())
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
    explicit_updates: Dict[int, Dict[str, Any]] = defaultdict(dict)
    explicit_add_preds: Dict[int, List[Any]] = defaultdict(list)
    explicit_add_succs: Dict[int, List[Any]] = defaultdict(list)

    for idx, mut in enumerate(mutations):
        action = mut.get("action", "")
        proj = mut.get("project")
        if not proj:
            return f"ERROR: Mutation #{idx + 1} is missing required field 'project'."

        if action in MUTATION_TYPE_MAP or action == "create_item":
            wi_type = MUTATION_TYPE_MAP.get(action) or mut.get("work_item_type", "Task")
            prefix = wi_type.upper().replace(" ", "_")
            temp_id = mut.get("temp_id") or f"NEW_{prefix}_{idx + 1}"
            after_refs = list(mut.get("after_refs") or [])
            before_refs = list(mut.get("before_refs") or [])
            default_hours = 1.0 if wi_type == "Task" else 0.0
            resolved_assignee = resolve_assigned_to(mut.get("assigned_to"))
            item = {
                "id": temp_id,
                "is_new": True,
                "project": proj,
                "type": wi_type,
                "title": mut["title"],
                "state": mut.get("state") or "New",
                "description": mut.get("description"),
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

            # If transitioning to a closed/done state, default remaining_work to 0 unless explicitly set
            if target.get("state") in CLOSED_STATES and "remaining_work" not in mut:
                if target.get("type") == "Task" and target.get("remaining_work", 0.0) > 0:
                    target["remaining_work"] = 0.0
                    explicit_updates[tid]["remaining_work"] = 0.0

        else:
            return (
                f"ERROR: Unknown mutation action '{action}'. Supported actions: "
                "create_epic, create_feature, create_user_story, create_task, create_item, "
                "update_task, update_item."
            )

    patch_operations: List[Dict[str, Any]] = []
    deadline_warnings: List[str] = []
    cap_header = (
        f"Global Cap: {global_weekly_limit}h/wk"
        if global_weekly_limit is not None
        else f"Weekly Total: {total_allocated:.1f}h/wk"
    )
    diff_lines: List[str] = [
        f"=== PROPOSED ADO UPDATE SET ({cap_header} | Sun–Sat Weeks) ==="
    ]

    for proj, cap in weekly_caps.items():
        nodes = nodes_by_proj.get(proj, [])
        all_existing_names = [n["name"] for n in nodes]
        active_schedule = _build_future_iteration_schedule(
            nodes, start_iteration=start_iteration, today=ref_today
        )

        # Open tasks get packed into weekly iterations; closed/done tasks get patched directly without occupying capacity
        proj_open_tasks = [
            it
            for it in item_by_id.values()
            if it["project"] == proj
            and it["type"] == "Task"
            and it.get("state") not in CLOSED_STATES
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
            new_stack_rank = float((rank_idx + 1) * 1000)

            old_iter = task.get("iteration_path")
            task["planned_iteration"] = target_iter_path
            task["planned_stack_rank"] = new_stack_rank
            current_week_hours += hrs
            week_buckets[target_iter_name].append(task)

            # Check deadline risk
            deadline_str = task.get("due_date") or task.get("finish_date") or task.get("target_date")
            deadline_dt = parse_ado_date(deadline_str) if deadline_str else None
            if deadline_dt and slot.get("finish_date") and slot["finish_date"] > deadline_dt:
                deadline_warnings.append(
                    f"  ⚠️ DEADLINE RISK: {task['id']} ({task['title']}) due {deadline_dt.isoformat()} "
                    f"but scheduled in {target_iter_name} (ends {slot['finish_date'].isoformat()})"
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
                        "assigned_to": task.get("assigned_to"),
                        "iteration_name": target_iter_name,
                        "iteration_path": target_iter_path,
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
        default_iter_name = active_schedule[0]["name"]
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
                nt_iter_path = sorted(child_iters)[0]
            else:
                nt_iter_path = f"{proj}\\{default_iter_name}"
            nt_iter_name = nt_iter_path.split("\\", 1)[1] if "\\" in nt_iter_path else default_iter_name
            patch_operations.insert(
                0,
                {
                    "op": "create",
                    "project": proj,
                    "temp_id": non_task["id"],
                    "work_item_type": non_task["type"],
                    "title": non_task["title"],
                    "state": non_task.get("state"),
                    "description": non_task.get("description"),
                    "assigned_to": non_task.get("assigned_to"),
                    "iteration_name": nt_iter_name,
                    "iteration_path": nt_iter_path,
                    "stack_rank": non_task["stack_rank"],
                    "priority": non_task.get("priority"),
                    "due_date": non_task.get("due_date"),
                    "target_date": non_task.get("target_date"),
                    "tags": non_task.get("tags"),
                    "parent_ref": non_task.get("parent_id"),
                    "predecessors": list(non_task.get("predecessors") or []),
                    "successors": list(non_task.get("successors") or []),
                },
            )

        diff_lines.append(f"\nProject: {proj} (Cap: {cap:.1f}h/week)")
        new_ops = [p for p in patch_operations if p["project"] == proj and p["op"] == "create"]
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
                    old_short = (op["old_iteration"] or "Backlog").split("\\")[-1]
                    new_short = ch["iteration_path"].split("\\")[-1]
                    notes.append(f"{old_short} -> {new_short}")
                if "state" in ch:
                    notes.append(f"State={ch['state']}")
                if "assigned_to" in ch:
                    notes.append(f"Assigned={ch['assigned_to'] or '(unassigned)'}")
                if "remaining_work" in ch:
                    notes.append(f"Rem={ch['remaining_work']}h")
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
                diff_lines.append(
                    f"    {iname}{date_range}: {tot:.1f}h / {cap:.1f}h ({len(btasks)} tasks)"
                )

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
    """Commits a tenant-scoped staged rebalance plan to Azure DevOps."""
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

    temp_to_real_id: Dict[str, int] = {}
    results: List[str] = [f"=== COMMITTING PLAN {plan_id} TO AZURE DEVOPS ==="]
    errors: List[str] = []

    create_ops = [op for op in operations if op["op"] == "create"]
    create_ops.sort(key=lambda o: HIERARCHY_CREATE_ORDER.get(o["work_item_type"], 3))

    # Pass 1: Create new items in hierarchy order (Epics -> Features -> Stories -> Tasks)
    for op in create_ops:
        proj = op["project"]
        try:
            ensure_iteration_exists(client, proj, op["iteration_name"])
            fields: Dict[str, Any] = {
                "title": op["title"],
                "iteration_path": op["iteration_path"],
                "stack_rank": op["stack_rank"],
                "description": op.get("description"),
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

            resolved_parent = _resolve_ref(op.get("parent_ref"), temp_to_real_id)
            created = create_work_item(
                client,
                project=proj,
                work_item_type=op["work_item_type"],
                fields=fields,
                parent_id=resolved_parent,
            )
            real_id = created["id"]
            temp_to_real_id[op["temp_id"]] = real_id
            results.append(
                f"  [CREATED] {op['work_item_type']} #{real_id} ({op['temp_id']}) -> {op['iteration_path']} | {op['title']}"
            )
        except Exception as exc:
            errors.append(f"  [ERROR creating {op['temp_id']}] {exc}")

    # Pass 2: Wire dependency links (both predecessors AND successors) on newly created items
    for op in create_ops:
        real_id = temp_to_real_id.get(op["temp_id"])
        if not real_id:
            continue
        preds = [
            rid
            for p in (op.get("predecessors") or [])
            if (rid := _resolve_ref(p, temp_to_real_id)) is not None
        ]
        succs = [
            rid
            for s in (op.get("successors") or [])
            if (rid := _resolve_ref(s, temp_to_real_id)) is not None
        ]
        if preds or succs:
            try:
                patch_work_item(
                    client,
                    project=op["project"],
                    work_item_id=real_id,
                    add_predecessor_ids=preds,
                    add_successor_ids=succs,
                )
            except Exception as exc:
                errors.append(f"  [ERROR linking dependencies on #{real_id}] {exc}")

    # Pass 3: Patch existing items (fields, safe re-parenting, and dependencies)
    for op in [o for o in operations if o["op"] == "update"]:
        proj = op["project"]
        wid = op["id"]
        ch = op["changes"]
        try:
            if "iteration_name" in ch:
                ensure_iteration_exists(client, proj, ch["iteration_name"])

            fields = {
                k: ch[k]
                for k in (
                    "iteration_path",
                    "stack_rank",
                    "remaining_work",
                    "completed_work",
                    "title",
                    "state",
                    "description",
                    "assigned_to",
                    "priority",
                    "due_date",
                    "target_date",
                    "tags",
                )
                if k in ch
            }
            resolved_parent = (
                _resolve_ref(ch["parent_ref"], temp_to_real_id)
                if "parent_ref" in ch
                else None
            )
            preds = [
                rid
                for p in (ch.get("add_predecessors") or [])
                if (rid := _resolve_ref(p, temp_to_real_id)) is not None
            ]
            succs = [
                rid
                for s in (ch.get("add_successors") or [])
                if (rid := _resolve_ref(s, temp_to_real_id)) is not None
            ]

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
            )
            results.append(f"  [UPDATED] {op.get('work_item_type', 'Item')} #{wid} -> {ch}")
        except Exception as exc:
            errors.append(f"  [ERROR updating #{wid}] {exc}")

    if errors:
        results.append("\nErrors encountered:")
        results.extend(errors)
        results.append("\nPlan retained in cache only if you need to inspect; re-run preview before retrying.")
        store.delete(plan_id)
        return "\n".join(results)

    store.delete(plan_id)
    results.append("\nAll updates committed cleanly to Azure DevOps.")
    return "\n".join(results)
