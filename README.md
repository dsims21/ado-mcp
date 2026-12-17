# Azure DevOps Agile Organizer & Sprint Rebalancer (`ado-mcp`)

A multi-tenant Model Context Protocol (MCP) server for **Azure DevOps REST API v7.1** that lets Claude (or any MCP client) discover projects, track deadlines, decompose goals into child tasks, update and complete work items, and rebalance weekly Sunday–Saturday sprints within caller-defined capacity budgets.

Designed with **zero hardcoded personal defaults**: a single hosted instance can safely serve multiple users across completely separate Azure DevOps organizations, with every caller supplying their own organization, PAT, assignee preferences, and weekly hour budgets per request.

Supports both **Streamable HTTP** (for multi-tenant or self-hosted remote deployments behind HTTPS) and **stdio** (for local CLI/desktop MCP integrations).

## Tools Exposed

All JSON tools return compact JSON (`separators=(",", ":")`), expose a single unified `due_date` field across all work item types (resolved from ADO's type-native scheduling field: `FinishDate` for Tasks/User Stories, `TargetDate` for Features/Epics, `DueDate` for Issues), and omit null/empty fields by default to minimize token usage.

### Read, Discovery & Lightweight Workflows
* `ado_list_projects()` — Lists all accessible projects in the caller's Azure DevOps organization (following continuation tokens).
* `ado_get_today_items(projects, date=None, tags=None, include_overdue=True, include_descriptions=True, timezone=None, ...)` — Morning-brief call returning items due today (plus overdue open items annotated with `days_overdue`), optionally filtered by tags, with Markdown/HTML descriptions included, resolved in the caller's timezone.
* `ado_get_week_hours_summary(projects, weekly_cap=None, project_caps=None, include_past=False, timezone=None)` — Fast weekly capacity check returning remaining hours, task counts, cap headroom, and `over_cap` flags per week (plus `combined_weeks` for multi-project calls) with **zero work items** returned.
* `ado_search_work_items(projects, query=None, tags=None, parent_id=None, work_item_types=None, ...)` — Searches by title/description substring, tags, direct `parent_id` (fast path via parent relations), work item type, state, iteration, or dates without reading the full board. Results, including a parent's children, are ordered by stack rank then id.
* `ado_get_closed_items(projects, since=None, until=None, tags=None, iteration=None, include_comments=True, timezone=None, ...)` — Fetches closed/done items in a time window (default `"7d"`, or `"today"`, `"yesterday"`, `"this_week"`, explicit dates, or `@current`/`@previous` iteration) together with their discussion comments in one call (skipping items with `CommentCount == 0` and fetching remaining comments concurrently).
* `ado_get_board_state(projects, states=None, work_item_types=None, tags=None, iteration=None, due_on=None, due_before=None, due_after=None, changed_since=None, closed_since=None, fields=None, drop_nulls=True, include_deadlines=False, include_iterations=True, ...)` — Filtered board snapshot with caller-selected fields, null pruning, and opt-in `upcoming_deadlines` / iteration schedules. The default read omits `stack_rank`, `created_date`, `changed_date`, and `assigned_to` (pass `fields` to include them). Hour sums are `iteration_hour_totals` on an unfiltered read and `matching_remaining_hours` when a state, type, tag, due-date, or changed/closed filter narrows the rows.
* `ado_get_work_item(project, work_item_id, include_comments=True, fields=None, drop_nulls=True)` — Fetches details of a single item including description (with `description_format`: `"markdown"` or `"html"`), acceptance criteria, relations, unified `due_date`, timestamps, and discussion comments (surfacing `comments_error` if comment retrieval fails).

### Agile Day-to-Day & Batch Management
* `ado_create_work_item(...)` — Creates any work item type with native Markdown descriptions by default (`description_format="markdown"`), unified `due_date`, optional hours, priority, tags, `assigned_to` (unassigned by default), parent, and dependency links. Returns a compact write summary by default (`return_full_item=True` to opt in to full item echo).
* `ado_update_work_item(...)` — Updates fields, Markdown/HTML descriptions, state, priority/`stack_rank`, unified `due_date` (pass `""` to clear), tags, `assigned_to` (`""` to unassign), parent, or dependency links. Returns a compact write summary by default.
* `ado_complete_work_item(project, work_item_id, completed_work=None, comment=None, done_state=None, return_full_item=False)` — Auto-detects the project's canonical completion state (`Closed` / `Done`), clears `RemainingWork` via JSON Patch `remove`, logs `CompletedWork`, appends an optional closing comment, and returns a compact write summary.
* `ado_batch_create_work_items(project, items, default_work_item_type="Task", default_iteration_path=None, default_tags=None, default_parent_id=None, chain_sequentially=False, ...)` — Validates all items upfront, deduplicates iteration creation, supports within-batch `temp_id` references, and creates multiple items in one call with compact summaries.
* `ado_batch_complete_work_items(project, work_item_ids=None, items=None, comment=None, done_state=None)` — Closes multiple items in one call using a single batch GET and cached state lookups per type, with TF401320-safe `RemainingWork` removal and compact summaries.
* `ado_split_work_item(project, parent_work_item_id, subtasks, chain_sequentially=False, assigned_to=None, description_format="markdown", ...)` — Validates all subtasks upfront and breaks a large Epic/Feature/User Story/Task into smaller child items with Markdown descriptions by default (optionally chaining them sequentially with Predecessor/Successor dependencies).
* `ado_add_comment(project, work_item_id, text)` — Appends a progress note or update to discussion history.

### Capacity-Aware Weekly Rebalancer
* `ado_preview_rebalance(weekly_caps, mutations=None, global_weekly_limit=None, start_iteration=None, timezone=None)` — Simulates creating, updating (including Markdown/HTML descriptions), closing, reordering, or re-parenting items; packs open Tasks into current/future Sunday–Saturday iterations within each project's weekly hour cap; flags deadline and capacity risks; and caches a tenant-scoped `plan_id`.
* `ado_commit_update_set(plan_id)` — Commits a staged plan (verified against the caller's tenant fingerprint) to Azure DevOps, creating missing iterations with preview-exact dates, creating items in parent-before-child topological order, wiring dependencies, safely re-parenting, and patching fields/states. Partial failures retain the plan with checkpointed progress so retrying skips already-completed writes without duplicating items.

---

## Connecting from Claude (Shared Multi-Tenant Server)

Claude Custom Connectors support encrypted request headers from a pre-approved standard header set (`Authorization`, `X-API-Key`, `X-Auth-Token`) while blocking arbitrary unapproved custom header names. To work seamlessly across **claude.ai web, Claude Desktop, Claude mobile, and Cowork** with zero header-approval friction:

1. **Generate an Azure DevOps PAT** in your Azure DevOps organization (**User settings → Personal access tokens → + New Token**) with:
   * **Work Items:** `Read & write`
   * **Project and Team:** `Read & write`
2. **Add a Custom Connector in Claude** (**Customize → Connectors → + Add → Add custom connector**):
   * **Name:** `Azure DevOps Organizer`
   * **Remote MCP Server URL:** `https://mcp.example.com/orgs/<your-ado-org>/mcp`
   * **Sign-in method:** `API key`
     * **Send as:** `Authorization: Bearer`
     * **Value:** `<server-invite-token>` *(provided by the server operator)*
   * **Other options → Add extra header:**
     * **Header name:** `X-API-Key`
     * **Header value:** `<your-ADO-PAT>`
3. *(Optional)* **Set your personal defaults in Claude Preferences or Project Instructions:**
   Because the server intentionally stores no personal defaults, tell Claude your preferred owner, timezone, and weekly hour budget in **Settings → Personal Preferences** (or a Claude Project's instructions), for example:
   > *"When creating Azure DevOps work items, set `assigned_to` to `Alex Rivera <alex@example.com>`. Use `timezone="America/Los_Angeles"` when checking my board or rebalancing sprints, and cap my weekly budget at 15 hours."*

   If omitted, new work items are created unassigned, dates fall back to `X-ADO-Timezone` / `ADO_TIMEZONE` / server local time, and rebalancing uses whatever `weekly_caps` you request.

### Connecting from Claude Code CLI

Claude Code supports both the `/orgs/<org>/mcp` path and optional `X-ADO-*` headers:

```bash
claude mcp add --transport http ado-organizer https://mcp.example.com/orgs/<your-ado-org>/mcp \
  --header "Authorization: Bearer <server-invite-token>" \
  --header "X-API-Key: <your-ADO-PAT>" \
  --header "X-ADO-Assigned-To: Alex Rivera <alex@example.com>" \
  --header "X-ADO-Timezone: America/Los_Angeles"
```

*(You can also target `https://mcp.example.com/mcp` and pass `--header "X-ADO-Org: <your-ado-org>"` instead of putting the org in the URL.)*

### Connecting from Gemini

Gemini custom MCP connectors have no field for extra headers. They run an OAuth authorization-code login and then call this server with `Authorization: Bearer <access_token>`. Azure DevOps accepts that token only when Microsoft Entra issued it for the Azure DevOps resource. This is additive: Claude's invite token and `X-API-Key` PAT are unchanged on the same server.

The directory behind the Azure DevOps org has to be a work or school tenant. Personal Microsoft accounts cannot use this path. In the org, open Organization settings → Microsoft Entra ID and copy the Directory (tenant) ID. Register an app in that tenant at [entra.microsoft.com](https://entra.microsoft.com) → App registrations → New registration:

* Name: `ado-mcp Gemini`
* Supported account types: Accounts in this organizational directory only
* Redirect URI: Web, `https://vertexaisearch.cloud.google.com/oauth-redirect`

Create a client secret and copy the value once. Under API permissions → Microsoft APIs → Azure DevOps → Delegated, add `vso.work_write` and `vso.project_write`. Do not add the app as an Azure DevOps service principal. The signed-in user must already be a member of the org.

On the server:

```bash
export ADO_TOKEN_MODE=entra
export ADO_ENTRA_TENANTS="<directory-tenant-id>"
```

Keep `MCP_AUTH_TOKENS` set if Claude callers are still using invite tokens. `ADO_ENTRA_TENANTS` is the allowlist of tenant IDs whose Azure DevOps tokens may be forwarded. The server checks the token signature, expiry, issuer, and audience against that tenant's signing keys. It does not store the token.

In the Gemini connector:

* MCP Server URL: `https://mcp.example.com/orgs/<your-ado-org>/mcp`
* Authorization URL: `https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/authorize`
* Token URL: `https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token`
* Client ID and client secret from the Entra app
* Scopes: `499b84ac-1321-427f-aa17-267ca6975798/vso.work_write 499b84ac-1321-427f-aa17-267ca6975798/vso.project_write offline_access`
* Leave "Use HTTP Basic Authentication" off. Entra expects the client secret in the token-request body.

`offline_access` is what makes Entra return the refresh token Gemini stores. Assignee and timezone are tool arguments (or `ADO_TIMEZONE`), because Gemini cannot send `X-ADO-Assigned-To` or `X-ADO-Timezone`. The organization comes from the URL, not from `X-ADO-Org`.

---

## Hosting & Local Setup

### 1. Create a Virtual Environment & Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 2. Host Remotely (Multi-Tenant Streamable HTTP)

Leave `ADO_ORG` and `ADO_PAT` **unset** on the server so it stores zero Azure DevOps credentials. Issue each user a revocable server invite token via `MCP_AUTH_TOKENS` (optional `label:token` format makes revoking individual users easy):

```bash
export MCP_TRANSPORT=streamable-http
export MCP_HOST=127.0.0.1
export MCP_PORT=8000
export MCP_PATH=/mcp
export MCP_AUTH_TOKENS="owner:$(openssl rand -hex 32),friend1:$(openssl rand -hex 32)"
export MCP_ALLOWED_HOSTS="mcp.example.com,127.0.0.1:*,localhost:*"
export MCP_ALLOWED_ORIGINS="https://claude.ai,https://mcp.example.com,http://127.0.0.1:*,http://localhost:*"

ado-mcp
```

* Health check: `GET /health` (unauthenticated, returns `{"status": "ok", ...}`)
* Multi-tenant MCP endpoint: `POST /orgs/<org>/mcp`
* Single-tenant / header-routed MCP endpoint: `POST /mcp`

> **PAT-Only Mode (Optional):** If you run the server on a private network or behind your own access gateway and want callers to pass *only* their Azure DevOps PAT (`Authorization: Bearer <ADO_PAT>` or `X-API-Key: <ADO_PAT>`), set `MCP_REQUIRE_SERVER_TOKEN=false`. On the public internet, keeping `MCP_AUTH_TOKENS` enabled is strongly recommended to prevent unauthorized proxy traffic.

Deployment templates are included in [deploy/Caddyfile](deploy/Caddyfile) and [deploy/ado-mcp.service](deploy/ado-mcp.service).

### 3. Run Locally (`stdio`)

For single-user local MCP clients (Claude Desktop `claude_desktop_config.json`, Claude Code, Cursor, etc.), `ADO_ORG` and `ADO_PAT` environment variables continue to work as a fallback:

```bash
ADO_ORG=<your-ado-org> ADO_PAT=<your-ado-pat> python ado-mcp.py
```

---

## Security Model

* **Zero credential persistence:** Caller PATs live strictly in memory inside a Python `ContextVar` for the duration of a single HTTP request and are reset in a `finally` block.
* **Tenant-scoped staged plans:** `ado_preview_rebalance` generates 128-bit `plan_id` tokens bound to a non-reversible SHA-256 fingerprint of `(org, pat)`. Raw PATs are never written to disk, and `staged_plans.json` is written with `0600` permissions (or set `ADO_STAGED_PLANS_PATH=""` for memory-only storage).
* **SSRF & query-string protection:** Organization names are validated against a strict allowlist (`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`, rejecting `..`), DNS-rebinding `Host`/`Origin` validation is enabled by default, and secrets in URL query strings are rejected with HTTP `400`.
* **Entra tokens (optional):** With `ADO_TOKEN_MODE=entra`, a bearer JWT that is not an invite token is verified against the allowlisted tenant's JWKS and forwarded to Azure DevOps as `Authorization: Bearer`. Invite-token callers still send their PAT as Basic auth. The access token is not written to disk. Staged rebalance plans for Entra callers are scoped to the tenant id and object id, so a refreshed token still matches.

## Running Tests

```bash
pytest -v
```

## License

MIT — see [LICENSE](LICENSE).
