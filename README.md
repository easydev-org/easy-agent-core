# easy-agent

Next-generation agent platform (v0 prototype): DB inbox + Redis wake, PostgreSQL,
an HTTP-native core with four native tools (`todo`, `report`, `resource`, `invoke`, `ask`),
and a Firecracker-backed **workspace** resource service.

See [`docs/DESIGN.md`](docs/DESIGN.md) for the architecture. Resource services live in their own repos (see `easy-agent-res-template`); this repo is the core + Go SDK (`arp/`).

## Components

| Binary | What it is |
|---|---|
| `cmd/easy-agent` | Core: agent API, online/offline + idle/working state, NATS JetStream inbox, single-writer turn loop, resource gateway |
| `cmd/workspace-res` | Workspace resource service: one Firecracker microVM per workspace (0.5 vCPU / 1 GiB), persistent qcow2 disk, idle freeze and hibernate |
| `cmd/github-res` | GitHub repository resource service (in-memory fake backend for dev): roles maintainer/developer/watcher, branches, PRs, tags, actions with polling, event subscriptions |
| `resources/workspace/guestd` | Static PID-1 guest agent inside the microVM: exec, read/write/list/stat over the serial console |
| `internal/llm` | AI SDK provider spec v4 client (carried over from the old agent repo) |
| `arp/` | Go SDK for resource services (ARP v1): typed methods → JSON Schema, strict validation, NATS client, manifest, idempotency, roles, file client, `arp/rsdktest` test harness |

## Quick start (embedded development deployment)

Development deployment is **fully embedded and pure static (CGO=0)** — the core binary
starts its own NATS server with JetStream and uses an embedded SQLite database, so
there is no external DB or message broker to run:

```sh
# guest initramfs (guestd + busybox) for the workspace resource service
scripts/build-guest.sh /usr/bin/busybox /work/ws/initrd.gz

# core: embedded sqlite (<data>/easy-agent.db) + embedded nats-server with JetStream
./easy-agent -addr :8080 -data ./data \
  -llm-base $LLM_BASE -model $LLM_MODEL -workspace-url http://127.0.0.1:8090

# workspace resource service: ARP over the core's embedded NATS (no core HTTP, no DB)
./workspace-res -addr :8090 -nats nats://127.0.0.1:4222 \
  -files-url http://127.0.0.1:8080 -root /work/ws-data \
  -kernel /work/ws/kernel -initrd /work/ws/initrd.gz -freeze-idle 70s -snap-idle 10m
# it publishes its manifest to agent.res.workspace-res.manifest; nothing to register manually
```

Flags: `-data` is the embedded data dir (sqlite, `nats/jetstream`, files); pass
`-dsn` or `-nats` to override with external SQLite DSN / external NATS URL later.
The binary is built with `CGO_ENABLED=0` and `ldd` reports a static executable.

## Resource service SDK (`arp/`)

```go
import "github.com/easydev-org/easy-agent/arp"

type ExecArgs struct {
    Cmd      string `json:"cmd" validate:"required,minlen=1,maxlen=4000"`
    TimeoutS int    `json:"timeout_s" validate:"optional,min=1,max=600"`
}

svc := arp.New("workspace-res", "0.0.1")
svc.Resource(arp.ResourceType{Type: "workspace", Stateful: true})
arp.TypedMethod(svc, "workspace",
    arp.Method{MethodID: "exec", Effect: "write", TimeoutMS: 600000},
    func(ctx *arp.Ctx, a ExecArgs) (any, *arp.Error) { ... })

srv := arp.NewServer(svc, arp.Options{NATSURL: "nats://127.0.0.1:4222",
    Roles: arp.RoleFunc(func(_ context.Context, rt, rid, agent string) string { ... })})
srv.Run(ctx) // publishes manifest, consumes invoke/cancel, emits result/event
```

- Manifest + `params_schema` are generated from the Go struct (`validate:"required,min=...,max=...,enum=a|b"` tags).
- Invalid args always return `Result{ok:false, error:{code:"invalid_args", details:{violations:[{path,expected,actual,message}]}}}` before the handler runs; unknown fields rejected.
- `arp.FileClient` = public file API (`POST /v1/files`, `GET /files/<code>`, `GET /v1/files/<code>`), no auth, file code is the credential.
- `arp/rsdktest` wraps the service in a NATS-free harness (`Call`, `ExpectInvalidArgs`, `ValidateManifest`).

## Public file service

Served by the core: `POST /v1/files` (multipart or raw body, returns `{code,file_id,size,sha256,media_type}`), `GET /v1/files/<code>` (metadata), `GET /v1/files` (list), `DELETE /v1/files/<code>`, `GET /files/<code>` (bytes; supports `Range`/`ETag`/`ServeContent`). No auth; file codes are random 128-bit. Bytes are content-addressed under `<data>/files`.

## Workspace methods (ARP v1)

`create`, `status`, `exec`, `read_file`, `write_file`, `list`, `stat`, plus shared-file capabilities `upload_file` (returns `file_code`) and `download_file(file_code, path)`.

## Tools and checkers (core)

- Six native tools: `todo`, `report`, `resource`, `invoke`, `image_read`, `ask`.
- `image_read(file_code)`: only accepts a file code (no paths/URLs). Loads bytes from the public file service, sniffs the format (png/jpeg/gif/webp/bmp). If it is an image: tool result is an ack and the image bytes are attached directly to the **tool-result** of the current turn (no inbox round-trip); a small `[image attached]` note (with `image_file`) is recorded in the chain so later turns can re-attach the bytes by code. If not an image: tool error, nothing attached. Size limits like opencode: images larger than 2000x2000 or 5 MiB base64 (5242880) are downscaled in 75% steps and re-encoded (JPEG for opaque photos, PNG to preserve alpha) until they fit; oversized PNGs may also be converted to JPEG when smaller. Smaller images are passed through unchanged.
- `todo(action, todos)`: `get` | `set` (REPLACES the whole list, same semantics as opencode `todowrite`). Items `{content, status: pending|in_progress|completed|cancelled, priority: high|medium|low}`; every call returns the full list.
- **LLM `toolChoice:"required"`**: every step sends the v4 `toolChoice:{"type":"required"}` (with `tools`); verified against the real gateway (`tal-coding/deepseek-v4.1-flash`): `auto` produced only text, `required` produced only a `tool-call` (no text-delta). The checker below remains as the safety net for providers that ignore `toolChoice`.
- **Checker 1 — no plain-text completion**: every model step must contain at least one
  tool call; text/reasoning alongside a tool call is fine. A plain-text-only step is
  stored as an assistant message and rejected with a checker reminder (`CHECKER: plain text
  without a tool call is not allowed...`), and the model continues.
- **Checker 2 — report within N steps**: the triggering question must be answered with
  `report` within `-max-steps` (default 12) steps. On the last allowed step the tool list
  is restricted to `report` only (plus `toolChoice:"report"`); if the model still does not
  call report, the core synthesizes a `blocked` report so a turn can never end without one.
- **`report(content, status)` is the only tool that sets activity `idle`**. `invoke`
  and `ask` end the turn but keep `activity=working` (awaiting resource result/user answer);
  the next inbox message (result / user answer) resumes the turn.
- **`ask(questions)`**: every question MUST list `options` (label/description); a free-form
  "type your own answer" choice is always offered (unless `custom:false`), `multiple` enables multi-select.
  Records an assistant message `{kind:"ask", questions:[{question, header?, options, multiple?, custom}]}`,
  ends the turn and sets activity `idle`; the user's answer arrives as a new inbox message and the agent continues to `report`.
- Turn end reasons are logged (`reason=report|resource|ask|max-steps|error`).

## Accounts, roles & resource permission (account model)

Two layers: **platform binding** (core) and **resource permission** (provider).

- Each **resource service** (provider) keeps **accounts**: an account holds a list of
  `(resource_type, resource_id, role, scope?, expires_at?)` resources. The provider is the
  source of truth for accounts and their resource lists, and judges resource-level permission
  from the account's list (method `required_role` vs the role on that resource). The provider
  never sees agent ids.
- **Core** binds each `(agent_id, service_id)` to **exactly one** account id (nullable):
  `agent_accounts(agent_id, service_id, account_id)`. No account → invoke is rejected locally
  with `forbidden`. Core generates account ids and "registers" accounts by calling the
  provider's provision API.
- Sharing a resource between two agents = two accounts that both hold the same resource
  (each with its own role); removing a resource from one account does not affect the other.
- On every `invoke`, core injects `account_id` into the ARP `InvokePayload` (like `lang`);
  the provider looks up the account's resource list for that `(resource_type, resource_id)`.
- Events carry `account_id`/`account_ids`; core maps `account_id → agent_id` via the binding
  table and delivers to `agent.inbox.<agent_id>`.

Admin API:

```sh
# bind agent a1 to a newly generated + registered account on workspace-res
curl -X PUT :8080/v1/agents/a1/accounts/workspace-res -d '{}'
# add a workspace resource (role user) to that account
curl -X POST :8080/v1/accounts/workspace-res/<account_id>/resources \
  -d '{"resource_type":"workspace","resource_id":"ws-e2e","role":"user"}'
# inspect bindings / accounts
curl :8080/v1/agents/a1/accounts
curl ':8080/v1/accounts?service=workspace-res'
# remove a resource from the account (provider deprovision + cache update)
curl -X DELETE ':8080/v1/accounts/workspace-res/<account_id>/resources?resource_type=workspace&resource_id=ws-e2e'
# unbind (agent has no account on that service → invokes rejected)
curl -X DELETE :8080/v1/agents/a1/accounts/workspace-res
```

There is no separate grant table: `resource(action=list|status)` shows the resources cached
on the agent's accounts, and account resources are the only source of truth for visibility.


## Resource request → approval → provisioning

1. Agent calls `resource(action="request", resource_type, resource_id?, reason, scope, ttl_seconds?)`
   → core stores a `resource_requests` row (`pending`) and the request is listed for the UI.
2. Admin/UI: `GET /v1/resource-requests?status=pending`, then
   `POST /v1/resource-requests/{id}/approve` (`{resource_id?, role?, scope?, ttl_seconds?, decided_by?}`)
   or `POST /v1/resource-requests/{id}/deny` (`{reason?, decided_by?}`).
3. On approve: core ensures the agent has an account on the service (creates + binds +
   registers it if needed), publishes `agent.res.<sid>.provision` with
   `{request_id, account_id, resource_type, resource_id, role, scope, ttl_seconds}` (JetStream
   `RES_PROVISION`; no agent id is ever sent). The resource service records the resource on
   the account's resource list (creating the account if the account id is new) and replies
   `provision_result {account_id, ...}`.
4. Core caches the resource on the account, marks the request `active` (or `failed`), and puts
   a `source=system, kind=request_result` message into the requesting agent's inbox, waking it.
   Denial puts `{ok:false, error:{code:"forbidden", details:{reason}}}` into the inbox.

Provision protocol: `provision {request_id?, account_id?, resource_type, resource_id, role,
scope, ttl_seconds}` — empty `account_id` means "create a new account and return its id";
deprovision `{account_id, resource_type, resource_id}` removes the resource from the account.
SDK: `arp.Provision(svc, rt, func(ctx, ProvisionArgs) (ProvisionResult, *Error))` and
`arp.Deprovision(svc, rt, func(ctx, ProvisionArgs) *Error)`; the SDK's `AccountStore` records
resource → role/scope per account (pass `arp.Options{AccountStore: ...}`; defaults to an
in-memory store). Handlers read `ctx.AccountID` (opaque) and `ctx.Role` (resolved from the
account's list for `ctx.Resource`). Clients can poll `/v1/resource-requests` or consume SSE events.

## Web UI (`easy-agent-webui`)

Svelte 5 + Tailwind v4 SPA (same stack as the old webui, new data layer for the new core API).
- Agent sidebar (online/offline + idle/working, create agent), message view rendered by kind:
  user text, `report`, `ask` (question + options), `todo`, tool `invoke` result cards
  (iframe bundle when `ui.card` is declared, JSON fallback otherwise), resource request cards with
  Approve/Deny, outbound `request_result` system cards, events.
- Composer: send message (offline queues in the inbox, online triggers turns); status pill and
  `go online/offline` button.
- Polls `/v1/agents`, `/v1/agents/{id}/messages`, `/v1/resource-requests` every 1.5s (SSE later).
- Dev: `npm install && npm run dev` (port 18410, proxies `/v1`, `/files` to :8080 and `/res-ui` to :8090).
- Prod: `npm run build` → `dist/`; serve it from the core with `WEBUI_DIR=/work/ea-webui/dist ./easy-agent ...`
  at `/webui/` (same origin as the API).

## GitHub resource service (`github-res`)

- Resource types: `github.repo/<owner>/<repo>[#<scope>]` (role = maintainer|developer|watcher carried by the resource id and remembered by the provider via provisioning), child resources `github.branch/<owner>/<repo>/<branch>` and `github.pr/<owner>/<repo>/<number>` (auto-granted to the creator by the core when the method returns `branch_resource_id` / `pr_resource_id`), and per-agent subscription resources `github.repo/...#<name>-events`.
- Roles: **watcher** read-only, watches `protected_branch_updated`, `tag_created`, `branch_protection_changed`; **developer** covers watcher, own branches/PRs/actions (`create_branch`, `push_commits` on own branch resource, `open_pr`/`update_pr`/`comment_pr`/`close_pr`, `run_action` on non-protected refs, `cancel_action`), cannot tag/push protected/merge; **maintainer** everything except pushing protected branches or others' branch resources; can `merge_pr`, `create_tag`/`delete_tag`, `review_pr`, `delete_branch` (any non-protected), `run_action` any ref.
- `run_action` triggers the workflow, polls until `completed` (no webhook) and returns the conclusion (`Result`), emitting `action_run_queued/in_progress/completed` events.
- Background poller (interval `-poll`, default 2s in dev) diffs branches/tags/protection/PRs/runs and emits events on the repository resource id / account ids; the core maps `account_id → agent_id` via bindings and delivers to the bound agents. No webhook needed.
- Dev: `./github-res -addr :8091 -nats nats://127.0.0.1:4222 -seed 'easydev-org/easy-agent:main:main,release/*'`; admin HTTP: `POST /v1/seed` and `POST /v1/mutate` (`push`/`tag`/`untag`) to simulate external GitHub changes.

## Core API (prototype)

```sh
# create an agent (offline initially)
curl -X POST :8080/v1/agents -d '{"id":"a1","name":"agent-1","online":false}'

# admin: create+a bind an account for a1 on workspace-res, then add workspace ws-e2e to it
curl -X PUT :8080/v1/agents/a1/accounts/workspace-res -d '{}'
curl -X POST :8080/v1/accounts/workspace-res/<account_id>/resources -d '{"resource_type":"workspace","resource_id":"ws-e2e","role":"user"}'

# send a message while offline -> it only accumulates in the inbox
curl -X POST :8080/v1/agents/a1/send -d '{"text":"run something in the workspace"}'
curl :8080/v1/agents/a1/inbox    # {"pending": N} from the NATS consumer

# go online: all pending inbox messages are drained in one batch and the turn starts
curl -X POST :8080/v1/agents/a1/online
curl :8080/v1/agents/a1/messages
curl :8080/v1/agents/a1/reports
curl :8080/v1/agents/a1/invocations

# remove the resource from a1's account (or unbind the account entirely)
curl -X DELETE ':8080/v1/accounts/workspace-res/<account_id>/resources?resource_type=workspace&resource_id=ws-e2e'
curl -X DELETE :8080/v1/agents/a1/accounts/workspace-res
```

Agent state: `online` (persisted) + `activity` (`idle` / `working`). While offline,
messages only pile up in the inbox; `online` drains them all at once.

The query `accept` rule in the core: `invoke` is async — the turn ends
immediately after submitting; the resource service posts the result back to
`/internal/resource/messages` and the core enqueues it as a new inbox message
which starts the next turn.

## Workspace resource service

Resource type `workspace`, methods: `create`, `status`, `exec`, `read_file`,
`write_file`, `list`, `stat`.

- One VM per workspace id, 0.5 vCPU (enforced with `cpulimit -l 50`, `vcpu_count=1`)
  and 1 GiB RAM.
- Persistent disk is stored as `disk.qcow2` per workspace; a raw working copy is
  materialized for Firecracker and folded back into qcow2 on hibernate/shutdown.
- Idle lifecycle: after `-freeze-idle` (default 70s) the VM is frozen with
  `SIGSTOP`; the next operation resumes it with `SIGCONT`. After `-snap-idle`
  the VM is hibernated (synced, stopped, committed to qcow2, process killed);
  the next operation boots it from the persisted qcow2.
- Direct API for admins/debug: `GET /v1/workspaces`, `POST /v1/exec`,
  `GET /v1/status?workspace=`, `POST /v1/freeze?workspace=`, `POST /v1/snapshot?workspace=`.

## End-to-end test

`python3 scripts/mock-llm.py` is a tiny v4 gateway mock that issues one
`resource(invoke exec)` call and then a `report` after the result arrives,
used to verify the whole flow without a real model.

## Resource budget on the dev pod

The pod's cgroup limit is 16 GiB memory and 4 CPU cores (the host has ~2 TiB RAM;
`/proc/meminfo` shows the host, the real limit is `/sys/fs/cgroup/memory.max`).
Each workspace VM requests 1 GiB + 0.5 vCPU, so roughly 10–12 VMs fit in the
pod at once; the workspace service currently starts VMs lazily on first use.

## Crash recovery & messaging (JetStream queue + DB claim/outbox)

NATS JetStream stays the inbox queue and the ARP resource bus; the **recovery
state lives in the database** so a restart resumes interrupted turns without
waiting for NATS timeouts or a shutdown hook:

- **Turn claim** (`agents.claim_at/claim_owner/claim_expires_at`): written by a
  conditional UPDATE when a turn starts (DB lease, optimistic CAS — no KV
  dependency). Terminal turns release it and reset `resume_attempts`; a crash
  or SIGTERM leaves it behind (shutdown marks it expired), which is the
  durable "turn was in flight" signature.
- **Recovery on boot** (`recoverOnBoot`): scans claimed agents, bumps the
  per-turn `resume_attempts` budget (default 10), publishes a synthetic
  `"The server restarted while you were working. Continue from where you left
  off without repeating completed work."` inbox message (dedup key per claim),
  and resumes the turn. Over budget → terminal system message + claim cleared
  (no crash loop). `scanOnce` also retries orphaned claims periodically.
- **Idempotent inbox fold**: an inbox message's stable id (producer `DedupKey`,
  else JetStream stream sequence) derives the message id (`im_<id>`), so a
  redelivered message after a crash does not duplicate the user message;
  `agent_inbox_seen` records folded ids.
- **Transactional outbox**: `FinishInvocationAndOutbox` commits the invocation
  terminal state and its pending result notification together; the outbox
  dispatcher (500ms, and on boot) publishes unsent rows and marks them sent —
  a crash between DB commit and NATS publish no longer loses the result.
- **Invoke / tool.result semantics**: the `invoke` tool's `tool.result` is only a
  verdict — success is just the ack (`accepted:true`), failure carries the error
  reason (validation/forbidden/api_changed/timeout...). The real output of an
  async resource call arrives later as a **resource-server event message**
  (`Kind="event"`, `event_type` chosen by the provider, e.g. `result` or
  `progress`), with built-in envelope fields (`service_id`, `event_id`,
  `resource_type`, `resource_id`, `account_id`, `dedup_key`, `payload`). There
  is no `progress` ARP envelope.
- **Event log is the single source of truth**: `agent_events(agent_id, seq,
  type, data)` is an append-only log; `agent_messages` + `agents.tip_id`,
  `reports`, `agent_usage`, `plans`, `agent_executions`, `agent_steps` and
  `agent_tool_calls` are **projections** rebuilt from it in seq order.
  Durable events (the minimal subset of opencode's 49 durable session events):
  `message.appended`, `tip.set`, `report.added`, `usage.added`, `synthetic`,
  `execution.started`, `execution.ended`, `step.started`, `step.ended`,
  `tool.called`, `tool.result`, `compacted`, `todo.set`. Every mutation appends
  an event and projects pending events; the projector is idempotent (tracked by
  `agents.projected_seq`) and a boot sweep (`ProjectAllPending`) repairs a crash
  between append and projection or mid-projection. No triggers/views/LISTEN-NOTIFY.
- **Streaming UI protocol (SSE)**: `GET /v1/agents/{id}/events` streams the
  same two-layer contract as the legacy easyagent `WatchSession`: **durable**
  frames are projections of `agent_events` (`message-added`, `chain-changed`,
  `report-added`, `usage-updated`, `status` busy/idle, `start-step`,
  `finish-step`, `tool-call`, `tool-result`, `compacted`, `todo-updated`)
  carrying the event `seq`, replayed from the log on reconnect (`?since=<seq>`,
  or `?since_msg=<message_id>` after a page refresh); **ephemeral** frames
  (`text-delta`, `reasoning-delta`, `tool-input-start/delta/end`, `error`,
  `retry`) are live-only, carry no `seq` and are never persisted — the finished
  step message/events are the durable boundary. `execution.ended` (status idle)
  is written before the claim is released so a next turn's `execution.started`
  cannot land first.
- **Global stream & frontend updates**: `GET /v1/events` (SSE) sends a
  `connected {build}` handshake then `webui-updated {build}` whenever
  `WEBUI_DIR/index.html` changes (hash polled every 3s, `WebUIPoll`), so an
  already-open page knows a new frontend build was dropped in and can reload.
  `/webui/index.html` is served `Cache-Control: no-cache`; Vite hashed assets
  are `immutable`. `/healthz` exposes `webui_build`.
- **Graceful shutdown**: SIGTERM/SIGINT → HTTP shutdown → stop runtime (claims
  kept, marked expired) → close NATS → close SQLite.
- Inbox stream `MaxAge` widened to 30 days.

## Messaging: NATS JetStream (no Redis, no Lua)

- **Turn lease** = JetStream KV bucket `easy-agent-leases` (TTL 30s); `Create` claims, `Update` with
  revision renews, revision-checked `Delete` releases. No Lua.
- **Inbox** = stream `AGENT_INBOX` (subjects `agent.inbox.<id>`) + one durable pull consumer
  `turn_<agent>` per agent; `AckWait` 2m, redelivery on crash (`Ack` only after a turn succeeds).
- **Wake** = core NATS subject `agent.wake.<id>` (hint only; consumers also poll on demand).
- `nats-server` is a hard dependency: missing/unreachable ⇒ core exits at startup. For embedded
  deployments the same binary can be started via `github.com/nats-io/nats-server/v2/server`.
- Redis is no longer used (removed `internal/notify`).

## Not yet implemented (next steps)

- Watcher and sidetalk.
- Embedded profile (in-process nats-server, SQLite, embedded file handler).
- Proto/connect ResourceLink stream (currently HTTP callbacks).
- Group resource service, other resource services (github/web/media).
- Resource-side roles/RBAC, `ManifestUpdated`/`Event` broadcast endpoints,
  `api_changed` auto re-discovery.
- Real Firecracker snapshot/restore (current hibernate is stop + qcow2 commit).
