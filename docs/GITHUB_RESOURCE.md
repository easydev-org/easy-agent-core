# GitHub repo 资源服务设计（github-res）

状态：草案，待审核
资源类型：`github.repo`，`resource_id = "github.repo/<owner>/<repo>"`（例如 `github.repo/easydev-org/easy-agent`）
资源服务：`github-res`（唯一与 GitHub 交互的一方；内部持有 GitHub App/安装/凭据，核心只看到 manifest + 归档的结果）

## 1. 角色与层级

| 角色 | level | 一句话 |
|---|---|---|
| `maintainer` | 30 | 维护者：监听一切事件；可合 PR、可打 tag、可跑 action、可管理分支保护；**不能直接改保护分支**（只能开开发分支 → 提 PR → 合） |
| `developer` | 20 | 开发者：**完全覆盖 watcher 的监听能力**（也能监听保护分支更新、新 tag），另可开非保护分支、改自己的分支、向保护分支提 PR、评论/看自己的 PR、跑 action、监听自己 PR / 分支 / action 的更新；**禁止打 tag、禁止推保护分支、禁止合 PR** |
| `watcher` | 10 | 观察者：只读；只监听**保护分支修改**和**新 tag**，以及对应的只读查询；无任何写权限 |

- 角色由资源服务判定（按 该资源自带的 role 在 repo 上的角色，来自 provider 自己的映射，例如 GitHub collaborator / 管理员配置）；平台 grant（core）是第二层 AND。
- 角色是 per-agent-per-repo 的；同一个 repo 不同 agent 可以是不同角色。
- **per-agent 视图**：每个 agent 通过各自不同的 resource_id 拥有独立资源视图：它创建/拥有的分支、它提的 PR、它触发的 action run、它的 watch 订阅。底层同一个 GitHub repo（共享存储），但视图、事件流与写权限按 agent 隔离。
- 保护分支集合是 provider 的配置（如 `main`、`release/*`），可通过方法只读查看。

## 2. 方法权限矩阵

标注：✅ 允许；❌ 拒绝（`forbidden{denied_by:"resource"}`）；条件写在说明里。
`required_scope` 是平台 grant 匹配的 scope（平台侧还要有对应授权）；`required_role` 是资源侧角色要求。

### 2.1 只读

| 方法 | watcher | developer | maintainer | scope | 说明 / 条件 |
|---|---|---|---|---|---|
| `get_repo` | ✅ | ✅ | ✅ | `repo:read` | 仓库元数据、默认分支、保护分支列表 |
| `list_protected_branches` | ✅ | ✅ | ✅ | `repo:read` | 保护分支名 + 保护规则摘要 |
| `list_tags` | ✅ | ✅ | ✅ | `repo:read` | tag 列表（只读） |
| `list_branches` | ❌ | ✅ | ✅ | `repo:read` | developer 只返回自己拥有/参与的分支（+保护分支名）；maintainer 返回全部 |
| `get_branch` | ❌ | ✅ 仅自己的分支 | ✅ 全部 | `repo:read` | 分支的 head sha、最近提交 |
| `read_file` | ❌ | ✅ 仅自己的分支 / 自己 PR 的 head | ✅ 任意分支 | `repo:read` | 按 branch+path 读内容（base64） |
| `list_prs` | ❌ | ✅ 仅自己提的 PR | ✅ 全部 | `repo:read` | PR 列表 |
| `get_pr` | ❌ | ✅ 仅自己提的 PR | ✅ 全部 | `repo:read` | PR 详情、mergeable、checks 摘要、reviews、comments |
| `list_pr_comments` | ❌ | ✅ 仅自己 PR | ✅ 全部 | `repo:read` | PR 评论/审阅记录 |
| `list_action_runs` | ❌ | ✅ 仅自己触发的 | ✅ 全部 | `repo:read` | run 列表 + 状态 |
| `get_action_run` | ❌ | ✅ 仅自己触发的 | ✅ 全部 | `repo:read` | run 详情、jobs 摘要、conclusion |
| `watch_list` | ✅ | ✅ | ✅ | `repo:read` | 查看自己的订阅 |
| `role_get` | ✅ | ✅ | ✅ | `repo:read` | 返回自己在该 repo 的角色（供 UI/审阅） |

### 2.2 分支与文件（写）

**归属与身份（简化：只靠 resource_id，角色随 resource_id 自带并由 provider 记住）**：provider 不需要知道 agent_id/principal，也不需要 core 每次传角色。**每个 branch / PR / 订阅都有独立的 resource_id**，由 core 按 grant 分给 Agent；provision/签发资源时 core 把该实例的 `role` 写入消息，**provider 在自身状态里记住 `resource_id → role`**，之后 Invoke 只带 resource_id，provider 用记住的角色校验 `required_role`：

- `github.repo/<owner>/<repo>`：repo 本体（只读/merge/tag/action 等 repo 级方法；可同时被多个 Agent 持有，角色不同：maintainer / developer / watcher）。
- `github.branch/<owner>/<repo>/<branch>`：分支实例。`create_branch` 时 core/provider 生成新的 branch resource_id（含 branch 名），**core 把该 branch 资源 grant 给创建者（owner）**；其他人没有 grant 就看不到、不能 push。因此“只有 owner 能改自己的分支”不需要 provider 记录 owner——**没有 grant 的 Agent 根本发不出 Invoke**。
  - maintainer 对 repo 下任意分支有 `delete_branch` 权限（repo 级方法按角色放行），但没有别人 branch 资源的 grant → 不能 push；要删它，`delete_branch` 在 repo 资源上按 branch 名操作即可（角色允许，不需 branch grant）。
- `github.pr/<owner>/<repo>/<number>`：PR 实例。`open_pr` 创建后 **core 把 PR 资源 grant 给创建者**（可读写/评论）；其他人的 PR 资源不授给 developer → 看不到、不能评论；maintainer 通过 repo 级角色对任意 PR 有 review/merge/comment 权限。
- **订阅**：订阅也是一种资源 `github.watch/<owner>/<repo>/<role-scope>`（或 repo 下的 watch 配置键 per-agent 用独立 resource_id）：`github.watch/<owner>/<repo>/<agent-scope-id>` 由 core 创建并 grant 给对应 Agent；provider 只在该资源上记录 `events[]`，不知道是谁。
- **事件**：provider 发 `Event{resource_type, resource_id, event_type, payload}`，**不带目标 Agent**；core 按“谁持有该 resource_id（或父 repo）的 grant”解析目标 Agent 再投递（并二次校验 grant/角色）。例如：
  - `protected_branch_updated` / `tag_created` 的 `resource_id` 是 `github.repo/<owner>/<repo>` → 投给所有持有该 repo grant 且订阅了该事件的 Agent（watcher/developer/maintainer 都可订阅）；
  - `branch_pushed` 的 `resource_id` 是 `github.branch/<owner>/<repo>/<branch>` → 只投给持有该 branch grant 的 Agent（owner）以及维护者（repo grant + maintainer 角色）；
  - `pr_updated` 的 `resource_id` 是 `github.pr/.../<number>` → 只投给该 PR 的 grant 持有者（创建者）与 maintainer。
- 角色随资源走：`github.repo/<o>/<r>` 资源实例在授给不同 Agent 时可以是不同绑定（如 `github.repo/<o>/<r>#a1` role=maintainer、`#a2` role=developer，或 core 为每个 (agent, repo) 生成带作用域的 resource_id），provider 按 resource_id 记住 role；不接触 agent 身份。

### 2.2 分支与文件（写）

**分支归属规则**：只有持有该 branch 资源 grant 的 Agent 能 push 它（修改自己的分支）；maintainer 对被 push 者的分支没有 grant → 改不了；repo 级 `delete_branch` 按角色允许 maintainer 删除任意非保护分支（不改内容）。保护分支任何角色都禁止直推/删除。

| 方法 | watcher | developer | maintainer | scope | 说明 / 条件 |
|---|---|---|---|---|---|
| `create_branch(name, from?)` | ❌ | ✅ | ✅ | `repo:write` | 只能创建**非保护**分支；`name` 命中保护规则（如 `main`、`release/x`）直接拒绝 `forbidden{reason:"protected_branch_name"}`；`from` 默认默认分支/指定分支的 sha；core 为该新 branch 资源授予创建者 grant（branch 资源 id 见上） |
| `push_commits(branch, message, files[{path, content\|content_base64}], delete_paths[])` | ❌ | ✅ 仅自己拥有的非保护分支 | ✅ **仅自己拥有的**非保护分支 | `repo:write` | **保护分支任何角色都禁止直推**（`forbidden{reason:"protected_branch"}`）；无论 developer 还是 maintainer，都只对自己持有 grant 的分支（自己创建的）能 push；对别人的分支没有 grant 无法修改 |
| `delete_branch(name)` | ❌ | ✅ 仅自己拥有的非保护分支 | ✅ 任意非保护分支（含别人的；不改内容，只删） | `repo:write` | 保护分支/默认分支禁止；删除别人分支写审计 |

### 2.3 PR

| 方法 | watcher | developer | maintainer | scope | 说明 / 条件 |
|---|---|---|---|---|---|
| `open_pr(head, base, title, body?, draft?)` | ❌ | ✅ | ✅ | `repo:write` | `base` 可以是保护分支；`head` 必须是非保护分支（自己的分支；maintainer 可用自己创建的分支） |
| `update_pr(number, title?, body?)` | ❌ | ✅ 自己提的 PR | ✅ 任意 PR | `repo:write` | 修改标题/描述 |
| `comment_pr(number, body)` | ❌ | ✅ 自己提的 PR | ✅ 任意 PR | `repo:write` | 评论/回复 |
| `close_pr(number)` | ❌ | ✅ 自己提的 PR（未合） | ✅ 任意 PR | `repo:write` | 关闭；重开见 `reopen_pr`（可加） |
| `review_pr(number, event=approve\|comment\|request_changes, body?)` | ❌ | ❌ | ✅ | `repo:review` | 审阅别人的 PR（自己的 PR 审阅默认不允许，由 GitHub 规则约束） |
| `merge_pr(number, method=merge\|squash\|rebase)` | ❌ | ❌ | ✅ | `repo:write` | **仅 maintainer**；合入保护分支只允许通过 merge（可合自己的 PR）；`draft=true` 拒绝；可选要求 checks 通过（见 Q3） |

### 2.4 Tag / release / 分支保护

| 方法 | watcher | developer | maintainer | scope | 说明 / 条件 |
|---|---|---|---|---|---|
| `create_tag(name, ref, message?)` | ❌ | **❌ 禁止** | ✅ | `repo:tag` | developer 调这个直接 `forbidden`；maintainer 打 tag 会产生 `tag_created` 事件（watcher 监听） |
| `delete_tag(name)` | ❌ | ❌ | ✅ | `repo:tag` | 审计；产生 `tag_deleted` |
| `set_branch_protection(branch, rules)` | ❌ | ❌ | ✅ | `repo:admin` | 保护规则变更（危险操作，审计）；见 Q4 |
| `publish_artifact(…)/list_artifacts`（可选，沿用平台 file code） | ❌ | ❌ | ✅ | `repo:artifact` | 若纳入本期（向 release 资产发布 file code）；Q5 |

### 2.5 Action

| 方法 | watcher | developer | maintainer | scope | 说明 / 条件 |
|---|---|---|---|---|---|
| `run_action(workflow, ref, inputs?)` | ❌ | ✅ 仅非保护分支（自己的分支 / PR head） | ✅ 任意 ref（含保护分支） | `repo:actions` | 触发 workflow_dispatch（或按 repository_dispatch）；**provider 接单后轮询该 run，直到 completed，再把 Result 发给触发者**（见 §4） |
| `cancel_action(run_id)` | ❌ | ✅ 仅自己触发的 | ✅ 任意 | `repo:actions` | 取消 run |

### 2.6 订阅（watch）

| 方法 | watcher | developer | maintainer | scope | 说明 |
|---|---|---|---|---|---|
| `watch_add(events[], filters?)` | ✅ 仅允许的事件 | ✅ 仅允许的事件 | ✅ 全部事件 | `repo:read` | 把事件类型加入自己的订阅；事件类型白名单按角色（见 §3） |
| `watch_remove(events[])` / `watch_clear` | ✅ | ✅ | ✅ | `repo:read` | 取消订阅 |
| `watch_list` | ✅ | ✅ | ✅ | `repo:read` | 查看当前订阅与过滤条件 |

## 3. 事件目录与「谁能监听什么」

**事件是 provider 主动发出的 `Event`（ARP type=event）**，`resource_id`（事件路由） 由 provider 按「当前订阅 + 角色可见范围」计算，只发给订阅了该事件且该事件对其可见的 agent；core 收到后仍会按平台 grant 二次校验再写入信箱。

| 事件 | payload（要点） | watcher | developer | maintainer | 说明 |
|---|---|---|---|---|---|
| `protected_branch_updated` | `branch, before_sha, after_sha, pusher, commits[], forced` | ✅（核心监听） | ✅（覆盖 watcher 能力） | ✅ | 保护分支发生 push（合并进来的也算；provider 轮询/ webhook 检测，跳过自己内部 merge 触发的重复去重按 sha） |
| `tag_created` | `tag, sha, target_branch?, created_by` | ✅（核心监听） | ✅（覆盖 watcher 能力） | ✅ | 新 tag |
| `tag_deleted` | `tag, deleted_by` | ❌ | ✅ | ✅ | |
| `branch_protection_changed` | `branch, before, after, changed_by` | ✅ | ✅ | ✅ | 默认对 watcher/developer 开放（只读事件） |
| `branch_created` / `branch_deleted` | `branch, sha?` | ❌ | ✅（resource_id=branch 资源，只投 owner） | ✅ 全部 | developer 只收到自己持有 branch grant 的事件 |
| `branch_pushed`（非保护） | `branch, before_sha, after_sha, pusher, commits[]` | ❌ | ✅ 仅自己的分支 | ✅ 全部 | 保护分支 push 用 `protected_branch_updated`，不走这个 |
| `pr_opened` | `number, title, head, base, author, draft` | ❌ | ✅ 仅自己提的 | ✅ 全部 | |
| `pr_updated` | `number, changes[], head_sha?, state?` | ❌ | ✅ 仅自己提的 | ✅ 全部 | 标题/描述/commits/state 变化 |
| `pr_commented` | `number, comment_id, author, body, kind(comment\|review)` | ❌ | ✅ 仅自己提的 | ✅ 全部 | 含 review 评论 |
| `pr_review_submitted` | `number, reviewer, state(approved\|changes_requested\|commented), body?` | ❌ | ✅ 仅自己提的 | ✅ 全部 | |
| `pr_merged` / `pr_closed` | `number, merged, merged_by, merge_commit_sha?, base, head` | ❌ | ✅ 仅自己提的 | ✅ 全部 | |
| `pr_checks_updated`（可选） | `number, combined_status, checks[]` | ❌ | ✅ 仅自己提的 | ✅ 全部 | CI 状态汇总，Q6 |
| `action_run_queued` / `action_run_in_progress` / `action_run_completed` | `run_id, workflow, ref, status, conclusion?, html_url, triggered_by, duration_s?` | ❌ | ✅ 仅自己触发的 | ✅ 全部 | `completed` 的结论也会作为 `run_action` 调用的 Result 给触发者（§4） |
| `release_published` | `tag, name, html_url, published_by` | ❌ | ❌ | ✅ | 可选，Q5 |
| `role_changed` | `resource_id, old_role, new_role`（core 按 grant 投递） | 仅发给被改的 agent | 同左 | 同左 | 协议标准事件；不随 watch 订阅 |

**角色与可订阅事件白名单（provider 在 `watch_add` 时校验，越权直接 `forbidden{reason:"event_not_allowed_for_role"}`）**：

- `watcher`：`protected_branch_updated`, `tag_created`, `branch_protection_changed`。**只能这三个**，不能订阅 PR/branch/action 事件；也不能调用任何写方法。
- `developer`：**watcher 能订阅的全部（`protected_branch_updated`, `tag_created`, `branch_protection_changed`）** + `pr_opened`, `pr_updated`, `pr_commented`, `pr_review_submitted`, `pr_merged`, `pr_closed`, `action_run_*`, `branch_pushed`, `branch_created`, `branch_deleted`, `tag_deleted`（+ Q6）。其中“自己的对象”类事件（PR/branch/action）按所有权过滤，只收到自己提的 PR、自己拥有的分支、自己触发的 run 的事件；保护分支/tag 类事件不限对象（与 watcher 相同）。
- `maintainer`：全部事件（含 `protected_branch_updated`, `tag_created`, `tag_deleted`, `branch_protection_changed`, 全部 PR/分支/action/release 事件）。

订阅默认：provision / 首次授权时不自动订阅（或可配默认：watcher 自动订阅两条、maintainer 全订阅、developer 自动订阅自己 PR/action 相关）；由 Agent 显式 `watch_add` 或管理员预置。见 Q7。

## 4. run_action 的轮询与通知流程

1. Agent 调 `invoke(workspace=github-res, resource_id=repo, method=run_action, args={workflow, ref, inputs})`。
2. provider 校验角色/ref（developer 限非保护分支）、平台 grant 由 core 先校验。
3. provider 调 GitHub API 触发 workflow（`workflow_dispatch`），拿到 `run_id`/`html_url`；**本 Invoke 不立即返回**，handler 保持运行，按 3–5s 间隔轮询 run 状态（也可先发一条 `Progress`：`{stage:"queued"}` → `{stage:"in_progress", run_id}`）；设最大等待时间（如 30–60 分钟，超时返回 `error{code:"timeout"}` 但附 `run_id`/`html_url` 让 Agent 可稍后 `get_action_run`）。
4. 轮询期间可同时向订阅者发 `action_run_queued/in_progress` 事件（不阻塞）。
5. run 结束（completed）→ provider 发 `Result{ok: conclusion=="success", result:{run_id, conclusion, html_url, duration_s, jobs 摘要}}` 给触发者（同一 call_id 收口）；并发出 `action_run_completed` 事件给订阅者（触发者自己即使没订阅也能从 Result 得知）。
6. 触发者下一轮看到 Result；maintainer / 订阅的 developer 通过事件流看到状态变化。
7. 取消：`cancel_action(run_id)` → GitHub cancel → 之后原 `run_action` 的轮询看到 conclusion=cancelled，按失败 Result 收口。

## 4.1 分支/标签/保护变的发现：也能用轮询（不接 webhook）

**默认不接 webhook**（需要公网可达的接收端 + 签名/防重放，部署复杂），provider 内部用**后台轮询 + ETag 条件请求**发现变化并发送 `Event`：

- **轮询循环**（每个 resource 实例 / repo 一个，独立 goroutine，带 jitter）：
  - **保护分支头**：`GET /repos/{owner}/{repo}/branches/{name}`（或 `git refs` `GET /repos/{owner}/{repo}/git/ref/heads/{name}`）取 `sha`；`last_seen` 存 provider 自己的存储（内存+落盘 `meta.json`/sqlite，重启保留），sha 变化 → 发 `protected_branch_updated{branch, before_sha, after_sha, pusher?（可由 commits 的 author 推断或 unknown）, commits[], forced?}`；
  - **tags**：`GET /repos/{owner}/{repo}/tags`（或 `git/refs/tags`）取 `name→sha` 集合；与上次集合比较：新增 → `tag_created{tag, sha}`；消失 → `tag_deleted{tag}`；
  - **保护规则变化**：`GET /repos/{owner}/{repo}/branches/{name}/protection`（或 `GET /repos/.../branches` + protection）比较规则摘要 → `branch_protection_changed`；
  - **branches**：`GET /repos/{owner}/{repo}/branches?per_page=100` 比较 head sha/集合 → `branch_pushed`（非保护、按 owner 过滤）、`branch_created`、`branch_deleted`；
  - **PR**：`GET /repos/{owner}/{repo}/pulls?state=all&per_page=100` 或按订阅者 PR 单查 `GET /pulls/{number}`（+ `issues/{number}/comments`, `pulls/{number}/reviews`）→ `pr_*` 事件；
  - **Actions**：`GET /repos/{owner}/{repo}/actions/runs?per_page=50` 比较 `status/conclusion/updated_at` → `action_run_*` 事件（只轮询有订阅者关心的 run，或最近 run）。
- **降频手段**：所有 GET 带 `If-None-Match`（ETag）/`If-Modified-Since`；GitHub 对 304 响应不计入 API rate limit，且返回体小。未变化的资源 401/304 即可。
- **频率**：默认保护分支/tag 每 15–30s、分支/PR 每 30–60s、Actions 每 10–15s（运行中时）/60s（空闲）；可配 `-poll-protected 20s -poll-tags 20s -poll-pr 30s -poll-actions 10s`，带随机抖动避免同一秒打爆。实例多时按 repo 共享一个轮询器（不是每个 agent 一个）。
- **主轮询之外**：`run_action` 本身的 handler 会对刚触发的 run 做**高频轮询（3–5s）**直到结束（见 §4 第 3 步），结束即 Result，不必等通用轮询器。
- **权限**：轮询用 provider 自己的 GitHub 凭证（App installation token）；事件目标仍按订阅 + 角色可见范围 + 所有者过滤后发给 core。
- **重启**：`last_seen` 落盘（provider 数据目录），重启后只对差异发事件，不把所有历史当新事件重放；首次启动若无 last_seen 则以当前状态建立基线（不刷历史事件）。
- **可替换**：轮询器做成 `Watcher` 接口，将来接 webhook 只需新增 `WebhookWatcher` 实现（同一 `emit(event)` 出口）。
- **限流兜底**：读 `X-RateLimit-Remaining`，接近 0 时降低频率/暂停 tag 轮询等低优先级项；401/403 时把对应订阅事件延迟并在日志/审计中记录。

## 5. 权限校验与错误

- 每次调用：先按 `required_role` 查 caller 在 repo 上的角色（缺失 → `forbidden{denied_by:"resource", required_role, actual_role:""}`）；再按角色/所有权做细粒度校验（例如 developer 对别人的分支/PR → `forbidden{details:{reason:"not_owner"}}`；**任何人对别人拥有的分支 push → `forbidden{details:{reason:"not_branch_owner"}}`，maintainer 也不例外**；保护分支直推 → `forbidden{details:{reason:"protected_branch"}}`；developer 打 tag → `forbidden{details:{reason:"role_not_allowed"}}`）。
- 错误结构统一沿用 ARP `Error{code, message, details, retryable}`；details 带 `reason`、`required_role`、`actual_role`、`resource_type`、`resource_id`、`method`、`branch`/`pr` 等上下文。
- 写操作都带审计（provider 自己记录：who/when/what/result），并对危险操作（保护规则变更、删 tag、合 PR、删分支）额外记录。
- 平台侧 grant 还必须包含对应 `required_scope`（`repo:read`/`repo:write`/`repo:review`/`repo:tag`/`repo:actions`/`repo:admin`）——管理员可以只给某 agent `watcher` 角色但还给 `repo:tag` scope，仍会被资源侧角色拒绝（两层 AND）。

## 6. 待确认问题（请你审核）

1. ~~Q1~~ 已定：`watcher` 允许 `list_tags`/`list_protected_branches` 只读列表；developer 覆盖 watcher，同样允许。
2. ~~Q2~~ 已定：`branch_protection_changed` 对 watcher/developer/maintainer 都开放监听。
3. **Q3**：`merge_pr` 是否要求 checks 通过/至少一个 approval？还是只按角色 allow（原型阶段简单化）？我建议先允许但返回 checks 摘要，规则可配。
4. **Q4**：`set_branch_protection` 给 maintainer 还是列为管理员/不在此三角色（provider 管理接口）？我建议暂不给模型调用，只读；保护规则由管理员配置。
5. **Q5**：是否需要 `release_published` / artifact 发布（用平台 file code）纳入本期？
6. **Q6**：`pr_checks_updated` 是否要（还是只由 `pr_updated` 带 checks 摘要）？
7. **Q7**：订阅默认值（provision 时自动订阅 vs 要求 Agent 显式 `watch_add`）；我建议 watcher 默认订阅 `protected_branch_updated`+`tag_created`，developer 首次写操作时自动订阅自己的 PR/branch/run，maintainer 不自动全订阅（显式开启，避免噪音）。
8. **Q8**：protect 分支模式（`main`、`release/*`）由 provider 配置项给出（`-protected main,release/*`）还是资源元数据；我建议 provider 配置 + `set_branch_protection` 可改。
