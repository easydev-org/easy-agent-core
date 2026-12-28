# Agent ↔ 资源服务协议（ARP, Agent Resource Protocol）v1

状态：草案 v1.0（初始版本）
适用：easy-agent core ↔ 任意资源服务（workspace / github / groups / web / media …）
传输：**NATS（core NATS + JetStream）** + 公开 HTTP 文件服务。资源服务**只与 NATS 和公开文件服务交互**，不直接连接 core、agent 或 agent DB。
编码：JSON（UTF-8），字段名 snake_case；协议版本 `protocol: "arp/1"`。日后可加 protobuf 编码，信封字段语义不变。

---

## 1. 参与方与职责

| 参与方 | 职责 |
|---|---|
| **core** | 唯一编排者：平台绑定（`agent_accounts`：`(agent, service) → account` 严格 1:1，账号/资源由 provider 权威维护，core 保留读缓存）、把 Agent 的 `invoke` 转成 `Invoke`、路由到资源、关联 `call_id`、校验目标 Agent 权限、把 `Result/Event` 投入 Agent 信箱（`agent.inbox.<agent>`）、唤醒、写 agent 消息链 |
| **资源服务（provider）** | 声明 manifest；订阅自己的 `invoke`/`cancel` 主题；按资源实例维护状态；执行方法；发布 `ack`/`progress`/`result`/`event`；执行资源侧 RBAC（`ctx.Caller` + `required_role`）；上传/下载文件走文件 API |
| **Agent** | 只通过 4 个原生工具与 core 交互（`todo`/`report`/`resource`/`invoke`/`ask`）；永远不直接与资源服务通信 |
| **文件服务** | 公开、无鉴权；`file code` 即凭证；上传返回 `file code`，凭 code 下载；支持 HTTP Range |

```
Agent ──tool──▶ core ──NATS Invoke──▶ resource service ──▶ 外部系统
                 ▲                       │
                 │                       ├── HTTP ──▶ 文件服务（上传/下载）
                 └──NATS Result/Event────┘
```

---

## 2. 主题（Subjects）与 Streams

所有 theme 前缀 `agent.`；`<sid>` = 资源服务的 `service_id`（`[a-z0-9-]+`，全局唯一、不可变）。

### 2.1 主题表

| 主题 | 方向 | 持久化 | 发布者 → 订阅者 | 用途 |
|---|---|---|---|---|
| `agent.res.<sid>.manifest` | provider→core | JetStream `RES_MANIFEST`（或 KV `res-manifests`） | provider → core | 注册/更新 manifest；core 缓存到 `resource_services` |
| `agent.res.<sid>.invoke` | core→provider | JetStream `RES_INVOKE`（durable consumer 名 `svc_<sid>`） | core → provider | 调用请求（每个 service 一个消费组，多副本分摊） |
| `agent.res.<sid>.cancel` | core→provider | JetStream `RES_INVOKE`（同一 stream，不同 subject） | core → provider | 取消在途调用（可选） |
| `agent.res.<sid>.ack` | provider→core | JetStream `RES_RESULT` | provider → core | 受理确认（accepted/rejected） |
| `agent.res.<sid>.progress` | provider→core | JetStream `RES_RESULT` | provider → core | 进度（可选、可丢弃） |
| `agent.res.<sid>.result` | provider→core | JetStream `RES_RESULT`（durable consumer 名 `core`） | provider → core | 最终结果（成功或结构化错误） |
| `agent.res.<sid>.event` | provider→core | JetStream `RES_EVENT` | provider → core | 资源主动发事件/给指定 Agent 发消息 |
| `agent.inbox.<agent_id>` | core→agent runtime | JetStream `AGENT_INBOX`（durable consumer 名 `turn_<agent_id>`） | core → agent 的 turn | Agent 信箱（用户消息、资源结果、事件、watcher、系统通知） |
| `agent.wake.<agent_id>` | core→core | core NATS（不持久） | core → core | 唤醒提示（非权威） |
| `agent.events.<agent_id>` | core→core | core NATS（不持久） | core → core | SSE 实时扇出（非权威；权威在 DB 事件 seq） |
| `agent.ctrl.agent.<agent_id>` | admin→core | JetStream `AGENT_CTRL` | 管理 API → core | online/offline、grant/revoke 等（内部也可直接走 HTTP API） |

统一约定：

- **身份只在 core**：`agent_id` 是 core 内部概念（全局唯一、不透明），**不传给 provider**；协议不传 `tenant`、不传 role。对 provider 而言只有 `resource_id`；角色由 provider 按 `resource_id` 记住（provision 时写入）。
- **provider 完全不知道 agent 是谁，也不需要**：协议不给 provider 传 agent_id/principal/role。**角色随 `resource_id` 走，由 provider 自己记住**：provision/签发一个资源实例时，core（或管理员/provision 流程）把该实例的角色写进 provision 消息（如 `role:"maintainer"`、`role:"developer"`），provider 在自己的状态里保存 `resource_id → role`；之后每次 Invoke 只带 `resource_id`，provider 用它记住的角色判断方法权限（`required_role`）。例如给 Agent A 的 `github.repo/<o>/<r>`（角色 maintainer）与给 B 的同一仓库（角色 developer）是两个带不同角色的资源绑定（或 core 给每个 Agent 生成不同 scope 的 resource_id 绑定）；provider 按 resource_id 区分。谁是谁（agent_id）只有 core 知道。

- **不存在的 `<sid>` 调用**：core 在发布前就用 manifest 缓存校验；未知 `(resource_type, method)` 直接本地失败（`not_found`/`api_changed`），不发布 `Invoke`。
- **多副本**：provider 多副本共享同一 durable consumer（queue group），JetStream 每条 Invoke 只投给一个副本；等待期间 `AckWait` 2m、`MaxDeliver=-1`（靠 `call_id` 幂等 + 超时终止）。
- **Stream 配置**：`RES_INVOKE`：`Subjects=["agent.res.*.invoke","agent.res.*.cancel"]`、`FileStorage`、`MaxAge=1h`、`MaxMsgs=1e6`；`RES_RESULT`：`Subjects=["agent.res.*.ack","agent.res.*.progress","agent.res.*.result"]`、`MaxAge=24h`；`RES_EVENT`：`MaxAge=24h`；`AGENT_INBOX`：`Subjects=["agent.inbox.*"]`、`MaxAge=24h`；`RES_MANIFEST`：`MaxAge=30d`（或 KV `res-manifests` TTL 无限，靠 provider 更新）。

### 2.2 NATS 账号权限（隔离/防伪造）

- provider 账号：只能 `publish` `agent.res.<sid>.{manifest,ack,progress,result,event}`；只能 `subscribe` `agent.res.<sid>.{invoke,cancel}`；不能发布 `agent.inbox.*`、`agent.wake.*`、`agent.events.*`、其他 `<sid>` 的主题。
- core 账号：订阅全部 `agent.res.*` 的结果/事件/manifest，发布全部 `agent.res.*.invoke/cancel` 与 `agent.inbox.*`/`agent.wake.*`/`agent.events.*`。
- 这样 `caller` 字段只能由 core 注入，provider 无法伪造其他 Agent 身份；事件携带 `account_id`，core 按 `agent_accounts` 映射到 agent 后才投递（`target_agents` 已废弃、被忽略）。

---

## 3. 公共信封（Envelope）

所有消息都是 JSON 对象，顶层字段统一：

```jsonc
{
  "protocol": "arp/1",              // 必填
  "type": "invoke|ack|progress|result|event|manifest|cancel", // 必填，与主题后缀一致
  "msg_id": "uuid",                  // 必填，消息唯一 id（幂等去重）
  "ts": "2026-12-24T09:00:00Z",      // 必填，RFC3339
  "service_id": "workspace-res",     // 必填（resource 方向）；core 方向可省略
  "call_id": "call_01J...",          // invoke/ack/progress/result/cancel 必填；关联一次调用
  "event_id": "uuid",                // event 必填
  "trace_id": "…",                   // 可选，贯穿日志
  "caller": {                        // 仅 core → provider 的 invoke 内由 core 写入（不含任何 agent 身份）
    "run_id": "…"                    // 可选：触发该轮次的 turn/消息 id
  },
  "payload": { },                    // 各类型自有字段（见下）
  "dedup_key": "result:<call_id>"    // 可选：JetStream Nats-Msg-Id，用于幂等去重
}
```

规则：

- `dedup_key` 同时写入 NATS header `Nats-Msg-Id`（JetStream 在 stream 去重窗口内丢弃重复）。
- 消费端对 `call_id`/`event_id` 做业务级幂等（窗口 ≥ 24h），不能只依赖 JetStream 去重。
- 未知字段必须忽略（向前兼容）；未知 `type` 必须回 `error(unsupported)` 且不崩溃。
- payload 上限：单条消息 ≤ 256KB（NATS `max_payload` 默认 1MB）；**超过的消息不得发送**——大内容必须先存成文件 `file code`，在 payload 里只放 `file:<code>` 引用。

### 3.1 资源类型声明：每个 Agent 的访问都是独立的

**每个 Agent 拿到的都是自己的那份资源视图/会话**——即使 `resource_id` 相同。资源服务（provider）以 `(resource_type, resource_id)` 作为资源/会话键；不同 Agent 各自独立的视图通过**各自独立的 resource_id** 表达（如每个 Agent 自己创建的 branch 资源、自己的 workspace 实例）：

- 每个 Agent 有自己的状态：角色、读游标、订阅的事件、冷启动的实例（浏览器的 session、workspace 的 VM、群成员游标）；
- 每个 Agent 收到的事件流也不一样：群聊里每个成员收到的是按成员/订阅过滤后的消息，虽然大家都指向 `group:g_123`；
- provider 内部可以共享底层存储（群消息日志、repo 内容），但那是 provider 的实现细节，**不暴露为跨 Agent 共享会话**。

manifest 不再有 `session_scope`/`collaborative`/`exclusive_instance`，只有：

```jsonc
{
  "type": "group",
  "description": "…",
  "stateful": true,              // 调用间是否保留 per-agent 会话状态（冷启动/空闲回收/生命周期提示）；false=无状态纯调用
  "methods": [ … ],
  "roles": { … }
}
```

规则：

- **所有资源都是 per-agent 视图**：每个 Agent 访问的是 core 分给它的 `resource_id`（带该实例的角色）；provider 按 `resource_id` 隔离/路由；agent_id 只在 core。
- **`stateful:true`**：provider 为该 `resource_id` 维护会话级状态（workspace 的 VM、chrome 的 session、群成员在群里的游标/订阅）；`stateful:false`：不保留状态，纯无状态调用（如 `web.search`）。
- **群聊**：类型 `group`，`stateful:true`。同一个 `group:g_123` 授给 A、B、C，三人都能 `send`/`list`，但 provider 为每个成员维护自己的游标/角色/订阅，某成员只收到发给它/它订阅的事件（`target_agents:["A"]`）；底层群消息日志是 provider 内部数据，不是协议层共享会话。
- **Chrome**：`stateful:true`，多个 Agent 有 grant 时 core 给每个 Agent 分配不同的浏览器实例 resource_id，provider 按 resource_id 维护独立 session。
- **不传 tenant / 不传 agent 身份 / 不传 role**：资源服务不区分租户，也不接触 agent；归属由 core 的 grant（agent ↔ resource_id）决定；provider 只认 `resource_id`，角色由 provider 按 `resource_id` 记住（provision 时写入）。

---

### 3.1.1 Manifest UI 字段（每个 method 可声明独特前端）

`ResourceType` 与 `Method` 都可以带可选 `ui` 对象：

```jsonc
"methods": [{
  "method_id": "exec",
  "ui": { "card": "workspace/exec-card", "height": 220 }   // 该调用结果卡片模板
}],
"ui": { "base": "/res-ui/workspace-res/0.0.1/", "version": "0.0.1",
        "detail": "workspace/panel", "icon": "workspace/icon", "height": 260 }  // 实例面板
```

- `card`：前端宿主按 `(resource_type, method)` 查到后挂 iframe 渲染一次调用的结果；`detail`：资源实例面板；`base`：该版本 UI bundle 的固定基址（core/反代 `/res-ui/<sid>/<version>/` 或资源服务自己的 `/ui/`）；`version`/`sha256` 固定版本可校验；`height` 建议初始高度。没有 `ui` 的方法宿主回退通用 JSON 卡片。
- 宿主只做通用槽位：`GET /v1/invocations/{call_id}` 返回 invocation + 从 manifest 解析的 `ui{card,detail,base,version,height}`；iframe 上下文（postMessage `card-data`）为 `{call_id, agent_id, resource_type, resource_id, method, args, ok, result, error, role, duration_ms}`；iframe 可发 `card-ready`/`card-height`/`open-view`/`ext-fetch`；主题 `?theme=`+`theme` 消息。token 不进 iframe，授权永远在服务端。
- 示例：`resources/workspace/ui/host-demo.html` 是通用槽位的最小宿主；`resources/workspace/ui/index.html` 是 workspace bundle（status/exec/file 卡片 + 实例面板）。

## 4. Manifest（服务自描述）

provider 启动（及接口/维度变化时）向 `agent.res.<sid>.manifest` 发布一条 `type=manifest`，payload 即 manifest：

```jsonc
{
  "protocol": "arp/1",
  "type": "manifest",
  "msg_id": "uuid",
  "ts": "2026-12-24T09:00:00Z",
  "service_id": "github-res",
  "payload": {
    "service_id": "github-res",
    "interface_version": "1.2.0",
    "description": "GitHub repository operations",
    "resource_types": [{
      "type": "github.repo",
      "description": "A GitHub repository",
      "roles": {                         // 可选：角色层级（高→低）
        "maintainer": { "level": 30, "description": "..." },
        "developer":  { "level": 20, "description": "..." },
        "reader":     { "level": 10, "description": "..." }
      },
      "methods": [{
        "method_id": "create_pr",
        "description": "Create a pull request",
        "params_schema": { "type": "object", "properties": { /* JSON Schema */ } },
        "result_schema": { "type": "object", "properties": { /* JSON Schema */ } },
        "effect": "write",              // read | write | dangerous
        "idempotent": true,             // 同一 idempotency_key 重发是否安全
        "async": true,                  // 是否可能长时间异步执行（总是允许 Ack 后再 Result）
        "timeout_ms": 300000,           // 建议超时；core 以此设 deadline
        "required_scope": "repo:write", // 平台授权要匹配的 scope（空=只需 grant 覆盖）
        "required_role": "developer",   // 资源侧角色要求（空=不要求）
        "deprecated": false,            // 可选
        "replaced_by": "create_pull"    // 可选
      }],
      "events": [{
        "event_type": "tag_published",
        "description": "…",
        "payload_schema": { "type": "object", "properties": { /* … */ } }
      }]
    }]
  }
}
```

要求：

- `service_id` 不可变；`interface_version` 用 semver；**加字段/加方法/新增可选参数**无需升 major；**删方法/改参数语义**要保留旧方法至少一个弃用窗口或换新 `method_id`，否则违反兼容纪律。
- 方法 `(resource_type, method_id)` 唯一；`params_schema` 必须给出（可空对象）；`result_schema` 建议给出。
- core 收到后写 `resource_services` 表 + 内存缓存；`ManifestUpdated` 语义 = 重新发布完整 manifest（覆盖），core 对已授权方法若被删，下次 `resource(list)`/`invoke` 按新清单裁剪并写审计。
- provider 应先发布 manifest 再开始消费 invoke（或订阅与发布同事务顺序），重启后重发。
- core 可提供拉取接口（`GET /v1/services/<sid>/manifest`）供调试。

---

### 5.0 这些消息和错误码各是干什么的（一页速览）

| 消息 / 错误码 | 谁发 | 什么时候用 | 解决什么问题 |
|---|---|---|---|
| **Invoke** | core → provider | Agent 调 `invoke`，core 校验 manifest+grant 后发出 | 一次调用的请求：带着 `call_id`、目标资源/方法、参数、`idempotency_key`、deadline、caller。所有后续消息都靠 `call_id` 关联 |
| **Ack** | provider → core | provider 收到 Invoke 后表示“我接了这个活”（可选） | 区分“调用已受理”与“调用已完成”：长任务时先 Ack，让 core/UI 知道请求没丢、不是没人管；`accepted=false` 表示拒收（带 error，直接收口） |
| **Progress** | provider → core | 长任务执行中的阶段/百分比更新（可选） | 只给 UI 显示进度；丢了不影响结果，永远不是终态 |
| **Result** | provider → core | 调用真正结束（成功或失败），**必发** | 唯一终态：core 用 `ok/result/error` 更新 invocations、写 Agent 信箱并唤醒下一轮；一个 `call_id` 只认第一次 Result |
| **Cancel** | core → provider | Agent 被 offline/取消、资源被撤回、超时 | 通知 provider 停止在途工作，释放 VM/浏览器等会话；provider 应尽快回 `Result{cancelled}` |
| **Event** | provider → core | 资源侧主动变化（新 tag、PR 评论、群消息、角色变更） | 无需 Agent 先调用就能给某些 Agent 发消息：core 校验目标 grant 后投进各自 inbox 并唤醒 |
| **forbidden** | core 或 provider | 平台没有 grant（`denied_by:platform`）或资源侧角色不够（`denied_by:resource`） | 告诉 Agent “没权限”，并给出 `required_role`/`required_scope`/`actual_role` 让它知道该怎么申请或找谁 |
| **withdrawn** | core 或 provider | 管理员撤回了该资源授权，或实例已删除/不存在 | 告诉 Agent 该资源已经不可用了，不要重试同一次调用；通常伴随下一次 `resource(list)` 看不到它 |
| **not_found** | provider（或 core） | 资源实例/对象/分支/文件不存在 | 区分“没权限”和“确实不存在”，避免让 Agent 误以为需要申请权限 |
| **invalid_args** | core 或 provider | 参数不符合 `params_schema`（缺字段、类型错、枚举外） | 让 Agent 能按 `violations[{path,message}]` 修正参数重试，而不是把后端 500 抛给它 |
| **api_changed** | provider | 方法签名/行为已升级，旧参数/旧方法不可用 | 触发 core 刷新 manifest 并让 Agent 在新一轮 `resource(get)` 重新发现后重试（版本化 + 自愈） |
| **conflict** | provider（或 core 独占授予） | 并发修改、对象已存在、状态机不允许 | 表示“当前状态不允许这个操作”，让 Agent 先查状态/重读再决定，而不是盲目重试 |
| **rate_limited** | provider | 触发限流 | 给出 `retry_after_ms`，让 Agent 知道等多久再试（可重试类错误） |
| **unavailable** | provider | 资源服务或其上游暂时不可用（网络/重启/容量） | 标记为可重试；core 不自动重试副作用调用，由 Agent 决定是否再调 |
| **timeout** | core（或 provider） | 超过 `deadline_at`+宽限仍无 Result，或 provider 自己超时 | 防止 Agent 永远等一个不返回的调用；core 在本地生成这条结果并收口 |
| **cancelled** | provider | 收到 `Cancel` 后停止执行 | 明确告知调用被取消（而非失败）；core 收口后不再等待 |
| **internal** | provider | 未分类的内部错误（panic 恢复后的兜底） | 保留诊断信息，避免进程崩掉或消息无响应 |
| **unsupported** | provider/core | 未知 `type`、未知 `(resource_type, method)`、未知事件 | 向前兼容：新版本加了字段/类型，旧端不能崩，返回这个让对端知道 |

**一句话理解**：`Invoke` 发起、`Ack` 接单、`Progress` 报进度、`Result` 交货、`Cancel` 撤单、`Event` 主动推送；`forbidden/withdrawn/not_found/invalid_args/api_changed/conflict/rate_limited/unavailable/timeout/cancelled/internal/unsupported` 是交货失败时对原因的分类，让 Agent 能决定“申请权限 / 查新接口 / 改参数 / 等一会 / 放弃”。

## 5. Invoke / Ack / Progress / Result

### 5.1 Invoke（core → provider）

```jsonc
{
  "protocol": "arp/1",
  "type": "invoke",
  "msg_id": "uuid",
  "ts": "…",
  "service_id": "workspace-res",
  "call_id": "call_01JABC…",
  "trace_id": "…",
  "caller": { "agent_id": "a1", "run_id": "…" },
  "payload": {
    "resource_type": "workspace",
    "resource_id": "ws-e2e",
    "method": "exec",
    "args": { "cmd": "ls -la", "timeout_s": 30 },
    "idempotency_key": "call_01JABC…",   // 默认 = call_id；core 可显式覆盖
    "deadline_ms": 300000,                // 相对 core 发出时刻的总预算（绝对 deadline 另见 deadline_at）
    "deadline_at": "2026-12-24T09:05:00Z",
    "attempt": 1                          // core 重发时递增（同一 call_id）
  },
  "dedup_key": "invoke:<call_id>:<attempt>"
}
```

- core 只有在：① 找到 manifest 且 `(resource_type, method)` 存在；② 该 `(agent_id, service_id)` 绑定了账号（`agent_accounts.account_id` 非空）时，才发布 `Invoke` 并在 `InvokePayload` 注入 `account_id`。否则在本地直接生成 `forbidden/not_found/api_changed` 结果消息进 Agent 信箱，**不发布 Invoke**。资源级权限（账号是否持有该资源、角色够不够）由 provider 按账号资源列表裁决。
- `args` 必须是 JSON object；core 先按 `params_schema` 校验，provider 收到后再校验一次（双保险），失败返回 `invalid_args`。
- `deadline_ms` 是总预算；provider 必须在 deadline 前返回 Result（或至少返回 `error{code:"timeout"}`）；core 也会在 deadline+宽限后自己生成 timeout 结果消息。
- 同一 `call_id` 重发必须幂等（`idempotency_key` 相同）；`attempt` 递增仅用于可观测性，不改变幂等键。

### 5.2 Ack（provider → core，受理确认）

```jsonc
{ "protocol": "arp/1", "type": "ack", "msg_id": "uuid", "ts": "…",
  "service_id": "workspace-res", "call_id": "call_01JABC…",
  "payload": { "accepted": true, "duplicate": false } }
```

- `accepted=false`：附带 `error`（同 Result 的 error 结构），core 直接按失败收口并把错误消息投进 Agent 信箱；**这不是最终 Result 的替代**——如果 `accepted=true`，最终结果必须再用 `Result` 收口一次（同一 `call_id`）。
- 已处理过同一 `idempotency_key` 时：`accepted=true, duplicate=true`，并且应重发（或 core 保留的）同一结果，避免调用方永远等待。
- Ack 可选（provider 可以直接跳过 Ack 直接发 Result）；core 把 `ack` 当状态更新用。

### 5.3 Progress（provider → core，可选）

```jsonc
{ "protocol": "arp/1", "type": "progress", "msg_id": "uuid", "ts": "…",
  "service_id": "workspace-res", "call_id": "call_01JABC…",
  "payload": { "percent": 40, "message": "building…", "extra": {} } }
```

仅作 UI 展示/日志，绝不作为终态；允许丢失。

### 5.4 Result（provider → core，最终结果，必填）

```jsonc
{
  "protocol": "arp/1", "type": "result", "msg_id": "uuid", "ts": "…",
  "service_id": "workspace-res", "call_id": "call_01JABC…",
  "payload": {
    "ok": true,
    "result": { "output": "…", "exit_code": 0 },       // 成功时
    "error": null,                                      // 失败时：见 Error
    "role": "developer",                                // 可选：资源侧判定的角色（审计）
    "duration_ms": 1234
  },
  "dedup_key": "result:<call_id>"
}
```

- **恰好一次语义（业务层）**：一个 `call_id` 最终只能有一次成功的 Result 收口；core 以 `call_id` 幂等（重复 Result 丢弃并记日志）。若结果含副作用，provider 必须保证同一 `idempotency_key` 只产生一次副作用。
- 失败 Result 示例：

```jsonc
{ "ok": false, "error": { "code": "forbidden", "message": "developer cannot push to protected branch",
  "details": { "denied_by": "resource", "required_role": "maintainer", "actual_role": "developer",
               "resource_type": "github.repo", "resource_id": "…", "method": "push_branch" } } }
```

### 5.5 Error 结构（统一）

```jsonc
{ "code": "forbidden", "message": "human readable", "details": { /* object, optional */ }, "retryable": false }
```

| code | 含义 | 典型 details |
|---|---|---|
| `forbidden` | 无权限（平台侧或资源侧）；平台侧 core 本地拦截，资源侧由 provider 返回 | `denied_by: platform|resource`, `required_scope`, `required_role`, `actual_role`, `agent_id` |
| `withdrawn` | 资源被管理员撤回/实例不存在 | `resource_type`, `resource_id` |
| `not_found` | 资源实例或对象不存在 | `resource_id`, `object` |
| `invalid_args` | 参数不符合 schema | `violations:[{path,message}]` |
| `api_changed` | 方法/参数已变（版本不兼容） | `latest_manifest` 或 `latest_schema`, `expected_version` |
| `conflict` | 状态冲突（并发修改、已存在） | `current` |
| `rate_limited` | 限流 | `retry_after_ms` |
| `unavailable` | 资源服务/后端暂时不可用（可重试） | — |
| `timeout` | 超过 deadline | `deadline_ms` |
| `cancelled` | 被 core Cancel | — |
| `internal` | 未分类内部错误 | — |
| `unsupported` | 未知方法/类型/事件 | `method`/`type` |

- `retryable=true` 仅表示「以同一 idempotency_key 重试该调用是安全的」；core 不自动重试副作用调用，只把它作为 Agent 重新规划的依据。

### 5.6 Cancel（core → provider）

```jsonc
{ "protocol": "arp/1", "type": "cancel", "msg_id": "uuid", "ts": "…",
  "service_id": "workspace-res", "call_id": "call_01JABC…",
  "payload": { "reason": "agent offline" } }
```

- provider 应尽快停止执行并回 `Result{ok:false,error:{code:"cancelled"}}`；无法取消时可不回，由 core timeout 收口。Cancel 幂等；对未知 `call_id` 静默忽略。

---

## 6. Event（provider → core，主动事件 / 向 Agent 发消息）

```jsonc
{
  "protocol": "arp/1", "type": "event", "msg_id": "uuid", "ts": "…",
  "service_id": "github-res", "event_id": "uuid",
  "payload": {
    "resource_type": "github.repo",
    "resource_id": "github.repo/easydev-org/easy-agent",
    "event_type": "tag_published",
    "resource_id": "github.repo/easydev-org/easy-agent",  // 事件所属资源 id；core 按 grant 投递给能访问该 resource_id 的 Agent
    "payload": { "tag": "v0.2.0", "sha": "…" },
    "dedup_key": "tag_published:v0.2.0" // 可选：事件去重键（例如同一 tag 只推一次）
  }
}
```

规则：

- core 收到后：按事件的 `account_id`/`account_ids`（provider 缺省时查账号资源读缓存）找到持有该资源的账号；用 `agent_accounts` 把每个 `(service_id, account_id)` 映射到绑定的 agent；向每个目标 `agent.inbox.<agent_id>` 写一条 `source=resource, kind=event` 消息（payload 含 event_type、resource、body），并 `wake`。
- `event_id` 幂等：core 以 `(service_id,event_id)` 或 `dedup_key` 去重；provider 可用 `Nats-Msg-Id=event:<event_id>`。
- 常见事件类型建议：`tag_published`、`branch_updated`、`pr_review_requested`、`issue_assigned`、`artifact_published`、`role_changed`、`resource_status`、`group.message`。
- 目标投递顺序：按发出顺序对待同一目标；允许跨事件乱序（Agent 上下文按消息 seq 排序）。

---

## 7. 资源侧鉴权模型（provider 内）

- 平台侧已放行才到达 provider；核心只传 `resource_id`，角色由 provider 在 provision 时记住（不传 agent 身份，防伪造靠 core 的 grant 与 NATS 账号权限）。
- 若 provider 的资源实例本身跨多租户（例如同一个 GitHub repo 被两个租户授权），provider 仍需区分“哪个租户的哪个 agent 以什么角色访问”，此时可在自己的状态里按 `agent_id` 反查租户/映射（该映射属于 provider 自己），或显式调用方在 `resource_id`/`args` 里带业务维度；协议信封不重复携带 tenant，避免出现两份不一致的身份。
- provider 在 handler 前按方法声明做检查（provider **不知道 agent 是谁**；角色是 `resource_id` 自带的，provider 在 provision 时记住）：
  1. 按 `resource_id` 取出 provider 自己保存的角色（provision 时写入的角色；缺失/未知 → 只有 `required_role` 为空的方法可调），判断是否 ≥ 方法的 `required_role`（按 manifest `roles.level` 层级比较）；core 的 grant 决定“能不能把 Invoke 发到这个 resource_id”，provider 只按该资源自带的角色判断方法权限；
  2. 平台放行的 `required_scope` 已在 core 校验过；provider 不需要重新读 grant。
- 不足时返回 `Result{ok:false,error:{code:"forbidden",details:{denied_by:"resource", required_role, actual_role, caller_agent}}}`，**不调用 handler**。
- 角色属于 provider 自己的存储（例如 GitHub collaborator、群成员、workspace owner）；变化时发布 `event_type="role_changed"`（target_agents=[该 agent] 或广播），core 以普通写信箱方式通知 Agent（下一次 turn 上下文里带上）。
- 若资源被管理员在平台侧撤回，core 不再发 Invoke，也会丢弃该资源后续的 Event 投递（provider 侧不需要知道平台 grant 细节，但仍可在自己存储里撤销）。

---

## 7.1 账号模型（account）：申请 → 批准 → provision 流程

**两层权限模型**：

1. **平台绑定（core）**：每个 `(agent_id, service_id)` 严格绑定到**恰好一个** `account_id`（可为空/未绑定）。`agent_accounts(agent_id, service_id, account_id NULL)`：没有 account → core 本地直接拒绝 invoke（`forbidden`）。core 生成 `account_id`，并通过调用 provider 的 provision 接口“注册”账号（注册语义：provider 只知道 `account_id`，**永远不知道 agent_id**）。
2. **资源级权限（provider）**：每个资源服务维护 **账号（account）**，一个账号持有多个资源 `(resource_type, resource_id, role, scope?, expires_at?)`。provider 是账号及其资源列表的事实来源；`invoke` 时 core 把 `account_id` 注入 `InvokePayload`（和 `lang` 一样，不是 agent 参数、不是会话状态），provider 按 `account_id` 找到账号，再在账号的资源列表里查找 `(resource_type, resource_id)`，用该资源的 role 判断方法 `required_role`。管理员可随时在账号上增删资源。
3. **共享**：两个 agent 共享同一个 workspace = 两个 account 各自持有一个相同的 `resource_id`（角色可不同）；从其中一个账号移除资源不影响另一个账号。

### 7.1.1 参与方与职责
- **Agent**：调 `resource(action=request, resource_type, resource_id?, reason, scope, ttl?)`（同步只读动作，不终结本轮；返回一个 `request_id`，本轮可继续或结束）。之后等待消息，不轮询。
- **core**：校验申请（类型存在于 manifest、参数合法）→ 落库 `resource_requests(status=pending)` → 向前端广播审批事件；管理员批准时：确保该 agent 在该服务上有账号（不存在则生成 `account_id`、写入绑定并注册）→ 通过 NATS 通知资源服务 **provision**（`account_id + resource`，把资源加入账号）→ 把结果作为 `source=system, kind=request_result` 消息投入申请 Agent 的信箱并唤醒；拒绝时同样通知并在信箱里返回 `denied`。
- **前端/审批人**：调用核心 `POST /v1/resource-requests/{id}/approve`（可指定 `resource_id`、role、scope、ttl）或 `/deny`。也可直接管理账号：`PUT/DELETE /v1/agents/{agent}/accounts/{service}`、`POST/DELETE /v1/accounts/{service}/{account_id}/resources`。
- **Resource Service**：通过 NATS 订阅 `agent.res.<sid>.provision` / `.deprovision`，维护账号 → 资源列表（SDK 的 `AccountStore`；资源实体的生命周期仍归 provider），完成后发 `agent.res.<sid>.provision_result`。**资源服务不接触 core DB、不接触前端、不接触 agent_id**。

### 7.1.2 NATS 主题
| 主题 | 方向 | 用途 |
|---|---|---|
| `agent.res.<sid>.provision` | core→provider（JetStream，durable `provision_<sid>`） | 把资源加入账号 / 注册账号：`{request_id?, account_id?, resource_type, resource_id, role?, scope?, ttl_seconds?, decided_by?}`。`account_id` 为空表示由 provider 新建账号并在 `provision_result` 返回 `account_id`；core 正常总是先自己生成 `account_id`。**不带 agent_id/owner_agent** |
| `agent.res.<sid>.deprovision` | core→provider | 从账号移除资源：`{request_id?, account_id, resource_type, resource_id}`（账号本身保留） |
| `agent.res.<sid>.provision_result` | provider→core | `{request_id?, account_id, resource_type, resource_id, ok, details?, error?}` |

复用 5.1–5.6 的信封与错误结构；provider 侧用 SDK `arp.Provision(svc, rt, func(ctx, ProvisionArgs) (ProvisionResult, *Error))` + `arp.Deprovision(svc, rt, ...)`。SDK 默认把 `(account_id, resource_type, resource_id) → role/scope/ttl` 记入 `Options.AccountStore`（默认内存实现，可替换为持久化实现）；handler 通过 `ctx.AccountID`（不透明）与 `ctx.Role`（provider 按账号资源列表解析）工作。

> 旧协议中的 `requested_by`（曾泄露 agent_id）、`resource_id → role` 全局映射、`resource_grants` 平台授权表均为过渡兼容保留：启动时 core 会把现有 `resource_grants` 迁移为按 `(agent, service)` 的账号 + 资源（幂等）；`POST/DELETE /v1/grants` 作为兼容壳转发到账号模型；无 `account_id` 的旧 invoke 仍回退到旧的 `RoleStore`。

### 7.1.3 请求/批准数据模型（core）
- `resource_requests(id, agent_id, resource_type, resource_id?, reason, requested_scope, requested_ttl, status: pending|approved|denied|provisioning|active|failed|cancelled|expired, decided_by, decided_at, result, created_at)`。
- `agent_accounts(agent_id, service_id, account_id NULL, created_at, updated_at)` — PK `(agent_id, service_id)`，严格 1:1。
- `accounts(account_id, service_id, created_at, updated_at)` 与 `account_resources(account_id, resource_type, resource_id, role, scope, expires_at, ...)` — core 侧的账号/资源**读缓存**（事实来源是 provider 的账号存储；管理员通过 core 的账号 API 增删资源时同步更新缓存并下发 provision/deprovision）。
- 申请状态流转：`pending` →（批准）`provisioning` →（provider ok）`active`；失败 → `failed`；拒绝 → `denied`。

### 7.1.4 前端 API（core HTTP）
- `GET /v1/resource-requests?status=pending` → 列表。
- `POST /v1/resource-requests/{id}/approve` body `{resource_id?, role?, scope?, ttl?}` → 200 `{status:"provisioning", request_id, resource_id, account_id}`。
- `POST /v1/resource-requests/{id}/deny` body `{reason?}` → 200。
- `GET /v1/agents/{agent}/accounts` → 绑定列表（含各账号缓存的资源）。
- `PUT /v1/agents/{agent}/accounts/{service}` body `{account_id?}` → 绑定到指定账号；未提供 `account_id` 则生成新 `account_id` 并注册。
- `DELETE /v1/agents/{agent}/accounts/{service}` → 解绑（此后该服务 invoke 被拒）。
- `GET /v1/accounts?service=<sid>` / `GET /v1/accounts/{service}/{account_id}/resources` → 账号及资源。
- `POST /v1/accounts/{service}/{account_id}/resources` body `{resource_type, resource_id, role?, scope?, ttl_seconds?}` → 加资源（发 provision）。
- `DELETE /v1/accounts/{service}/{account_id}/resources?resource_type=&resource_id=` → 删资源（发 deprovision）。

### 7.1.5 资源服务侧 SDK 支持
```go
svc := arp.New("workspace-res", "0.0.1")
// ... resource types/roles/methods ...
arp.Provision(svc, "workspace", func(ctx *arp.Ctx, a arp.ProvisionArgs) (arp.ProvisionResult, *arp.Error) {
    // a.AccountID (opaque) + a.ResourceID + a.Role; the SDK records the
    // resource on the account's list (creating the account if a.AccountID is empty).
    return arp.ProvisionResult{OK: true, AccountID: a.AccountID, ResourceID: a.ResourceID, Details: map[string]any{...}}, nil
})
arp.Deprovision(svc, "workspace", func(ctx *arp.Ctx, a arp.ProvisionArgs) *arp.Error {
    // SDK already removed (a.ResourceType, a.ResourceID) from a.AccountID
    return nil
})
srv := arp.NewServer(svc, arp.Options{AccountStore: myPersistentAccountStore})
```
- 方法 handler：`ctx.AccountID` 是 core 注入的账号 id，`ctx.Role` 是 provider 从该账号资源列表解析出的、针对 `ctx.Resource` 的角色；`ctx.Resource` 不在账号资源列表 → SDK 在调用 handler 前返回 `forbidden`（`details.denied_by=resource`）。
- 事件：`srv.NotifyEvent(ctx, rt, rid, evType, payload)` 自动带上持有该资源的 `account_ids`（也可显式传目标 `account_id`）；core 用 `account_id → agent_id` 绑定表投递到对应 agent 信箱。
- 测试：`srv.DispatchAccount(caller, callID, accountID, rt, rid, method, args, idemKey, deadlineMS)`；`srv.DispatchProvision(ProvisionArgs{...})` 走同一账号逻辑。
- workspace 例子：批准 `workspace ws-123` 时把 `ws-123` 记到账号资源列表（不立即启动 VM，首次 invoke 时冷启动）；`deprovision` 只从账号资源列表移除，不删磁盘/VM（显式 `delete` 才删，且另一个账号可能仍持有同一 workspace）。

### 7.1.6 时序
```
Agent --resource(request)--> core: 校验 → 写 resource_requests(pending)
用户前端: POST /v1/resource-requests/{id}/approve → core
core: ensure account(agent, service)（生成 account_id、写绑定、注册）→ 发 NATS agent.res.<sid>.provision{account_id, resource} → 状态 provisioning
provider: 收 provision → 把资源记入账号资源列表(account_id → resource+role) → 发 provision_result{account_id, ok}
core: 缓存资源到账号 → 状态 active → 把 {request_id, resource_id, ok, message} 投入 Agent 信箱 → wake
Agent: 新消息 → resource(get/list) 确认 → invoke{account_id 由 core 注入} → provider 按账号资源列表判权
```
拒绝：`denied` → `{ok:false, error:{code:"forbidden", details:{reason}}}` 消息进 Agent 信箱，Agent 可改申请或 `report`。
超时/撤回：管理员 `DELETE /v1/accounts/{service}/{account_id}/resources` 或解绑账号；到期 core 发 `deprovision`。

### 7.1.7 幂等与错误
- `request` 去重：同 agent+type+resource_id 的 pending 申请唯一（重复请求返回同一个 `request_id`）。
- 审批幂等：重复 approve/deny 返回当前状态（`conflict` 或 no-op）。
- provision 幂等：SDK 的账号记录是幂等的（`PutAccount`/`PutResource` 覆盖式）；重复 provision 返回同一 `account_id`。
- provider 不可用：core 标 `failed`；Agent 收到 `unavailable` 消息，可在下一轮重新 request。
- 安全：只有管理员身份可 approve/deny 或改账号；Agent 不能自己 approve；provider 只看到不透明的 `account_id`，看不到 `agent_id`。

## 7.2 资源模型：归属、状态、冻结与恢复（谁记录什么）

**问题**：哪个 Agent 持有哪个资源，由谁记录？例如给 agent1 分配了两个 workspace（ws-a、ws-b），freeze 一天后 agent1 重新启动，资源服务怎么恢复？——答案是**三方各记一部分，用不可变 ID 关联；恢复靠资源服务自己的持久化 + core 的 grant 记录 + 按需冷启动**。

**一句话回答（账号模型，见 7.1）**：core 只记录 **`(agent_id, service_id) → account_id` 的 1:1 绑定**（`agent_accounts`）；provider 记录 **account → 资源列表（含每个资源的 role/scope/TTL）**，并按账号资源列表判断资源级权限；provider 不知道 agent_id，core 不知道资源级角色。**资源实体与状态**（磁盘/VM/session）归 provider。core 为 `resource(list)` 保留一份账号资源的读缓存（`accounts`/`account_resources`），管理员通过 core 的账号 API 增删资源时同步更新并下发 provision/deprovision。

### 7.2.1 三方记录（单一事实来源划分）

| 事实 | 记录方 | 内容 |
|---|---|---|
| **谁被允许用哪个资源**（账号绑定 = core；账号资源列表 = provider） | **core** 绑定 + **资源服务** 账号存储（权威） | core：`agent_accounts(agent_id, service_id, account_id NULL)` 严格 1:1（一个账号可持有多资源 ws-a、ws-b）。provider：`account_id → [(resource_type, resource_id, role, scope?, expires_at?)]`，是资源级权限的事实来源；`invoke` 时 core 注入 `account_id`，provider 按账号资源列表判权。由管理员通过 core API 管理；Agent 自己不能改 |
| **资源实例的实体与状态**（有没有这个实例、在跑/冻结/磁盘、会话） | **资源服务**（权威，自己的存储） | 如 workspace-res 的 `vms[resource_id]` + 磁盘 `/work/ws-data/<id>/disk.qcow2` + 元信息 `meta.json`；chrome-res 的 session 表；github-res 的 repo→安装映射。provider 记录账号 → 资源列表（SDK `AccountStore`），**不记录 agent 身份** |
| **这次操作是谁发起、结果如何** | core `invocations` / `resource_requests` / 消息链；资源服务自己的审计日志 | `call_id, agent_id, resource_type, resource_id, method, status, result`；审计 |
| **资源类型/方法/角色** | 资源服务 manifest（core 缓存 `resource_services`） | 方法、schema、required_role/scope、stateful、UI |

要点：
- **持有关系 = core 的 (agent, service) → account 绑定 + provider 的 account → resource 列表**。两个 agent 共享同一 workspace = 两个账号都持有该 `resource_id`；从其中一个账号移除不影响另一个。资源服务不接收 agent_id；core 不保存资源级 role（仅在读缓存里镜像一份以便 list）。
- **资源实例的生命周期/状态归资源服务**（唯一能真正操作 VM/会话/磁盘的一方）。core 重启、资源服务重启、Agent 重启都不该丢：core 从 DB 恢复 grant；资源服务从自己的持久存储（磁盘目录/数据库）恢复实例。
- **core 不记录实例的运行状态**（不缓存 running/frozen），需要时通过 `invoke(status)` 或 manifest 查询；它只记录“谁能用”和“调用过什么”。

### 7.2.2 例子：agent1 有两个 workspace，冻结一天后重新启动

1. **绑定**（core DB）：`agent_accounts` 有 `(agent1, workspace-res) → acc_1`；`account_resources(acc_1)` 缓存 `ws-a`、`ws-b`（provider 的账号存储里有同样两条资源 + role）。
2. **provision 时**：`agent.res.workspace-res.provision` 带 `account_id=acc_1`、`resource_id`、`role`（不带 agent 身份）；provider 在账号 `acc_1` 的资源列表里登记 `ws-a/ws-b → role`（应落盘以便重启保留），但不急着启动 VM（可懒启动）。
3. **运行时冻结**（provider 自己）：`reaperLoop` 到 `FreezeIdle` 后 `SIGSTOP`（state=frozen）；到 `SnapIdle` 后 `Snapshot`：sync → SIGSTOP → 杀 Firecracker 进程 → `qemu-img convert -f raw -O qcow2 disk.raw → disk.qcow2`（落盘持久化）→ state=snapshotted。**磁盘 = qcow2 是实例数据的权威**；冻结/休眠不依赖 core 或内存。
4. **一天后 agent1 重新启动**：
   - core 侧：`agent.online` 只是把 Agent 状态置 online、拉取信箱；**不主动通知资源服务**。绑定和账号资源列表仍在 → `resource(list)` 仍然列出 ws-a、ws-b（除非 TTL 过期/被撤回）。
   - Agent（模型）对 ws-a 调 `invoke(workspace ws-a, method=exec/... 或 status)` → core 检查 `(agent1, workspace-res)` 有绑定 → 注入 `account_id=acc_1` 经 NATS 发 Invoke 给 workspace-res。
   - provider 收到 Invoke（用 `account_id` 找账号，在账号资源列表里找 `(workspace, ws-a)` 判 role；再按 resource_id 找实例）：
     - 若实例进程不在（一天后早已 snapshot+kill），`Start(ctx)` **从 provider 自己的持久磁盘/记录恢复**：`workspace.New` 读取 `/work/ws-data/ws-a/meta.json` 与 `disk.qcow2` → `ensureDisk` 看到 qcow2 已存在 → 调 `qemu-img convert -d qcow2 -O raw` 生成 raw 工作盘 → 启动 Firecracker（或以后换成 snapshot restore）→ guestd 就绪 → 执行命令。**调用方无感知**：`exec` 直接成功，文件还是冻结前的（qcow2 里）。
     - 如果一天内只有 gc/清理：不做自动删除；需显式 deprovision/过期/TTL 才删磁盘（策略可配：保留 N 天）。
   - **冷启动可被预热**：provider 可以在收到 provision 时或定期预取，但非必须；首个 Invoke 冷启动即可（恢复耗时取决于 qemu-img convert + Firecracker 启动，目前约百毫秒~秒级）。
5. **provider 自身重启**（不管 core/Agent 是否重启）：provider 启动时应扫描自己的数据目录（`/work/ws-data/*/meta.json`）恢复 `vms` 索引（owner、disk），不要求 core 重放 provision；磁盘在就实例在（logical）。core 侧 grant 仍在 DB，list 仍可见。
6. **TTL/撤回/过期**：grant 带 `expires_at`，core 在 list/invoke 时实时判定过期（视为不可见/拒绝）；到期后 core 发 `deprovision` → provider 停止/删除实例（或标记 orphan，保留磁盘按保留策略）；Agent 下一次 list 看不到它。撤回撤销同理。
7. **资源服务侧多副本/重启**：实例的**磁盘状态必须持久化在共享存储或本机持久卷**；`vms` 内存索引只是缓存，启动时按目录重建。资源服务不用保存“哪些 Agent 有权限”——那是 core 的事；它只记 `resource_id → role`。

### 7.2.3 为什么这样分

- **授权与执行分离**：core 知道“谁能用”，但不知道也不该知道 VM 怎么恢复；provider 知道怎么恢复，但不决定“谁能用”。改授权不用动 provider，改 provider 内部（冷启动/扩容）不用动 core。
- **恢复只需两个事实**：core 的 grant（agent→resource_id）+ provider 的持久磁盘/实例记录（resource_id→状态）。两者用不可变的 `resource_type + resource_id` 关联，不需要互相“通知恢复”。
- **重启顺序无关**：core 先起还是 provider 先起都行；provider 从磁盘自恢复，core 从 DB 自恢复；第一个 invok 触发冷启动。
- **可撤回/可过期**：authorization 一侧有 TTL/撤回；provider 侧收到 deprovision 才删数据，避免误删。

### 7.2.4 当前原型的差距（要补的）

- workspace-res 的 `owners` 目前只在内存：应写入 `meta.json`（或 provider 自己的 sqlite）以便重启保留； `vms` 索引启动时扫描 `/work/ws-data/*` 重建。
- provider 的 `Snapshot` 目前把 qcow2 落盘 + 杀进程，恢复用 `qemu-img convert + 重新启动 Firecracker`（不是 Firecracker snapshot restore）；语义对（磁盘恢复），速度可后续优化。
- grant TTL 到期的后台清理任务（现在只在 list/invoke 时判定）；`deprovision` 已实现但在批准流程里只在显式调用时用。core 目前没有“grant 过期→自动 deprovision”的定时器。
- 多副本 provider 需要共享卷或每实例归属固定副本；当前单进程内嵌/单副本可用。

## 8. 文件引用约定

- 任意 `args`/`result`/`event.payload` 中可用 `"file:<code>"` 字符串引用平台文件服务中的对象（例如 `{"file": "file:3f2a…"}` 或 `{"path": "out.png", "file_id": "3f2a…"}`）。
- provider 通过公开 HTTP 文件 API 上传/下载（无鉴权，code 即凭证）：
  - `POST /v1/files`（流式/multipart，返回 `{file_id("code"), size, sha256, media_type}`）
  - `GET /files/<code>`（支持 Range/ETag）
  - `GET /v1/files/<code>`（元数据）、`DELETE /v1/files/<code>`
- 消息 payload 禁止携带大字节（> 256KB）；先上传得 code，再在消息中引用。
- `file code` 不可猜测（UUID/128-bit 随机）；provider 不能枚举/列目录。

---

## 9. 时序与状态机

### 9.1 一次同步调用（Agent 发起，异步结果）

```
Agent --invoke--> core
core: 查 manifest → 查 grant → 写 invocations(pending) → 发布 Invoke → turn 结束
provider: 收 Invoke → Ack(accepted) → 执行 → 发布 Result
core: 收 Result → 更新 invocations(done/failed) → 写 agent.inbox → wake
Agent turn: 读 inbox 消息 → 模型继续（report 或再次调用）
```

### 9.2 长任务 + Progress

```
Invoke → Ack{accepted} → Progress{...}×N → Result{ok}  （或无 Progress 直接 Result）
core 对每个 call_id 只接受第一个终态 Result；后续重复丢弃。
```

### 9.3 失败/超时/cancel

- provider 返回 `Result{ok:false,error}`：core 收口为 failed 并把错误作为消息写入 inbox。
- provider 一直不返回：core 在 `deadline_at + 宽限(10s)` 本地生成 `timeout` 结果消息并标记 failed；若 provider 之后又发 Result，core 忽略（已终态）。
- core 发 `Cancel`：provider 回 `cancelled` 或忽略；core 仍以先到者收口。

### 9.4 资源主动事件

```
provider --Event(tag_published)--> core
core: 校验目标 Agent grant → 写各自 inbox → wake → Agent turn
```

### 9.5 资源侧角色变更

```
provider 状态变化 → Event(role_changed, target_agents=[a1])
core → a1.inbox → a1 下一轮 resource(list) 看到新角色
```

### 9.6 provider 重启 / 多副本

- 重启：重新发布 manifest → 订阅 `invoke` durable consumer（未 ack 的 Invoke 由 JetStream 重投）→ 继续处理；已在处理但未 Result 的调用由 `idempotency_key` + 重投恢复或 core timeout 收口。
- 多副本：同一 durable consumer 分摊；任意副本处理任意 `call_id`；`idempotency_key` 去重不能只靠内存（多副本需共享存储或采用 deterministic 结果）。

---

## 10. 幂等、重试与去重

| 层 | 键 | 实现 |
|---|---|---|
| Invoke 传输 | `dedup_key=invoke:<call_id>:<attempt>` / `Nats-Msg-Id` | JetStream 去重窗口（默认 2m） |
| 业务副作用 | `payload.idempotency_key`（默认 `call_id`） | provider 持久去重（≥24h），重复请求返回同一结果或 `duplicate=true` |
| 结果 | `call_id` | core 以终态为准，重复 Result 丢弃 |
| 事件 | `event_id` / `dedup_key` | core 去重（≥24h） |
| 消息 | `msg_id` | 各消费者至少一次 + msg_id 去重 |

重试策略：
- core 不自动重试 `effect=write|dangerous` 或 `idempotent=false` 的调用；仅 `unavailable/timeout` 且 `idempotent=true` 时可做一次有界重发（同一 `call_id`、`attempt+1`、新 `msg_id`）。
- provider 内部对后端（HTTP API 等）的重试自行负责；对 core 的重试只能发同一 `call_id` 的 Result，不得换新 call_id。

---

## 11. 版本与 API 变更

- `protocol: "arp/1"`：信封 v1；未知顶层字段忽略，不兼容变更走 `arp/2` 新主题/新前缀。
- manifest `interface_version`：方法删除/语义改变 → `api_changed` 错误，`details` 附最新 `manifest` 或该方法的 `latest_schema`；core 刷新缓存并把 `system/resource_api_changed` 消息投给调用方 Agent（下一轮用 `resource(get)` 重新发现后重试）。
- 推荐的兼容加字段：新增可选参数、新增方法、新增事件类型；枚举新增值消费方需能忽略未知值。

---

## 12. 限制（v1）

| 项 | 值 |
|---|---|
| 单条 NATS 消息 | ≤ 256KB（硬） |
| `Invoke` 参数 / `Result` 结果 | ≤ 256KB；更大走 `file` |
| `deadline_ms` | 默认 300000；上限 3600000（1h，可配） |
| Invoke stream `MaxAge` | 1h |
| 结果/事件保留 | 24h |
| `call_id` 去重窗口 | ≥ 24h |
| 进程并发 | provider 可配（如每资源 1 / 全局 8） |

---

## 13. Core 侧投递到 Agent 信箱的消息格式

`agent.inbox.<agent_id>` 的每条消息（由 core 生成）：

```jsonc
{
  "msg_id": "uuid",
  "source": "resource",            // user | agent | resource | watcher | system
  "kind": "result",                // message | result | event | system
  "call_id": "call_…",             // result 时
  "body": {
    "ok": true,
    "resource_type": "workspace",
    "resource_id": "ws-e2e",
    "method": "exec",
    "result": { "output": "…", "exit_code": 0 },
    "error": null,
    "role": "developer"
  },
  "created_at": "…"
}
```

事件消息 `kind="event"`：`body={ "event_type": "...", "resource_type": "...", "resource_id": "...", "payload": {...} }`。

---

## 14. 一致性测试矩阵（conformance）

资源服务实现必须通过：

1. 发布合法 manifest，core 能解析并出现在 `resource(list)`。
2. `Invoke` → `Result{ok}` 一次且仅一次收口；重复 Result 被忽略。
3. `Ack{accepted:false}` + error 收口；`Ack{accepted:true}` 后必须再发 Result。
4. 未知 `(resource_type, method)` → `api_changed`/`not_found`。
5. `params_schema` 违反 → `invalid_args`（core 侧与 provider 侧都能拦）。
6. `idempotency_key` 重复 → 同一结果，无重复副作用。
7. `Cancel` → provider 停止并返回 `cancelled` 或忽略后由 core timeout 收口。
8. `Event` 指定 `resource_id`（事件路由） 与广播；无 grant 的目标被 core 丢弃。
9. 角色不足 → `forbidden{denied_by:"resource"}`；handler 未被调用；`role_changed` 事件可达。
10. 重启恢复：未 Ack 的 Invoke 被重投；多副本分摊不重复副作用。
11. 大 payload 拒发（>256KB 必须走 file code）；`file code` 引用可下载。
12. manifest 更新后旧方法删除 → core `resource(get)` 反映变化、调用被拦。
