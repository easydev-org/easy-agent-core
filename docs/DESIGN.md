# easy-agent 设计方案（下一代 Agent 平台）

状态：草案 v0.1
原则：**不复用旧 `easyagent` 的 agent 能力**（tool 注册、NATS 协议、agent.v1 事件契约、group 内置工具、Ask/askSession 等）。只保留可借鉴的工程经验（Go、connect-go、GORM、自研 LLM v4 客户端）。

---

## 0. 一句话概括

旧版是「**会话 + 预注册工具 + 同步 tool call 循环 + NATS 总线**」；
新版是「**常驻 Agent + 资源服务（Resource Service） + 异步调用 + 资源侧主动推消息 + 极简内置四工具**」。

Agent 本身只做三件事：**计划、汇报、访问资源（查看/申请/调用）**。
所有真实能力（文件、GitHub、网页、媒体模型、群聊、其他 Agent……）都活在**资源服务**里，通过一套**直接的双向协议**对接，而不是 NATS 主题或 tool call/tool result。

---

## 1. 现状盘点：旧平台的内置能力（为什么要抛弃）

旧仓库 `easydev-org/easyagent` 的 bundled manifest 共注册了 28 个工具，另有若干运行时内置机制。它们本质上都是「平台内置工具/能力」：

### 1.1 bundled/manifest.yaml 里的工具

| 分类 | 工具 |
|---|---|
| 计划/历史 | `todo-write`、`history-search`、`history-range-read`、`history-read` |
| 文件/媒体读取 | `file-info`、`file-read`、`image-read`、`audio-transcribe` |
| 网络 | `web-search`、`web-fetch` |
| 媒体生成 | `image-generate`、`image-edit`、`video-generate`、`tts-generate`、`tts-clone` |
| 群聊/委派 | `group-create`、`group-list`、`group-members`、`group-send`、`spawn` |
| 模型配置类 | `search_provider`、`model.text`、`model.image`、`model.image_edit`、`model.video`、`model.speech`、`model.speech_clone`、`model.transcription` |

### 1.2 运行时内置能力（非 manifest 工具）

- **Turn loop / 预算**：`agent.RunTurn` 多步循环、`MaxTurns`、`finish` 收尾、`max-steps`。
- **同步 tool call**：模型发出 tool-call → 当场执行 → tool-result 回填，再继续下一步（正是要抛弃的模式）。
- **工具预注册与配置启用**：preset / tool config / grant / permission / denial，`RequiredConfig` 不满足即不可用。
- **NATS/JetStream 依赖**：session lease（KV CAS）、mailbox durable consumer、事件流、配置 KV。
- **上下文压缩**：compaction（overflow/manual）、fold checkpoint。
- **中断/恢复**：interruptwatch、resumewatch、跨副本 cancel。
- **idlewatch**：空闲监控。
- **群聊与义务**：group coordinator、group obligation、消息 kind（request/reply/system）、成员可见性。
- **Ask 旁路**：`AskOnce` / `askSession` —— 读已持久化历史、无工具、单步、纯文本回答，结果以 system 消息写进群（新版由 sidetalk 取代）。
- **锁与状态**：running/idle（busy/idle 事件），副本间租约。

这些中只有「计划、汇报」被保留为内置；其余全部下沉为资源或由新机制替代。

---

## 2. 总体架构

```
                    ┌──────────────────────── easy-agent core ────────────────────────┐
  Clients / API ───▶│  RPC/API   │  Agent Runtime   │  Watcher   │  Sidetalk Manager   │
                    │            │  (turn engine)   │  Manager   │                     │
                    │            ▼                  ▼            ▼                     │
                    │  Inbox/Mailbox   Chain Store   Invocation Store   Plan/Report    │
                    │            ▲                                                  │
                    │            │  Resource Gateway (双向协议)                      │
                    └────────────┼──────────────────────────────────────────────────┘
                                 │  ResourceLink (bidi stream, e.g. connect-go / h2)
              ┌──────────────────┼────────────────────┬──────────────────────┐
              ▼                  ▼                    ▼                      ▼
       GitHub Resource     Workspace/FS Resource   Group/Agent Resource   Web/Media Resource
       (repo, tag, PR)     (file, exec, sandbox)   (群聊、Agent 间消息)    (search, model)
```

核心进程不再有「工具注册表」和 NATS 依赖。核心只保存：
- Agent 定义、在线状态、消息链、信箱；
- 资源清单缓存（由资源服务自描述）；
- 未完成的资源调用记录（invocation）；
- watcher、sidetalk、plan、report。

外部世界通过 **Resource Service** 接入；资源服务可以是由我们维护的，也可以是第三方实现。

---

## 3. 资源服务与双向协议（替代 tool call/tool result 与 NATS）

### 3.1 资源模型

- **Resource**：一个有状态的服务对象，例如 `github:repo/easydev-org/easy-agent`、`workspace:ws-123`、`group:g-456`、`agent:alice`。
- **Resource Type**：资源种类，声明它能做的事（接口/方法）、参数 JSON Schema、返回/事件语义、所需授权。
- **资源服务（Resource Service）**：托管一种或多种 Resource Type 的独立进程。它负责自己内部的一切：根据资源 id 维护会话/连接状态、冷启动、自动扩缩容、重试、限流、凭证、缓存。**核心不关心也不允许绕过它直接操作底层系统**。
- 资源可以被用户/Agent 用某种方法创建或绑定（比如打开一个 repo 资源），但**不需要**在 Agent 配置里预先注册或启用；Agent 每次通过 `resource(list)` 发现「对我当前可见的可用资源」，由授权策略决定可见性，而不是由静态配置决定启用。

### 3.2 协议定位

一套**直接的双向通信协议**（不是 NATS，不是 JSON-RPC over tool call）：

- 传输：资源服务主动向核心建立一条长连接，承载 `ResourceLink` 双向流（connect-go bidi stream / gRPC bidi `/h2`）。
- 一条连接上复用多个资源类型；支持多副本资源服务通过 `resource_service_id + epoch` 区分，核心做路由。
- 重连恢复：双方带 `resume_token` / 单调 `seq`，核心保留 inflight 事件游标；投递语义为 at-least-once + `call_id`/`event_id` 去重，副作用方法要求 `idempotency_key`。

### 3.3 协议消息（方向标注）

**Resource → Core**
- `Register`：资源服务身份、tenant、支持的 Resource Type 及接口声明（methods、参数/输出 schema、事件类型、能力标签）。
- `ManifestUpdated`：接口或配额变更（增量）。
- `Ack(call_id, accepted|rejected|duplicate)`：**调用已接收**，仅代表受理，不是结果。
- `Progress(call_id, ...)`：可选进度（写入 invocation 日志并作为通知推给 UI）。
- `Event(event_id, target_agent, payload)`：**资源主动发起的消息**（如“新 tag 发布”“PR 被评论”“任务完成”“资源状态变化”），可直接投递到某 Agent 的信箱。
- `Result(call_id, payload)`：调用完成/失败。惯例上以「消息」形式进入调用方 Agent 信箱，由消息触发下一轮。
- `SubscribeAck` / `SubscribeError`、`Heartbeat`、`Error`。

**Core → Resource**
- `Invoke(call_id, resource_type, resource_id, method, args, caller, idempotency_key, deadline)`：受理即返回，不等结果；核心侧立即结束本轮。
- `Cancel(call_id)`：取消尚未完成或不再需要的调用。
- `Tell(resource_type, resource_id, method, args)`：非 Agent 发起的控制/管理调用（如资源绑定、订阅管理；与 Invoke 共用通道但来源不同）。
- `Subscribe(agent_id, resource_type, filter)` / `Unsubscribe`：声明哪些资源事件应该推给该 Agent（通常由资源创建/调用关系隐式建立，也可显式订阅）。
- `Ping`、`Config/ManifestRequest`。

### 3.4 异步调用语义（没有 agent loop）

1. Agent 在本轮模型输出中发起 `invoke`（可一次多个）。
2. 核心为每个调用落库 `invocation{call_id, agent, resource, method, args, status=pending}`，把 `Invoke` 发给资源服务。
3. 资源服务回 `Ack`（或稍后回 `Result`）。核心**不继续调用模型**——本轮在提交调用后**立刻结束**（状态置为 `working → idle`，原因 `awaiting_resource`）。
4. 资源执行完，以 `Result(call_id, ...)`（或过程中主动 `Event`）作为**一条新消息**进入 Agent 信箱。
5. Agent 若 online：信箱新消息触发新一轮（新 turn），模型在上下文里看到该消息；若 offline：只堆积，不触发。
6. 超时/失败也以消息形式回来；核心不自动重试模型侧，资源服务按自身策略重试，重试结果用同一 `call_id` 幂等收口。

> 要点：模型侧的「调用工具 → 等结果 → 继续」循环被拆成**多次独立唤醒**，每次唤醒的唯一触发源是信箱中的消息。

### 3.5 把旧能力映射为资源

| 旧内置能力 | 新资源服务 |
|---|---|
| file-* / sandbox / 媒体存储 | `workspace` 资源（文件、命令、沙箱） |
| web-search / web-fetch / image/video/tts/model.* | `web` / `media` / `model` 资源 |
| github repo 操作 | `github` 资源（repo、branch、tag、PR、issue、CI；内部维护 session/冷启动/扩容/凭据） |
| group-*、spawn、Agent 间消息 | `groups` / `agents` 资源（目录、成员、fanout、策略、义务都在资源服务里） |
| history-* | 核心只暴露消息链读取能力给模型上下文；需要检索时也可作为 `history` 资源 |
| todo-write | 保留为内置 `todo`（get/set，整表替换） |
| Ask(askSession) | 由 **sidetalk** 取代 |

群聊与 Agent 间交互**完全是资源**：`group` 资源接收 `send` 等方法，内部决定向哪些 Agent 的信箱投递消息；不再有内置 `group-*` 工具和 group obligation 逻辑。

### 3.6 新服务继承旧仓库哪些代码

| 旧代码 | 处理 | 说明 |
|---|---|---|
| `llm/`（v4 客户端、重试、overflow 检测、消息/工具类型） | **照搬/小改** | 与资源模式无关，是纯 provider 客户端；只把 tool 定义类型留在模型层（原生工具用），去掉对旧 preset/extension 的耦合 |
| `store/db.go`、两阶段认领模式、方言处理、sqlite 单写者设置 | **照搬模式，重写 schema** | 旧的 sessions/groups/messages/mailbox 模型不复用；claim-column、无 `RETURNING`、`SetMaxOpenConns(1)` 等经验直接继承 |
| 消息链模型（`prev_id` 链、messages/parts、fork/undo/compaction checkpoint、消息 seq） | **照搬核心并适配** | sidetalk 的 fork、消息链持久化都靠它；表名/字段按新模型重建 |
| 上下文压缩 / token 统计 / 预算 / 取消 | **移植并重写 turn 适配** | 算法和阈值可复用；旧的 turn 入口要重写 |
| `server/` 的 connect-go 启动、YAML 配置、认证、健康检查、流式 RPC 框架 | **照搬脚手架** | 旧 RPC 方法、事件契约、session 字段全部不用；新 proto 是新契约 |
| `cmd/easyagent` 的配置加载、日志、优雅退出、Dockerfile/CI | **照搬** | 改名为 easy-agent |
| `proto/agent/v1` 与 `EVENTS.md` | **不复用** | 新协议重新设计；UI 事件可沿用命名习惯但不是兼容承诺 |
| `agent/turn.go` + `resolve.go` + `toolreg.go` + preset/preset config | **重写** | 同步 tool call 循环、工具预注册、allowlist 全部移除，换成 3 原生工具 + 异步终止语义 + 资源网关 |
| `bundled/` 全部 28 个工具与 manifest | **不复用** | 能力下沉为资源服务（见 3.5 映射表） |
| `agentbus/`、lease/mailbox over NATS、`bus/`、config KV | **不复用** | 换成 DB 信箱/原子认领 + Redis 通知 |
| `server/groups*.go`、`store/groups*.go`、group obligations、spawn | **不复用** | 变成 `groups` / `agents` 资源服务（见 3.8） |
| `server/ask.go`、`agent.AskOnce` | **不复用** | 由 sidetalk 取代 |
| 旧 `running/idle`、idlewatch、interruptwatch/resumewatch 的 NATS 部分 | **重写** | 状态改为 online/offline + idle/working；取消改为 DB epoch + 通知 |
| `store/` 的 sessions/messages 仓库及其测试、`agent/` 的旧测试 | **按新模型重写** | 消息链/压缩相关测试可在新表上复用用例 |

一句话：**照搬“与 agent 模式无关”的底座**（LLM 客户端、DB 方言与两阶段模式、消息链、压缩、RPC 脚手架、构建部署），**重写“agent 如何思考和干活”的部分**（turn、工具、调度、通信、状态、群组、休息问答）。

### 3.7 资源服务可以随意更新吗？API 变了怎么办

可以独立升级，但**不是「调一次报错、自动重查一次就静默继续」**。规则是「明确的版本与结构化错误 + 由 Agent 在新一轮里重新规划」，因为方法参数可能也变了，不能替模型猜。

**接口版本化**
- 每个资源服务声明 `interface_version` / `manifest_epoch`；每个方法带 `method_id` 和参数/结果 schema 的 `schema_hash`。
- `resource(list)` / `resource(get)` 返回这些版本和 schema（以及 `deprecated` 标记）。
- 兼容性纪律：**加字段/加方法/新增可选参数**可随时发布；**删改方法或参数语义**必须保留旧方法至少一个弃用窗口（标记 deprecated 并给迁移提示），或换新 `method_id`。这是资源服务的发布规范，核心的 `ManifestUpdated` + 版本校验用于发现违规变更。

**出错时的处理（异步也成立）**
1. Agent 发起 `resource(invoke, resource, method, args)`。
2. 若资源服务尚未受理，可同步 `Ack(rejected)` / `Reject`，带结构化错误码 `api_changed`（或 `unknown_method`/`invalid_args`）以及最新 manifest/schema。核心立刻刷新该资源清单缓存并更新 `resource_grants` 视图，**本轮不自动重试**，而是把一条 `system/resource_api_changed` 消息放进 Agent 信箱，下一轮上下文里包含新 schema 和“请重新查询/调整调用”。
3. 若已受理、执行中才发现变化，则以 `Result(error=api_changed, latest_schema)` 消息回来，同样进入信箱并触发新一轮。
4. 下一轮 Agent 用 `resource(get)` 看新接口、调整参数后重新 `invoke`；这就是「重查一次继续用」的自动化路径，但由模型在新 turn 里完成，不是核心偷偷重试。
5. **幂等**：每个 invoke 带 `idempotency_key`（核心生成并落库）。若因超时/重连重发同一调用，资源服务按 key 去重，避免「旧调用其实成功 + 新调用重复执行」。
6. `ManifestUpdated` 推送会被核心缓存；已授权的方法若被删除，核心在下一次 `list`/`invoke` 时按新清单裁剪，且记录审计。

资源服务自己的升级/重启/扩缩容对核心和 Agent 完全透明：核心只看到 `Ack/Result/Event` 和连接重连（`resume_token`），不需要感知它的内部实现。

### 3.8 Agent ↔ 资源服务的方法如何定义

分两层：**传输层固定**，**能力层由资源服务自描述**。

**A. 传输层（固定，protobuf / connect-go bidi）**
- 定义 `ResourceLink` 服务与消息信封：`Register/ManifestUpdated/Ack/Reject/Progress/Result/Event/Heartbeat`（Resource→Core）和 `Invoke/Cancel/Tell/Subscribe/Unsubscribe/Ping`（Core→Resource），每个消息带 `link_id`、`seq`、`correlation_id(call_id/event_id)`、`tenant`、`trace_id`。
- 核心侧做统一信封校验、去重、顺序与授权；资源服务用官方 Go SDK（或其它语言的等价 SDK）实现这些消息即可。

**B. 能力层（资源清单，运行时自描述）**
每个资源服务在 `Register` 里提交（JSON 也可，核心校验后缓存）：

```jsonc
{
  "service_id": "github-res",
  "interface_version": "1.4.0",
  "tenant": "t1",
  "resource_types": [{
    "type": "github.repo",
    "description": "...",
    "methods": [
      {
        "method_id": "create_pr",          // 稳定标识，type+method_id 全局唯一
        "description": "创建 PR",
        "params_schema": { "type": "object", "properties": { ... } },  // JSON Schema
        "result_schema": { ... },
        "effect": "write",                 // read | write | dangerous
        "idempotent": true,                // 重发是否安全（配合 idempotency_key）
        "async": true,
        "timeout_ms": 300000,
        "required_scope": "repo:write"     // 管理员授权时要匹配的 scope
      }
    ],
    "events": [{ "event_type": "tag_published", "payload_schema": { ... } }]
  }]
}
```

- **资源实例**：`resource_id` 由资源服务定义/维护（例如 `github.repo/easydev-org/easy-agent`）。核心只把它当不透明字符串；资源服务内部怎么映射会话/连接/冷启动/扩容与核心无关。
- **调用约定**：`method` 用 `(resource_type, method_id)` 寻址；`resource_id` 指明实例；`args` 必须通过 `params_schema` 校验（核心先校验再发，减少无效调用；资源侧也必须再校验）。
- **结果/事件**：`Result(call_id, ok, payload, error)`；`error` 用统一错误码枚举（`forbidden`、`withdrawn`、`not_found`、`invalid_args`、`api_changed`、`conflict`、`rate_limited`、`unavailable`、`internal`、`timeout`）加 `details`（`api_changed` 时带最新 schema）。
- **面向 Agent 的呈现**：系统提示只注入 `resource` 工具；`resource(list)`/`resource(get)` 的输出就是上述方法的浓缩描述（方法名、说明、参数 schema、effect）。**不要**把所有资源预注册成模型工具。
- **契约测试**：仓库提供 `resources/conformance`（Go SDK + 校验器）验证一个资源服务的 Register 清单合法、Invoke→Ack→Result/Event 语义、幂等、错误码与重连恢复。

### 3.9 群组（group）能力作为资源服务

**完全可以，而且推荐这样切。** `groups` 资源服务（以及可选的 `agents` 资源服务）托管群聊：

- **资源类型**：`group`（实例 id = group_id）。方法如：`create`、`list`（当前 Agent 可见/所属）、`members`、`send`、`history`、`join/leave`、`set_coordinator`（管理员 scope）、`set_profile` 等。
- **群的服务内部职责**：群目录与成员关系、角色/coordinator、群消息记录/转录、fanout 规则、回复义务（obligation）、可见性策略——全部属于资源服务，核心不再有 `server/groups*.go`、`store/groups*.go`。
- **向成员 Agent 投递**：`group.send` 由资源服务内部决定收件人，然后通过 `ResourceLink` 的 `Event`（`target_agents: [...]`, `event_type: "group.message"`）发给核心；核心校验这些 Agent 对该群/授权后写入各自 `agent_inbox` 并 notify。群内新消息因此就是普通的信箱消息，触发方式与资源结果完全一致。
- **Agent 间直聊**：同样可作为 `agent` 资源（`send` 方法）或统一走 `groups`；不再有内置 `spawn`、`group-send` 工具。
- **管理员控制**：群资源实例可被管理员随时分发给 Agent/撤回（加入 `resource_grants`）；创建群、移出成员等管理操作走管理员 API 或带对应 scope 的调用；撤回后 `resource(list)` 里该群消失、`invoke` 被核心拒绝。
- **与 sidetalk/watcher 的关系**：watcher 产生的触发消息、sidetalk 报告、群消息在信箱里用不同的 `source` 区分，Agent 侧处理逻辑一致。

---

### 3.10 资源服务的分层权限模型（平台授权 × 资源侧角色）

是的。资源服务不是「一授权就全开」，至少存在**两层、互相独立**的权限，核心必须都能表达，但**不替资源服务裁决资源内部的角色**。

**第一层：平台侧（核心管理员可控）**
- 管理员把「哪些资源类型/实例、哪些方法或 scope、给哪些 Agent/群组/租户、TTL 多久」分发给 Agent，即 `resource_grants`。
- 这一层回答「这个 Agent 能不能向这个资源发这类请求」，随时可分发/撤回，撤回即核心拒绝。
- scope 由资源清单声明（例如 `repo:read`、`repo:write`、`repo:admin`），管理员授权时选择 scope 子集，不要求与资源内部角色一一对应。

**第二层：资源侧（资源服务自己的 RBAC / 权限体系）**
- 资源服务掌握真实对象与真实账号（例如 GitHub App 安装到某 org、某个 bot/user 对 repo 的实际 collaborator 权限）。这些不会、也不应该复制进核心。
- 资源服务自己在「资源实例」上定义角色/权限（如 `reader`/`developer`/`maintainer`/`admin`），并把「当前调用者对该实例的角色 + 允许的 scope/方法」体现在清单/实例描述中：
  - 方法上声明 `required_role` / `required_scope`（资源侧语义）；
  - `resource(list/get)` 返回每个资源对**当前 Agent 身份**的 `role`、`granted_scopes`、`methods_allowed`（或方法标注 `allowed: true/false + reason`）。
- 调用到达资源服务后，它按自身角色再校验一次；不足返回 `forbidden`（带 `required_role`/`required_scope`），核心原样呈现给 Agent，不替它提权，也不把角色缓存成权威事实。

**两层的关系：AND**
- 一个 `invoke` 通过 = 核心平台授权（grant scope 覆盖方法所需 scope/role）**且**资源侧角色允许。任何一层拒绝都是 `forbidden`（错误码可区分 `denied_by_platform` / `denied_by_resource`）。
- 平台管理员可以把「给某 Agent 授权到 repo:write」这件事做掉，但如果该 Agent 在 GitHub 侧只是 reader，资源服务仍会拒绝——这是正确行为：管理员授权不等于资源侧身份有权限；管理员若想改变资源侧角色，走资源服务自己的管理接口/管理员 API，而不是改核心。
- 反之，资源侧是 maintainer，但平台没给该 Agent 分发这个 repo 资源 → 核心在 `list` 时就看不到它，`invoke` 直接被核心拒绝（不发给资源服务）。

**权限的发现与变更**
- `resource(list)` 展示每个资源的「平台侧已授权 scope」+「资源侧当前角色」+「因此可调用的方法」。
- 资源侧角色变化（被降权/升权）由资源服务通过 `Event(event_type="role_changed", resource_id, agent_id, new_role)` 或 `ManifestUpdated` 通知核心；核心更新缓存并写一条消息进该 Agent 信箱，下一轮它就能看到能力变化。
- 管理员改平台授权（分发/撤回）走核心 API，立即生效，并以 `authz_changed` 通知 UI/相关 Agent。
- 两层变更全部进 `authz_audit`。

**模型层的呈现**
- `resource(list/get)` 返回精简的 `role`、`allowed_methods`（或每个方法的 `allowed/denied_reason`），让模型知道「现在能做什么、为什么不能做」。
- 不足时模型可 `resource(request)` 申请更高级别的平台 scope；若要提升资源侧角色，则需要管理员在资源服务侧操作（或调用资源服务声明的管理方法，且需要平台侧 admin scope）。申请结果同样以消息回来。

### 3.11 旧版 NATS 协议与「工具注册/YAML 声明」的替代对照

旧版 NATS 承担及对应替代：

| 旧 NATS 用途 | 旧实现（代码位置） | 新版替代 |
|---|---|---|
| 工具服务器向 NATS 注册、被发现 | extension 声明 manifest，`agentbus` 发现并把工具→extension 归属记下来；`tool.call.<extId>.<name>` 调用 | **资源服务主动 `Register`** 提交 `Manifest`（JSON，含 `resource_types`、`methods`、`params_schema`、`effect`、`scope`）；不再有中心 topic 与 `tool.call.*`；调用走 `Invoke/Ack/Result` |
| 工具服务器用 YAML 声明工具 | `bundled/manifest.yaml` 的 `tools:` 列表（28 个工具）+ 配置/权限声明 | **运行时自描述 manifest**：资源服务在 `Register`/`ManifestUpdated` 中提交方法清单与 JSON Schema；不再用 YAML 文件、不再需要把每个工具写进核心配置启用。清单缓存到 `resource_services`，Agent 通过 `resource(list/get)` 按需发现 |
| 扩展配置/preset 启用 | preset + `RequiredConfig` + config KV + allowlist | 管理员 `resource_grants`（资源/方法/scope/TTL，可撤回）实时裁决；资源服务自己的配置和凭据留在资源服务内部，核心不存也不问 |
| session lease | NATS KV CAS（`abc-session-state`） | Redis `SET NX PX` 租约 + Lua 续租/释放（强制 Redis，无回退） |
| mailbox durable consumer / 唤醒 | JetStream durable consumer + wake 主题 + DB 消息 | Redis Streams `stream:inbox:<agent>` + 消费组 + `XAUTOCLAIM` 兜底；`PUBLISH agent:wake` 仅做低延迟提示 |
| 事件流（WatchSession/WatchSessions） | JetStream 有序消费者、按 stream seq 回放 | core 自己的事件存储（每 agent 单调 `seq`）+ SSE `Last-Event-ID` 回放；Redis pub/sub 仅做跨副本实时扇出 |
| 群聊/Agent 间消息 | `group-*`、`spawn` 内置工具 + NATS 频道 | 独立的 `groups` / `agents` 资源服务，经 `ResourceLink` 的 `Event` 投递，核心无内置群聊逻辑 |
| 跨副本中断/取消 | NATS wake 主题 + 订阅 | Redis 通知 + Redis/存储侧 token 校验取消（租约被抢占/续租失败即取消） |
| 扩展进程存活/发现 | NATS KV presence/TTL | 资源服务连接心跳（ResourceLink heartbeat）+ 过期清理；不靠 NATS |
| NATS 认证/租户隔离 | NATS 账号/主题前缀 | 租户在 core ResourceLink 鉴权层 + 授权表；资源服务不接触 agent DB |

**关于「必须用 YAML」的问题**：新版不需要 YAML 工具声明，也不需要工具预注册。资源服务只需实现 `ResourceLink` 并在 `Register` 时提交一份自描述的 JSON manifest（方法名、参数/结果 JSON Schema、effect、required_scope、事件类型）。这份 manifest 就是「注册」，但它是运行时自描述的、只读的、可按版本增量推送（`ManifestUpdated`），而不是启动前写死在核心仓库里的配置文件。核心代码里不再有 `manifest.yaml`，也不再有 28 个内置 handler。

### 3.12 对象存储/文件（file id）作为平台基本能力，以及 GitHub repo 资源服务

**结论：把「文件/对象存储 + file_id」作为平台原生能力，不经过 resource server 即可使用**；但**不是给模型多一个原生工具**——它体现在上下文的附件/file_id 引用、`report` 的附件、resource 调用参数里的 file_id，以及可选的一个同步只读 `resource(action=file|blob)` 子能力；资源服务用同一个 file_id 读写 artifact。模型的原生工具仍只有 `todo`、`report`、`resource`、`invoke`、`image_read`、`ask`。

#### 3.12.1 平台文件能力：本地文件系统 + 反向代理式 —— 不引入 S3

**结论：去掉 S3 兼容对象存储，平台文件能力改成「本地文件系统目录 + 一个薄 HTTP 反向代理（nginx 式）」。** 部署简单很多：没有 S3 endpoint / bucket / 云凭据 / 分片上传协议；核心只存元数据与相对路径，文件字节直接落在共享盘上，切片/流式/范围读取由反代负责。

**形态**
```
核心 DB: files(id, tenant, name, media_type, size, sha256, rel_path, created_by, created_at, deleted_at)
本地盘:  /data/files/<tenant>/<shard>/<sha256 前两位>/<sha256>.<ext>   (或 <tenant>/<yyyy>/<mm>/<file_id>)
反代:    file-gateway (Go 写的薄代理 / 或直接 nginx)
         /files/<code>          ->  公共静态文件服务（alias 到 /data/files），range + cache + 上传落盘，无鉴权
```
- **内容寻址（推荐）**：按 `sha256` 存（`/data/files/<tenant>/<aa>/<bb>/<sha256>`），天然去重、幂等、可校验；元数据表通过 `file_id → rel_path` 映射，反代只按内部重定向后的路径服务字节。若需要保留原始文件名，元数据里存 `name`，盘上路径用 sha。
- **写入**：`PUT /v1/files`（core 或反代收流）→ 流式写临时文件并算 sha256 → 原子 rename 到内容路径 → 写元数据。支持断点/分块可选，但不是必须（不是 S3 multipart）。
- **读取**：`GET /v1/files/{id}`（元数据）、`GET /files/{code}`（反代直接返回字节；支持 `Range`/`ETag`/`If-None-Match`，大文件流式不占内存）。
- **全公共、无鉴权（决策）**：文件服务不再校验授权/租户/调用者——**知道 file code 就能上传（覆盖/新版本）与下载**。因此 code 必须不可猜测（随机 UUID/128-bit，禁止自增或可枚举）；不暴露目录列表（`/files/` 不列目录，关闭 `autoindex`），文件名只做展示，落盘用内容寻址或随机 code。
- **安全边界**：file code 即 capability（bearer secret）；泄露等于可读可写该文件。已知风险：拿到 code 的任意进程/资源服务/agent 都能下载或覆盖——这是明确接受的取舍；需要私密性的内容不要进公共文件服务（或以后另加私有模式，不属本期）。

**为什么这样更简单**
- 不需要部署/维护 S3 兼容服务（MinIO/Ceph/garage），不需要 AWS SDK、bucket 生命周期、CORS、presigned 签名算法；
- 文件写入/读取都在本机盘或共享卷（NFS/块盘），配合本地页缓存反而更快；
- 旧版已把 `blob` 抽象成接口，现在只需要把实现换成 `Localfs` 即可，调用方（file_id API、资源服务的 artifact 接口）不变。

**file_id 与核心用法不变**
- 元数据表与 `file_id` API 保持：`PUT /v1/files` 返回 `file_id`；`GET /v1/files/{id}`、`GET /v1/files/{id}/content`、`DELETE`、`POST /v1/files/{id}/copy`；inbox/结果/`report` 用 `attachments: [{file_id,...}]`；模型通过 `resource(action=file, op=read|stat|list)` 同步只读访问；资源服务传 `file_id` + 短期下载凭证，不直接拿盘。
- **单机/多副本注意**：本地盘只在单副本时天然可用；多副本需要共享卷（NFS/cephfs/PVC RWX）且内容寻址避免写冲突，或按 tenant 做 affinity。共享卷不安全时可用「每副本本地盘 + 按需拉取/对象存储」作为以后选项，但默认走本地盘。
- **高可用/备份**：文件目录需要做卷快照/备份；DB 里只有元数据，丢了盘等于丢文件，因此备份策略和 DB 一样重要。
- **Redis 中的大 payload**：不需要落盘——payload 直接放 Redis（上限内），消费即删；超过上限的大内容走平台 `file_id` 引用，不在消息里搬字节。

**反代实现 (nginx) 的推荐配置（示意）**
```nginx
location /files/ {
  internal;                 # 只有经过 auth 子请求 / 内部重定向才可访问
  alias /data/files/;
  add_header Cache-Control "public, max-age=31536000, immutable";
}
# 公共文件服务：无鉴权，file code 即 capability；不列目录
```
如果用 Go 写反代：校验 token → 打开 `/data/files/...` → `http.ServeContent`（自带 Range/ETag/Last-Modified）→ 大文件 `io.Copy` 流式；再挂一层 `gzip` 可选。不用为了它引入对象存储。

**反代选型：nginx 还是 Caddy / Apache**

- **推荐 nginx（生产默认）**：`X-Accel-Redirect` 内部重定向模式最成熟（网关鉴权后把 `X-Accel-Redirect: /files/...` 交给 nginx，内部 location 对外不可达）；`sendfile on` / `aio` / `http.ServeContent` 级 Range 支持；`proxy_cache`、限速、`mp4` 伪流媒体模块、连接与内存开销都很稳；运维资料最多。
- **Caddy（轻量/单机首选备选）**：单二进制、自动 HTTPS、配置极简；`file_server` 原生支持 `Range` / `ETag` / 流式，但 **没有 `X-Accel-Redirect` 等价物**——鉴权要用 `forward_auth` 后 `rewrite`，或用一个 Go 网关在反代前做校验。适合单机/开发/小规模；大规模静态分发和复杂鉴权仍建议 nginx。
- **Apache（不推荐新部署）**：`mod_xsendfile` 也能做内部重定向，Range 也支持，但配置重、并发模型效率不如 nginx、生态在收缩；只有既有 Apache 运维环境才考虑。

**视频流式传输**

- 本地文件 + HTTP 反代**支持视频流式**，能力对应 S3 GET 的 Range：`Accept-Ranges: bytes`、`Range: bytes=start-end` → `206 Partial Content`、`Content-Range`、`ETag`/`Last-Modified`、`HEAD`、`If-Range`。播放器拖动进度就是发 Range 请求；HLS/DASH 的分片文件也是普通静态文件。nginx 的 `sendfile/aio + tcp_nopush` 和 Caddy `file_server` 都能流式发送大文件，不把整个文件读进内存。
- 如果客户端要的是 **S3 协议本身**（`?X-Amz-Signature=...` 预签名 URL、`PutObject` 等），本地盘反代不兼容；这时要么在反代处另写一层 S3 协议适配（一般用 MinIO/garage，不是 nginx/Caddy 的能力），本方案直接是「普通 HTTP GET `/files/{code}`（支持 Range）」——file code 即 capability，无签名无鉴权，满足视频拖动/流式下载。
- 可选：nginx `ngx_http_mp4_module`（`mp4` 指令）可对 moov 在文件尾的 MP4 做伪流优化，但现代播放器用 Range 已足够，非必须。
- 上传/下载直接走 `file-gateway`（无鉴权）：反代 `X-Accel-Redirect`（nginx）或 Go 反代 `http.ServeContent`（Caddy 方案）；`Range`/`ETag`/缓存头要透传。

**资源服务共用文件能力（上传 → file code → 下载）**

是的，所有资源服务共用同一套平台文件系统能力，不各自造轮子。典型如 workspace：在 VM 内生成文件 → 上传到平台文件系统拿 `file_id/code` → 别的 agent、群聊或资源服务凭 code 下载。

- **统一 API（blob/file service，反代前端）**
  - `POST /v1/files`（multipart/流式上传；可指定 `name`、`media_type`、`tenant`）→ 返回 `{file_id, code, size, sha256, media_type}`；内容寻址落 `/data/files/<tenant>/<aa>/<bb>/<sha256>`，元数据写 `files` 表。
  - `GET /v1/files/{code}` → 元数据；`GET /files/{code}` → 字节流，支持 `Range`/`ETag`，无鉴权；`DELETE /v1/files/{code}`。
  - `file code` 就是 `file_id`，不透明字符串（旧版 `file:<code>` / `FileRef.code` 的概念保留；对话/消息里仍以 `file:<code>` 或 `file_id` 引用）。
- **禁止访问 DB，只能走 API**（硬约束）
  - 资源服务没有 agent DB 凭据、不能直连数据库，只能调用公开文件 API（HTTP）上传/下载；file code 就是凭证，**没有鉴权、不需要 service token/scope**。调用 core 的其他接口同样只走 core API/ResourceLink。

  - 大文件不经 Redis/消息：消息和 tool 结果里只放 `file:<code>` 引用。
- **workspace 上的具体操作**
  - **上传**：workspace 资源服务提供方法（如 `upload_file(path, name?)` 或 `exec` 后让资源服务把文件传上去）：VM 内读文件字节（`guestd read_file` 或流式）→ 资源服务调用 `POST /v1/files` → 得到 `file:<code>` 写回结果 payload；VM 内文件可保留或删除。
  - **下载**：`download_file(file_code, path)`：资源服务直接 `GET /files/<code>`（无鉴权）→ 流式经 guestd `write_file` 落到 VM 内路径（也支持直接返回本地路径/做 `exec` 管道）；不把大字节塞进消息。
  - **列出/挂载**：可选 `list_files`（按资源关联的 file code 列表）或「挂载 code 到某路径」；不要求文件系统级共享，按 code 搬运即可。
  - 文件关联记录：`files` 表可带 `owner_resource_type/resource_id`（或单独 `resource_files` 关联表）以便按资源查/清理；文件本身公开，不看授权。
- **通用性（对任何资源服务都成立）**
  - github 的 `publish_artifact` 接收 `file_id`（或资源服务自己上传）；`download_artifact` 返回 `file_id`。
  - web/media 等资源生成的文件（图片、视频、tts）同样上传成 `file_id` 放进结果。
  - agent 上下文、`report`、群聊消息都只携带 `file:<code>` 引用。
  - 与旧版对比：旧版 `IngestFile`（`server/files.go`：UUID/指定 code、sha256 去重、`agent_files` 表 + blob 存储）被保留并统一成平台服务 `/v1/files`；旧版 `file-read`/`file-info` 工具由 `resource(action=file, op=read|stat)` 或资源服务的下载方法承担；`file:<code>` 引用格式沿用。

#### 3.12.2 github repo 资源服务

`github` 资源服务托管资源类型 `github.repo`（实例 id 形如 `github.repo/easydev-org/easy-agent`），内部维护 GitHub App/安装/凭据/session；核对和发布都走它，核心不直接碰 GitHub。

**两层权限落地**
- 平台侧：管理员把某 repo 资源以 scope 分发给 Agent（`resource_grants`，如 `repo:read`、`repo:write`、`repo:admin`、`artifact:read`、`artifact:publish`，可带 TTL/随时撤回）。
- 资源侧：资源服务对每个调用者返回并校验其在该 repo 上的角色（`maintainer` / `developer`），角色决定方法可用性：

| 方法（节选） | developer（非受保护资源） | maintainer（全部资源） |
|---|---|---|
| `get_repo` / `list_branches` / `list_issues` / `list_prs` / `read_file` | ✅ | ✅ |
| `create_branch` / `commit_files`（普通分支） | ✅ | ✅ |
| `create_pr` / `comment` / `review` / `merge_pr`（普通 PR） | ✅（非受保护，如不允许直推受保护分支） | ✅ |
| 受保护分支直推、改保护规则、改 repo 设置、删除 repo、管理 collaborator、改 webhook/secret、`release publish`（受保护环境） | ❌ `forbidden(denied_by_resource)` | ✅ |
| `list_artifacts` / `download_artifact`（通过存储系统） | ✅（只读已发布 artifact，按 scope） | ✅ |
| `publish_artifact`（发布/覆盖/撤回 release 资产，存储系统） | 仅允许非受保护/预发布通道（如 dev tag / snapshot） | ✅ 全部通道 |

- 角色在 `resource(list/get)` 输出里带 `role` 与每个方法的 `allowed/denied_reason`；调用时资源服务二次校验，`forbidden` 错误带 `required_role`。
- 受保护资源由资源服务配置（分支保护规则、受保护 tag/环境、artifact 通道策略）——策略在资源服务内部，但核心管理员也可以在平台侧限制某个 Agent 最多只拿到 `developer` 的 scope。
- `ManifestUpdated`/`Event(role_changed)` 可在角色变化时通知核心并投递消息给相关 Agent。

**artifact（存储系统）**
- 资源服务通过 `artifact:read`/`artifact:publish` scope 暴露 `list_artifacts`、`download_artifact`（返回 `file_id` 或流）、`publish_artifact`（输入 `file_id` 或字节、名称、版本、通道、是否私有）；底层用平台本地文件系统 + 反代（3.12.1）或自己的存储（可后接 easyblobs 作为 OCI/包 registry；初版用本地文件系统即可）。
- 发布/下载走 file_id，不在消息里搬大字节；权限由两层 AND 决定：平台是否授权 `artifact:*` + 资源侧角色是否允许对应通道。

**方法示例（manifest 节选）**

```jsonc
{ "service_id": "github-res", "interface_version": "1.0.0",
  "resource_types": [{ "type": "github.repo",
    "methods": [
      { "method_id": "commit_files", "effect": "write", "required_scope": "repo:write",
        "required_role": "developer",
        "params_schema": { "type": "object", "properties": {
          "branch": {"type": "string"}, "message": {"type": "string"},
          "files": {"type": "array", "items": {"type": "object", "properties": {
            "path": {"type": "string"}, "file_id": {"type": "string"}}}}
        }, "required": ["branch", "message", "files"] } },
      { "method_id": "publish_artifact", "effect": "write", "required_scope": "artifact:publish",
        "required_role": "developer", // 受保护通道由 required_role=maintainer 的方法或内部策略再判
        "params_schema": { "type": "object", "properties": {
          "channel": {"type": "string", "enum": ["snapshot", "dev", "release"]},
          "tag": {"type": "string"}, "file_id": {"type": "string"}
        }, "required": ["channel", "file_id"] } },
      { "method_id": "set_branch_protection", "effect": "dangerous", "required_scope": "repo:admin",
        "required_role": "maintainer", "params_schema": { ... } }
    ] }] }
```

### 3.13 资源服务开发 SDK（Go）：该提供哪些能力

目标：让写一个资源服务 = 定义资源类型/方法 + 写 handler + 调用 SDK；协议、连接、重试、幂等、回调、鉴权、上传下载、测试全部由 SDK 承担。SDK 包名如 `resourcesdk`（`github.com/easydev-org/easy-agent/resourcesdk`），依赖只带一个二进制。

**1. 协议与连接（ResourceLink 客户端）**
- 封装 `ResourceLink` 双向流：连接 core、注册（`Register` 带 manifest）、断线重连（指数退避 + `resume_token`/`seq` 续传）、心跳（定时发 heartbeat，核心按过期剔除）。
- 收发信封：`Invoke`（core→res）、`Ack/Reject`、`Progress`、`Result`、`Event`、`ManifestUpdated`、`Cancel`、`Tell`、`Subscribe/Unsubscribe`、`Ping`；SDK 负责去重（call_id/event_id）、并发分发、优雅关闭（drain in-flight）。
- 自动处理 `ManifestUpdated`（可注册回调通知业务方）和 `Cancel`（取消对应 ctx）。
- 支持"嵌入式"入口：SDK 可直接 `sdk.ServeInProcess(handler)` 或挂到同一个 Go 进程的 mux 上（开发阶段），不必单独跑资源服务进程；同一份 handler 代码既可外置也可嵌入。

**2. 资源与方法的声明 + 参数校验**
- 声明式 API：`sdk.New()` → `r.Resource("github.repo", "desc")` → `r.Method("create_pr", ...)`，自动生成 manifest JSON（方法名、说明、`params_schema`/`result_schema`、`effect`、`idempotent`、`required_role`、`required_scope`、`timeout`、`async`、event schema、`interface_version`）。
- 参数校验器：按 JSON Schema 校验入参（先 core 校验，资源侧 SDK 再校验）；结构体绑定（`json.Unmarshal` + required/type/range 检查）；统一错误返回（`apierror` 构造 `forbidden/withdrawn/not_found/invalid_args/api_changed/...`）。
- 版本与兼容：`InterfaceVersion`、方法 `deprecated`、`api_changed` 时附带最新 schema；SDK 提供 schema hash/变更对比辅助。

**3. Handler 与执行模型**
- 方法注册：`r.Handle("method_id", func(ctx, Args) (Result, error))`；支持同步返回与异步任务（先 `Ack` 后 `Progress*` + `Result`；SDK 管理任务生命周期/取消/超时）。
- 中间件链：日志、trace_id、panic 恢复、超时、度量、请求限流。
- 幂等：SDK 自动按 `idempotency_key` 去重（默认内存 LRU + 可选 Redis/NATS KV/DB 持久实现）；重复调用返回同一结果。
- 调度与并发：每资源实例的并发控制、全局信号量、超时启动的 goroutine、优雅停止。
- 角色/权限辅助：`ctx.Caller`（agentID、tenant）、`r.Allow(role, method)` 表、`role_changed` 事件发送；但**资源侧 RBAC 由资源服务自己实现**，SDK 只给工具。

**4. 主动发事件 / 向 Agent 发消息**
- `sdk.NotifyEvent(ctx, resourceType, resourceID, eventType, payload, targetAgents...)` → 走 `Event`；用于 tag 推送、群消息、任务状态变化。
- `sdk.SendToAgent(ctx, agentID, body)`/`sdk.NotifyResourceChanged` 的封装（内部仍是 Event target_agents）；支持按订阅/授权筛选由 core 做最终授权。
- 定期/条件触发事件的辅助（ticker、watch 回调）。

**5. 平台文件系统（共用能力，公开无鉴权）**
- 内建 HTTP client 封装：`sdk.Files.Upload(ctx, name, mediaType, io.Reader) (fileCode, size, sha256, error)`（multipart/流式，支持大文件）、`Download(ctx, code) (io.ReadCloser, meta)`、`Stat`、`Delete`。
- 帮助方法：上传本地路径 `UploadPath`、下载到 `io.Writer`/本地路径、从 `file:<code>` 解析 code，生成引用字符串。
- 可配置 base URL（默认 core/files 地址）；不需要 token/scope（公共文件服务）。

**6. 访问 core API 的轻客户端（资源服务禁止直接访问 DB）**
- 仅限 API：如需要读取/回写与 core 相关的信息，用 SDK 的 core client（例如注册 manifest 的 HTTP 端点、`POST /internal/resource/messages` 回调版、ResourceLink）。SDK 不提供也不允许 DB 连接。
- 方便测试/嵌入的 `sdk.CoreClient` 接口抽象。

**7. 生命周期与运行时**
- `sdk.Run(ctx, opts)`：启动（连接 core、注册、心跳、优雅退出）、`sdk.RunEmbedded(...)`（开发用，带内嵌 core/NATS 选项）。
- 配置结构（core URL、service id、token 若需要、文件服务 URL、日志、并发、重试策略）从 YAML/环境变量/flag 加载（SDK 提供简单 helper，不强制 YAML）。
- 结构化日志（`log/slog`）、健康检查端点 `GET /healthz`（若暴露 HTTP）。

**8. 测试与调试**
- `resourcesdk/rsdktest`：内存版 core 模拟器——记录收到的 `Invoke`，支持注入 `Result/Event`，断言注册的 manifest/方法调用；本地端到端测试（包括 `Cancel`、`api_changed`、重复 call_id 幂等）。
- Contract/conformance 测试：跑一个资源服务实现，验证 manifest 合法、Invoke→Ack→Result、事件、重连恢复、schema 校验。
- 调试 CLI/HTTP：本地 mock core、`--print-manifest` 导出 manifest、`--list-methods`。

**9. 不应放进 SDK 的东西**
- agent DB 访问、工具预注册/核心配置、agent 侧调度/租约、模型调用、群聊/agent 编排逻辑（群聊本身作为资源服务实现，用它自己的业务，不在通用 SDK 里硬编码）。
- 业务领域模型（github/easyblobs 客户端等）——SDK 只给通用能力，业务客户端由各资源服务自己实现。

### 3.14 修正：双向流是什么？资源服务只与 NATS + 文件服务交互

**先把“双向流”说清楚**：它不是资源服务与 agent 之间的连接。它是一个**在 core 与资源服务之间**的长连接（gRPC/connect-go bidi 或 WebSocket 等），同一条 TCP/HTTP2 流上双方都能随时发消息（不是请求-响应一问一答）：core 往下发 `Invoke/Cancel/Tell/Subscribe`，资源服务往上报 `Register/Ack/Progress/Result/Event`。它替代的是“由 core 反向调资源服务”的需要。

**但更符合我们架构的结论是：连这也可以不要——资源服务只与 NATS（JetStream）和公开文件服务交互，永不直接与 agent 或 core 进程相连。**

```
            ┌──────────── agent core（唯一编排者）────────────┐
            │  NATS client: publish Invoke / subscribe Result, Event │
            │  文件 API client（公开、无鉴权）                     │
            └───────▲───────────────────────────────┬───────────┘
                    │ NATS (JetStream streams + KV)  │ HTTP
              ┌─────┴─────────┐               ┌─────▼──────┐
              │ resource svc  │──── HTTP ────▶│ file svc   │
              │ (只连 NATS+文件)│               │ (公开)      │
              └───────────────┘               └────────────┘
```

- **NATS 承担全部消息**：资源服务订阅自己 service 的调用主题（如 `agent.res.<service_id>.invoke` 或按 service 的 JetStream stream），收到 `Invoke{call_id, resource_type, resource_id, method, args, caller, idempotency_key}` 后执行，发 `Ack/Progress` 可选、完成后发 `Result{call_id, ok, payload, error}`；主动事件发 `Event{resource_type, resource_id, event_type, payload, target_agents}`；manifest 在启动时 publish 到 `agent.res.<service_id>.manifest`（或 KV）。core 订阅这些主题，按 call_id 关联回 invocation，写入 agent 信箱（Streams 或 DB 摘要），再唤醒 agent。
- **资源服务不直连 core HTTP、不直连 agent、不碰 agent DB、不持有任何 agent 地址**：它只知道自己 service_id 和 NATS 连接串、文件服务 URL。所有授权（`resource_grants`）、路由（哪个 agent 调了什么）、投递（结果进谁信箱）都由 core 在 NATS 消息收/发时裁决；资源服务发的 Event 由 core 校验目标 Agent 权限后再投递。
- **订阅/寻址**：资源不需要“每 agent 一条连接”；一个资源服务一个 NATS 连接即可，多副本用 queue group（JetStream durable consumer / core NATS queue subscription）分摊调用，`call_id` 幂等保证重复投递安全。
- **为什么比直连双向流更好**：
  - 资源服务和 core **完全解耦**、可独立重启/扩缩容；core 不知道资源服务地址，资源服务也不知道 core 地址（只要 NATS 端口）。
  - 没有“双向流生命周期/重连/half-open/backpressure”协议状态机要维护；NATS 客户端库已处理重连、缓冲、ack。
  - 资源服务天然多副本：JetStream durable consumer + `call_id` 幂等；`Subscribe`/路由策略都在 core。
  - 服务发现用 NATS 主题/KV，不用注册表；manifest 变更 publish 即可。
  - 之前担心的“NATS 复杂”局限于旧版把工具注册/发现/配置/群聊/事件全塞进 NATS 且绑死 easybus-sdk；这里 NATS 只当消息总线（调用主题 + 结果主题 + 事件主题 + manifest 主题），职责单一。
- **文件服务**：资源服务唯一另一个外部依赖，走公开 HTTP API（上传→file code、下载）；无鉴权、file code 即凭证。
- **NATS 主题约定（草案）**：
  - `agent.res.<sid>.manifest`（core 订阅，资源启动/更新时 publish；或 JetStream KV `res-manifest.<sid>`）
  - `agent.res.<sid>.invoke`（资源订阅，core publish；payload 带 call_id 等）
  - `agent.res.<sid>.ack` / `.progress`（资源 publish，core 订阅；progress 可选）
  - `agent.res.<sid>.result`（资源 publish，core 订阅；带 call_id，失败带 error）
  - `agent.res.<sid>.event`（资源 publish，core 订阅；带 target_agents/event_type/payload）
  - `agent.res.<sid>.cancel`（core publish，资源订阅；可选）
  - 多副本资源用 JetStream durable consumer（一个 service 一个 stream，durable consumer 名字 `svc_<sid>`），`call_id` 幂等；invoke/result 用 JetStream 持久（不因资源瞬时离线丢调用），event/manifest 可用 core NATS 或 JetStream 小 stream。
- **SDK 相应变化**：不再需要“ResourceLink 双向流客户端”，改为 NATS 消息适配器（订阅 invoke/cancel、发布 ack/progress/result/event/manifest）+ 可选的 HTTP 文件客户端 + 嵌入式 mode（core 仍在同进程时共用同一个 NATS）。`resource` 协议信封保持 proto/JSON 结构不变。

**一句话**：双向流只是“让 core 和资源服务互相发消息”的管道；既然 NATS 已经是我们强制的消息系统，就**直接用 NATS 做这条管道**，资源服务只与 NATS（和公开文件服务）交互，永不直接连 agent/core。这比自建双向流更简单、更解耦，也天然多副本。

### 3.15 资源侧按 agent id 的鉴权：由谁启动、SDK 做什么

**两层各管各的，SDK 不“启动鉴权”，也不替资源服务决定角色；它只提供挂载点和一个默认的角色存储实现。**

**第一层：平台侧（core 决定“这个 agent 能不能调这个资源”）**
- 在 `Invoke` 发到 NATS 前，core 用自己的 `resource_grants` 校验（agent_id × resource_type × resource_id × method × scope × TTL）。不通过就直接拒绝，**`Invoke` 根本不会到达资源服务**；资源服务看不到被拒绝的调用。
- 所以资源服务收到的 `Invoke` 一定携带 `caller_agent_id`（和 tenant），且平台已放行；但平台放行只说明“允许调用这类方法”，不代表资源内部的角色够。

**第二层：资源侧 RBAC（资源服务决定“这个 agent 在这个资源实例上是什么角色”）**
- 角色属于资源服务自己的领域数据（例如 GitHub repo 的 collaborator/maintainer、群里成员是 admin/member、workspace owner）。核心不复制这些，SDK 也不该把角色逻辑写死。
- SDK 提供：
  1. **`ctx.Caller`**：`Invoke` 必然带 `caller_agent`（agent id + tenant + 可选身份/元数据），handler 可直接读；
  2. **角色解析接口**：`sdk.RoleResolver` / `r.Roles(fn)`，handler 调用前 SDK 解析 `(resource_type, resource_id, agent_id) -> role`（默认**拒绝**，未配置即无权限）；
  3. **默认实现**（可选）：`sdk.RoleStore`（内置一个小存储：内存 / SQLite / KV），提供 `Grant(agent, resource, role)`、`Revoke`、`ListRoles`、`RoleChanged` 事件发布；启动时 developer 可以 `store.Set("alice", "github.repo/...", "developer")` 或从 YAML/JSON 文件 seed（`sdk.LoadRoles(path)`）；生产时资源服务用自己的 GitHub/DB 查询替换 resolver；
  4. **声明式校验**：方法声明 `required_role`（如 `maintainer`），SDK 在调用 handler 前自动用 resolver 查角色并做层级/包含判断（`roleLevel` 可配，如 `maintainer > developer > reader`），不足则直接回 `Result{ok:false,error:{code:"forbidden", details:{denied_by:"resource", required_role, caller_agent, actual_role}}}`，handler 不会被调用；也允许 handler 内手动检查更细的条件（如“developer 只能发布到非受保护通道”）。
  5. **角色变更**：`RoleStore` 变化时发布 `Event(event_type="role_changed", resource_id, agent_id, new_role)` 到 NATS，由 core 投递给该 Agent（平台侧照样会再检查 grant）；资源服务也可通过 `ManifestUpdated` 推送方法/角色 schema；
  6. **审计**：SDK 在 `Result` 里带/记录 `caller_agent`、角色判定结果，资源服务接入自己的日志。

**谁在“启动时”做什么（回答原问题）**
- 不需要 SDK “启动鉴权服务”或给所有 agent 建鉴权；鉴权是**每次调用时**按 `caller_agent_id` 实时解析。
- 启动时只发生三件事：① core 管理员先通过平台 API 给 Agent 发 `resource_grants`（不是 SDK 做）；② 资源服务启动时 `Register/Manifest`，并可用 SDK 的 `RoleStore` 从文件/配置/自己的 DB **seed 初始角色**（开发用）；③ resolver 就绪。
- 也就是说：**“不同 agent id 在资源侧的角色”由资源服务自己拥有（SDK 提供一个可选的默认存储和解析框架）**；SDK 不创建 agent、不管理平台 grant、不做全局鉴权决策。

**边界**
- SDK 绝不连接 agent DB，也不持有平台 grant 表；`caller_agent_id` 来自 NATS 消息信封，由 core 注入（资源服务不能伪造：NATS 权限/账号限制资源服务只能 publish 自己的 `result/event/manifest` 主题）。
- 如果资源服务不配置 resolver/不需要角色，`required_role` 为空即可，仅受平台 grant 约束。
- 测试：`rsdktest` 模拟不同 `caller_agent` 调用，断言角色不足返回 `forbidden(denied_by=resource)`、角色变更事件可被 core 收到。

## 4. Agent 内置工具：6 个原生工具（todo、report、resource、invoke、image_read、ask）

系统提示中永远只声明这 3 个工具；其它能力不被预注册，也不出现在模型工具列表里。

| 工具 | 同步/异步 | 作用 |
|---|---|---|
| `todo` | 同步 | 读写 Agent 的待办列表（持久化、可被 UI 和 watcher 看见）。仅 `action=get` 读取、`action=set` **整表替换**（与 opencode 的 `todowrite` 一致，无增量动作）；item `{content, status: pending\|in_progress\|completed\|cancelled, priority: high\|medium\|low}`；每次调用返回完整列表 |
| `report` | 同步（终止一轮） | 产出面向用户的正式报告/最终答复；可指定受众与关联消息；`report` 之后本轮结束 |
| `resource` | 同步只读 / 异步终止（按 action） | 访问资源的总入口，子能力见下表 |

### 4.1 `resource` 工具的子能力

**同步（只读/申请，本轮可继续）：**

| action | 作用 | 权限 |
|---|---|---|
| `list` | 查看当前**自己可用**的资源类型/实例/接口/参数 schema（支持关键词、分页；返回 `resource_id` 的授权版本/过期时间） | 任意 online Agent，结果受管理员授权实时裁剪 |
| `get` | 查看某个资源的完整接口声明与当前状态 | 仅限自己可用或公开预览的资源 |
| `status` | 查看自己发起的申请、在途调用、资源是否被撤回 | 自己的视图 |
| `request` | **申请资源**：向管理员（或授权策略）提交 `{resource_type/resource_id, reason, scope, ttl}`；不会立即获得权限，管理员批准后分发 | 任意 online Agent |
| `release` | 主动归还自己申请/绑定的资源 | 仅自己的申请/绑定 |

**异步（终止本轮，结果稍后以消息回信箱）：**

| action | 作用 |
|---|---|
| `invoke` | 调用某个资源的某个方法（resource ref + method + args）。提交后**本轮立即停止**，结果/事件作为新消息回来。这是异步终止动作，取代原来的 `invoke`。 |

规则：
- 同一轮内 `todo`、`resource(list/get/status/request/release)`、`report` 可以连续使用；一旦 `invoke` 提交后**不再有后续模型 step**，本轮结束（同一步多个 invoke 全部提交后结束）。
- 资源不可见/已撤回时，`list` 不返回它，`invoke` 返回明确 `forbidden/withdrawn` 错误（同步失败，可继续本轮）；不得向模型泄露未授权资源的存在与 schema。
- 不需要 `resource(list)`/`invoke` 两个独立工具；合并进一个 `resource` 工具（工具数更少、模型更不容易在工具选择上分心），也便于以后加 `request` 等子能力而不增加原生工具数目。

### 4.2 资源完全由管理员控制

- **所有权在管理员**：资源类型、资源实例、可调用方法、可用 Agent 集合/租户范围、每个方法的授权范围（只读/写入/危险）全部由管理员或管理员配置的授权策略决定；Agent 不能自己给自己授权，只能 `request`。
- **随时分发**：管理员可以随时把某资源（或某资源的方法子集、带 TTL 的临时授权）分发给指定 Agent/群组/租户，立即生效（下一轮 `resource(list)` 可见）。
- **随时撤回**：管理员随时撤回——之后 `resource(list)` 不再返回；已授权但未完成的 `invoke` 请求被拒绝或 `Cancel`；新的调用在核心侧直接拒绝，不发给资源服务。撤回是实时强制的，不依赖资源服务配合。
- **资源服务只负责能力实现与状态**；「谁能用」由核心的管理员授权层裁决，核心在每次 `list`/`invoke`/资源推消息时校验授权（默认拒绝）。资源服务主动推的 `Event` 同样只投递给有权限的 Agent 信箱，无权限的直接丢弃并记录审计。
- 所有分发/撤回/申请/批准/拒绝/调用都写入审计日志；授权变更以 `authz_changed` 事件通知前端，并在下次 turn 的上下文中反映。
- 申请流程：`resource(request)` 落库为 pending 申请 → 通知管理员/触发审批（可配自动策略，如白名单类型自动批）→ 批准后按 TTL 分发 → 结果以消息通知申请 Agent。管理员也可主动分发，无需申请。

---

## 5. Agent 状态：online/offline + idle/working

```
                online=true
  ┌──────────┐ ─────────────▶ ┌──────────┐  信箱有消息 / 被唤醒   ┌──────────┐
  │ offline  │                │  idle    │ ─────────────────────▶ │ working  │
  │ 不调度   │ ◀───────────── │(online)  │ ◀───────────────────── │(online)  │
  └──────────┘  online=false  └──────────┘   本轮结束(汇报/等待资源/  └──────────┘
       ▲                                       预算用尽/取消)
       │  offline 期间：只往信箱追加消息，不触发、不调度
       └─ 重新 online：一次性 drain 信箱全部消息作为一批触发
```

- **online/offline** 是对外持久状态，由用户/管理 API 切换。
- **idle/working** 仅在 online 下有意义，是运行子状态（对外可暴露为 `online+idle` / `online+working`）。
- **online 时**：信箱原来堆积的消息**一次性全部送入上下文**并按序处理（作为同一批 trigger），启动本轮；工作期间新到的消息进入信箱，可合并进当前进行的下一 step 或触发下一轮（保证不丢、顺序处理）。
- **offline 时**：正在进行的 turn 立即中止（可配置优雅收尾；正在进行的资源调用可通过 `Cancel` 取消或不取消），之后所有来信只入信箱；**不触发** watcher、不跑模型。
- **转 offline 再转 online**：一次性接收所有堆积消息并开始工作；不会逐条分别起 turn。
- 旧版 `running/idle` 语义废弃；`busy/idle` 事件废弃。
- 调度：核心维护单写者（每 Agent 同时只有一个活跃 turn，基于存储内所有权/租约，不再用 NATS KV）；多核心副本时由数据库原子领取。

---

## 6. Watcher（目标监控小 Agent）

类似 opencode 的 goal/monitor：为 Agent 挂一个**独立的小 Agent**，在 Agent **online 且停止工作（working→idle）**时检查既定 goal 是否完成。

- **Watcher 定义**：`{id, agent_id, goal, model, triggers: [on_idle], policy{max_rechecks, backoff, escalate_to}, status: active|achieved|exhausted|disabled, attempts}`。一个 Agent 可挂 0..n 个 watcher。
- **触发条件**：仅当 Agent 处于 online，且一次 turn 正常结束进入 idle 时触发（offline 停止、sidetalk 完成、用户手动暂停都不触发）。
- **Watcher 运行**：独立、隔离的轻量上下文——goal、Agent 的 plan、最近报告/关键消息摘要、必要的历史片段；不给 `invoke`，只有只读/裁决类能力，输出结构化裁决：
  `{verdict: done | not_done, reason, next_instruction?}`。
- **not_done**：向 Agent 信箱投递一条 `watcher` 来源的触发消息（含 reason / next_instruction），Agent online 时立即开始新一轮；`attempts++`，带退避与上限。
- **done**：watcher 标记 `achieved` 并通知（可选报告给用户）。
- **防抖与竞争**：Agent 在 watcher 评估期间收到新消息并开始 working → 本次评估作废/延后；评估本身有超时与并发上限。
- **环路保护**：`max_rechecks`（默认如 10）、指数退避、连续无进展检测、预算上限；耗尽后通知用户/标记 exhausted，不再触发。
- Watcher 的评估记录持久化，便于 UI 查看与审计。

---

## 7. Sidetalk（旁路问答）

用户想在不改变 Agent 工作流的情况下问一个问题：**复制当前上下文**，独立运行，只保留 `report`，必须用 report 提交报告。

- **创建**：`CreateSidetalk(agent_id, question, requester, options)`。
- **上下文**：对 Agent 当前消息链做**同一套链模型的复制**（copy-on-write / fork tip 指针，保留 `prev_id` 消息链，这是原生能力）；sidetalk 的后续消息只写入自己的链，**不写回** Agent 原链；不触碰 Agent 的 online 状态、信箱、活跃 turn 或计划（可以在 Agent offline/busy 时运行）。
- **工具面**：只有 `report` 一个内置工具（无 plan / resource(list) / invoke），因此只能回答问题并汇报。
- **强制 report**：模型必须通过 `report` 产出结果；若只输出文本或空转，核心追加提醒并要求 report，达到步数/预算上限仍无 report 则 sidetalk 以 `failed(no_report)` 结束。`report` 一到即结束。
- **结果归属**：report 交付给发起者（API 调用方/群聊以 system 消息呈现等），不冒充 Agent 主动发言；sidetalk 记录作为临时审计保存（可配置 TTL/是否持久化）。
- **与旧 Ask 的区别**：旧的 `AskOnce` 只读持久链、单步、无工具、纯文本、直接写群；新 sidetalk 是链 fork、多步、必须 `report`、结果面向发起者、完全异步事件化。

---

## 8. 数据模型（初稿）

- `agents`：tenant, id, name, model, online, activity(idle/working), plan_version, created/updated。
- `agent_messages` / `agent_parts`：每 Agent 一条 `prev_id` 消息链（sidetalk 通过 fork 指针复用）。
- `agent_inbox`：seq, agent_id, source(user|agent|resource|watcher|system), kind, payload, correlation(call_id/event_id), consumed flag（两阶段认领，不依赖 RETURNING）。
- `invocations`：call_id, agent_id, resource_type, resource_id, method, args, idempotency_key, status(pending|accepted|done|failed|cancelled|timeout), result_ref, timestamps。
- `resource_services` / `resource_manifests`：服务注册、能力声明缓存、epoch。
- `subscriptions`：agent ↔ resource 事件订阅。
- `resource_grants`：管理员分发给 Agent 的资源/方法子集/TTL/状态（active|revoked），撤回即时生效。
- `resource_requests`：Agent 的申请、理由、审批状态与结果。
- `authz_audit`：分发/撤回/申请/批准/拒绝/调用审计。
- `plans`：agent 当前 plan。
- `reports`：agent/来源/正文/关联消息。
- `watchers`：定义、状态、尝试记录（`watcher_runs`）。
- `sidetalks`：question、fork_tip、chain、requester、status、report_id。
- 迁移/方言规则沿用 GORM + 两阶段模式（pg/mysql/sqlite），不依赖 RETURNING。

---

## 8.5 通信与通知服务：NATS 为主（Redis 可选）

决策更新：通知/租约/信箱不再用数据库实现；**主选 NATS（core NATS + JetStream：KV 租约 + durable consumer 信箱 + pub/sub 扇出），Redis 作为接口后的可选实现**；不再需要任何 Lua 脚本（见 8.5.8 的重新评估）。

### 8.5.1 新版里还剩哪些“通信”

1. **Agent ↔ Resource Service**：`ResourceLink` 双向长连接（gRPC/connect-go bidi over h2），直连，**不经通知服务**。
2. **前端/API ↔ Core**：connect-go RPC + 服务端流事件（`WatchAgent`/`WatchEvents`），**不经通知服务**。
3. **状态与持久化**（信箱、消息链、invocation、授权、watcher、sidetalk、租约）：数据库（pg/mysql/sqlite）仍是唯一权威来源。
4. **core ↔ core 的唤醒通知**：**唯一交给 Redis 的事**——「某 agent 可能有新工作」。多副本也由它 fan-out。
5. **单写者认领**：数据库原子条件更新（不依赖任何中间件）。

所以 Redis 只做「通知/唤醒」这一件事，不做存储、不做持久队列；**不需要 NATS**。

### 8.5.2 为什么不需要 NATS

NATS/JetStream 在旧版承担的是：tool.call RPC 主题、扩展发现、durable consumer 把消息分发给任意副本、配置 KV、JetStream 有序事件流。新版这些全都没了：

| 旧用途 | 新版处理 |
|---|---|
| tool.call / 扩展发现 | 被 ResourceLink 直连双向协议替代 |
| durable consumer 分发 | 信箱在 DB，认领用原子 SQL；同 agent 单写者，不存在“任意副本竞争消费”的需要 |
| JetStream 事件流 | core 自己按库内 `seq` 提供流式回放 + 实时推送 |
| 配置 KV | 配置和授权在 DB |
| 跨副本唤醒 | Redis 通知 |
| 租约 | DB 原子领取 + 过期回收，或直接用 Redis TTL 锁（见 8.5.4） |

结论：用 Redis 只取「跨进程 fan-out 一条小通知」这 1% 的价值，避免 JetStream 的消费者/流/游标/ack/KV 一整套语义和运维负担。**除非**将来需要「一条消息只被消费一次」的持久队列、主题路由/请求-回复或跨地域多活，否则 NATS 不值得引入。

### 8.5.3 Redis 通知的语义

**Redis 是强制依赖，没有降级/回退路径。** core 启动时必须连上 Redis；运行中 Redis 连接断开即视为致命错误：停止调度、拒绝新 turn、重连成功后重新从 Streams 续读（不靠任何 DB 轮询/进程内通知兜底）。

- Redis 用 pub/sub（`PUBLISH agent:wake <agent>`）做低延迟唤醒提示；消息本体在 agent 的 Streams 信箱里（见 8.5.4）。先提交 DB 事务（消息/状态落库），再 `PUBLISH`；唤醒只是提示，真正消费靠 `XREADGROUP BLOCK`；提示丢了由 Streams 自身的阻塞读 + 下次 `XREADGROUP` 拉取，不用 DB 扫描。
- 多副本都订阅 wake 提示，收到后各自尝试抢租约（8.5.4），只有一个成功。
- 运行要求：部署 Redis 时必须开启 AOF（`appendfsync everysec`）以防重启丢未消费消息；Redis 不可用 = 服务不可用（健康检查失败），不提供 inproc/DB 退路。测试用嵌入/独立 Redis 实例，不写 in-process 假实现。

### 8.5.4 租约、消息投递与资源服务边界（全部走 Redis + agent 自身存储）

**原则：其他 resource 服务不能直连 agent 的 DB。** resource 服务只通过 ResourceLink/回调把 `Result/Event` 交给 core；core 负责校验、入库、唤醒。资源服务不持有 DB 凭据、不知道表结构。

**1. 单写者租约：完全在 Redis（DB 不管这个）**
- 认领：`SET lock:agent:<id> <replica>:<token> NX PX 30000`；成功才启动 turn。
- 续租：Lua「仅当 value 等于自己时 `PEXPIRE`」；释放：Lua「仅当 value 等于自己时 `DEL`」。
- 过期自动释放（副本崩溃后最多 30s 被接管）；token 每次 turn 新生成，续租失败/被抢占则取消本地 ctx 并丢弃写入。
- 租约过期后的双持有窗口由「存储侧的 token/版本校验」兜底（消息消费认领带 token，不匹配即失败重试），不靠 DB 锁。
- 没有 Redis 就无法运行：core 启动时 `PING` 失败直接退出（非 0），不提供进程内租约或 DB 租约回退。

**2. 消息与 payload：Redis 做传输与 TTL，agent 自己的消息链做权威记录**

agent 的「消息链」是 agent 自己的数据（核心存储，供模型上下文、报告、审计）；**传输与临时 payload 全部走 Redis，并且消费后立即过期，避免大 payload 撑爆内存/存储**：

- 发送方（另一个 agent / resource 服务 / core）把消息 **payload 放在 Redis 的 key** 上：`SET msg:<agent>:<msg_id> <payload> EX <ttl>`（大文件/大输出只放 JSON 或引用本地文件系统路径/file_id；TTL 默认短，如 5 分钟，可配）。
- 同时向 `agent:<id>:inbox`（Redis List）`RPUSH <msg_id>`，并 `PUBLISH agent:wake <agent>`。
- 消费者（持有该 agent 租约的唯一 turn）`LPOP` / `BLPOP` 取到 `msg_id`：
  - `GETDEL msg:<agent>:<msg_id>`（Redis 6.2+ 原子取走并立刻删除，消费即过期）；
  - 把需要的摘要/正文写入 agent 自己的消息链（核心 DB），大 payload 只保留引用（或按策略丢弃，例如 exec 的巨大 stdout 只保留截断摘要 + 文件路径引用）；
  - 处理完成后该 key 已不存在，**不会堆积**；发送后若消费者一直没来，TTL 到期自动删除，也不会无限增长。
- 重复投递/重试：`msg_id` 幂等；`GETDEL` 后如果处理失败，core 可以把已取到的内容重新放回（带新 TTL）或按策略记失败消息。
- **payload 体积策略**：单条 payload 上限（如 1MB 直接放 Redis；超过落本地文件系统，Redis 只放路径引用）；消费即删 + 短 TTL 双重保证；Redis `maxmemory-policy` 建议 `noeviction` 或给消息 key 单独逻辑过期，避免误删（TTL 是主手段，不依赖淘汰）。

**2.1 信箱队列用 Redis Streams（推荐），不是 List + GETDEL**

结论：**Streams 更优**，作为每个 agent 的信箱队列；List+GETDEL 只适合最简单的场景。Streams 原生提供「消费位点 + 待确认（PEL）+ 认领 + 删除/裁剪」，正好覆盖 turn 崩溃恢复和不丢消息的需求。

- 结构：每个 agent 一条流 `stream:inbox:<agent>`；用**一个消费组 `turn`**（因为同一 agent 任意时刻只有一个活跃 turn，不需要多消费组分发）。
- 发送：`XADD stream:inbox:<agent> * msg_id <id> payload_ref <ref> ...`。**小 payload 直接放 entry**（如 ≤64KB）；大 payload 放独立 key `msg:<agent>:<msg_id>` 并设 TTL（如 5 分钟），流里只放引用。这样即使消息未消费，大对象也不会长期占内存。
- 消费（持有该 agent Redis 租约的 turn）：
  - `XREADGROUP GROUP turn <consumer> COUNT N BLOCK 1s STREAMS stream:inbox:<agent> >`；
  - 拿到 entry 后取 payload（内联或 `GETDEL msg:<agent>:<msg_id>`）→ 写 agent 消息链 → `XACK` + `XDEL stream:inbox:<agent> <entry-id>`。
  - 消费成功即从流中删除，**Redis 里不堆积**。
- 崩溃恢复：turn 取出但未 `XACK` 就崩溃时，entry 留在 PEL；下一个拿到租约的副本先用 `XAUTOCLAIM stream:inbox:<agent> turn <consumer> 5000 0-0` 认领空闲超过 5s 的 pending entry 重做（按 `msg_id` 幂等）。这是 List+GETDEL 拿不到的：GETDEL 之后崩溃 = 消息永久丢失，除非另写补偿逻辑。
- 多副本：同一 agent 只有一个租约持有者，消费组实际只有一个活跃 consumer；不同副本 consumer 名带 `replica:token`，租约切换后旧 consumer 的 PEL 由新 consumer `XAUTOCLAIM` 接管。
- 裁剪兜底：`XTRIM stream:inbox:<agent> MAXLEN ~ 1000` 或 `MINID` 定期兜底，防止异常情况下无限增长；正常路径已 `XDEL`，裁剪只是保险。
- 唤醒用 pub/sub：`PUBLISH agent:wake <agent>` 只是低延迟提示；`XREADGROUP BLOCK` 本身阻塞等待消费。**不设计 DB 轮询兜底扫描**：Redis 不可用就直接不可用，恢复后由 Streams 的 pending/未读直接续上。
- 对比 List+GETDEL：List 的 `BLPOP` + `GETDEL` 没有 ack/pending/认领，崩溃即丢；`LMOVE` 做 processing list 能手工模拟但需自己实现超时回收和幂等，等于重造一个精简版 Streams。Streams 的复杂度（group/PEL/claim）都收敛在 core 的 inbox 适配层里，对资源服务和 agent 协议不可见。

**2.2 payload 体积与过期**
- **payload 只在 Redis 里**：单条消息硬上限（推荐 256KB，可配）内直接放 Redis；超过上限不落 MQ 盘、不写对象存储，调用方先把大内容存成 `file_id`（平台文件能力），消息里只带 `file_id` 引用。
- 消费成功 `XACK` + `XDEL`（独立 payload key 用 `GETDEL`），即删；未消费条目由流 `XTRIM` 与 TTL 过期兜底，Redis 容量按峰值积压量配。
- Redis `maxmemory-policy` 用 `noeviction`（或单独实例放消息），过期全靠 TTL/XDEL，不依赖淘汰误删。

**3. 与「DB 唯一权威」的关系**
- DB 仍是 agent 消息链/授权/报告的权威存储；Redis 承担「租约 + 信箱队列 + 临时 payload + 唤醒」。消息头（谁发给谁、msg_id）也可在 agent 消息链里有一条记录以便审计，但 **不要求「先 DB 后 Redis」才能唤醒**：payload 在 Redis、取走即删；落库摘要失败不阻塞后续消息。
- 资源服务发消息改写为：`POST core /internal/resource/messages`（或 ResourceLink 流）→ core 校验授权 → core 写 Redis payload key + RPUSH + PUBLISH → 返回 ack；资源服务全程不碰 DB。
- agent 之间/群聊资源同理：资源服务调 core/或直接用一个「消息投递 API」签名调用，payload 进 Redis。

**4. Redis 重启时**
- 租约 key 丢失：无所谓，重新抢；正在跑的 turn 续租失败后退出，下次重新认领。
- 未消费 payload 丢失：**可接受**——信箱队列与临时 payload 在 Redis 中，重启后未消费的会丢；如果需要「Redis 重启也不丢消息」，启用 Redis AOF（`appendfsync everysec`）即可，或用 Streams（`XADD`+`XREAD` 消费组）替代 List 获得消费位点与重放。默认接受短窗口丢失 + 调用方按幂等 key 重发，不引入 DB 消息表（如果以后要求强不丢，可把 inbox 队列改成 Redis Streams + AOF，仍是 Redis，不碰 DB）。

### 8.5.4.1 Redis 现在到底用于什么（清单）

| 用途 | 用的 Redis 能力 | 说明 |
|---|---|---|
| **单写者租约** | `SET NX PX` + Lua 续租/释放 | 每 agent 一把锁，TTL 30s，自动过期 |
| **信箱队列** | Streams `stream:inbox:<agent>` + 消费组 `turn` | `XADD`/`XREADGROUP`/`XACK`/`XDEL`/`XAUTOCLAIM`，支持崩溃重做与裁剪 |
| **大 payload 暂存** | `SET msg:<agent>:<msg_id> EX 300` + `GETDEL` | 超过内联阈值（64KB）的 payload 只存引用，消费即删、未消费 TTL 过期 |
| **唤醒提示** | `PUBLISH agent:wake <agent>` pub/sub | 纯延迟优化，`XREADGROUP BLOCK` 负责可靠消费；无 DB 兜底扫描 |
| **实时事件广播**（可选） | pub/sub `agent:events:<agent>` | 仅用于跨副本把运行中的事件实时推给订阅的 SSE 连接（见下），非权威 |
| **限流/预算计数**（可选） | `INCR` + `EXPIRE` | 每 agent 每分钟步数/调用数上限，可后加 |
| **一次性 token / 审批缓存**（可选） | `SET NX EX` | 如 `resource(request)` 审批去重、回调防重放 |

**Redis 不存**：agent 消息链、报告、授权、invocation 状态、配置——这些在 DB（或资源服务自己的存储）。如果 Redis 被清空，会丢的是未消费消息/payload 和进行中的租约，重发/重新认领即可恢复。

### 8.5.4.2 前端 SSE 流式与自动恢复：不依赖 Redis

**和旧版对比：机制是同一个思路，但旧版不是 DB 事件表，而是 NATS JetStream 持久流；新版把它换成 core 自己的事件存储。**

- 旧版 `WatchSession`（`server/messages.go`）：`since_seq` 是 **JetStream stream sequence**，`since_msg` 是 fallback（按消息 `created_at` 解析）；`EventHub.Publish` 在事件产生时只盖一次 `eid`+`seq`，同时写 durable backplane（JetStream）和发给本地订阅者；非持久帧（token delta，`isEphemeralFrame`）不分配 seq/eid。客户端 echo 最新的 `seq` 作为 `since_seq` 续传、用 `eid` 去重，`since_seq=0` 表示从 live 开始。
- 新版不能再用 JetStream（已移除 NATS），所以把「durable backplane」换成了 core 的事件存储（DB 事件表 + 每 agent 单调 `seq`），**语义一致**：`since_seq` / `Last-Event-ID` 语义、`eid` 去重、非持久 delta 不占 seq、`since_msg` fallback、订阅前先回放再切 live、`seq` 在产生时盖章而非发送时。
- 新增强化：Redis pub/sub 做跨副本实时扇出；SSE 连接侧仍按 DB 事件游标增量兜底（仅 SSE 回放，不涉及 Redis 调度回退）；旧版依赖 JetStream 有序 consumer 完成跨副本扇出。

**结论：机制一致（单调 seq + 客户端 Last-Event-ID/since_seq 回放 + eid 去重 + ephemeral delta 不占 seq），差别只是持久 backplane 从 NATS JetStream 换成了 core 自己的事件存储，Redis 只做实时扇出。**

**做法**
1. **事件权威存储**：core 在写消息链的同一处记录一份可回放的 UI 事件（表 `agent_events(agent_id, seq, eid, event, params, created_at)`，或直接从消息链+事件表派生）；`seq` 每 agent 单调递增，SSE 每帧带 `id: <seq>`。轮转/保留按策略（例如保留最近 N 条或 7 天）。
2. **SSE 端点**：`GET /v1/agents/{id}/events`。
   - 客户端第一次带 `Last-Event-ID: 100` 或 `?since_seq=100` 重连；服务端**先从 DB 回放 `seq > since_seq`** 的历史事件，再切到实时。
   - 实时帧需要从其他副本转发：本副本产生事件时 `PUBLISH agent:events:<agent>`（带 `seq`），所有副本订阅后推给各自持有的 SSE 连接；**客户端按 `seq` 去重**（已回过的不重发，跳号则回 DB 补拉）。
   - 如果没有订阅到跨副本的实时帧（Redis 挂了/漏了），SSE 连接侧每 1–2s 用游标查一次 DB 增量（或 15s 心跳 + 客户端重连带 `Last-Event-ID`），**不会丢事件，只是延迟变差**。
3. **断开/切副本**：客户端自动重连带 `Last-Event-ID`，新副本直接从 DB 回放，**不依赖旧连接或 Redis 的缓冲**。
4. **Redis 在这里的角色**：只做「事件产生 → 广播给所有持有 SSE 连接的副本」的跨进程 pub/sub，消息体小（event+seq），可以允许丢（丢了由 DB 增量补齐）。因此**不是 redis stream，也不需要为 SSE 专门持久化**。
5. **运行中的流式 delta**：模型输出的 text-delta 之类实时 token 先经 Redis pub/sub 广播，step 结束时持久化为一条消息 + 事件；断线重连后不会重放中间 delta，只回放已落库的事件/最终消息（与旧版 EVENTS 语义一致：重连看到完整步骤，而不是半个 token）。
6. 可选：如果未来要求「跨副本的 SSE 连接任意漫游且零 DB 回放延迟」，可把事件流放 Redis Streams（`XADD` 存最近 N 条）做短期回放缓存，但权威仍是 DB，Redis 只当热缓存，可后加。

**一句话**：SSE 自动恢复依赖「DB 里带单调 seq 的事件 + 客户端 Last-Event-ID 回放」；Redis 负责跨副本实时帧扇出。Redis 是强制依赖，不可用时服务整体不可用（SSE 回放逻辑不变，但不再声称“无 Redis 也能续”，Redis 恢复后 SSE 重连按 `Last-Event-ID` 回放即可）。

### 8.5.5 不绑定 postgres

数据库仍是 pg/mysql/sqlite 任选（GORM + 两阶段，不依赖 `RETURNING`）；通知由 Redis 统一提供，**任何 DB 组合都一样**（sqlite 也能故障切换/规划到多副本 + Redis 通知，虽然 sqlite 文件库实际仍建议单副本）。pg `LISTEN/NOTIFY` 等数据库特性不再需要。

### 8.5.6 对仓库与运维的影响

- 运维组件：**core + 资源服务 + DB + Redis**（不再有 NATS、JetStream、TS extension 进程）。Redis 只需要很低的资源（pub/sub + 可选 Streams）。
- 不引入 `easybus-sdk`、不依赖 NATS 客户端；新增 Redis 客户端（`github.com/redis/go-redis/v9`）。
- **Redis 是强制依赖**：只有 `REDIS_URL` 一种配置，没有 `inproc`/DB 回退；启动时 `PING` 失败即退出，运行中断连则标记不健康、停止调度、重连后从 Streams 续读。
- 部署必须开 AOF（`appendfsync everysec`）防重启丢未消费消息；Redis 是单点，用哨兵/主从提供高可用。

### 8.5.7 已废弃的方案

先前讨论的三套不再采用：① 完全不用中间件、纯 DB 原子认领 + 进程内通知；② pg `LISTEN/NOTIFY`；③ SQLite outbox 触发器 + tailer + fsnotify。也不保留 DB 轮询或进程内通知作为 Redis 的回退——Redis 必须可用。

---

## 8.5.8 Redis vs NATS：结合「内嵌 + 不要 Lua」重新评估

结论：**对当前功能集合，NATS（core NATS + JetStream）作为主选的「原生语义 + 可内嵌」更合适；Redis 退为可选实现。** 关键理由不是性能，而是**我们需要的四件事在 NATS 里都是原语，不需要 Lua**；而 Redis 的租约/认领要靠 Lua 拼，Streams 语义也还是「消息队列近似物」。

### 8.5.8.1 我们真正需要的四件事

| 需求 | NATS 原生 | Redis 现状 |
|---|---|---|
| 单写者租约（CAS 抢占、自动过期、只释放自己的） | **JetStream KV**：bucket + TTL（`MaxAge`），`Create` 是 CAS（key 存在则失败），`Update` 带 revision 比较，`Delete` 前比较 revision；不需要脚本 | `SET NX PX` + **Lua** 续租/释放（防止误删别人的锁） |
| durable 信箱（ack、pending、重投、多副本） | **JetStream consumer**：durable/pull consumer、ack、`AckWait`、`MaxDeliver`、redelivery，直接就是 PEL+认领 | Streams + 消费组 + PEL + `XAUTOCLAIM`，要自己组合；语义能做但不是第一等公民 |
| payload TTL / 消费即删 | JetStream `MaxAge`（流/消息过期）+ 消费后 `Ack` + 可选 `MaxMsgs`/清理；超过阈值走 `file_id` 引用 | `GETDEL` + TTL + `XDEL`/`XTRIM` |
| 实时扇出（唤醒、SSE 跨副本） | **core NATS pub/sub**（主题订阅，天然 fan-out），不需要持久化 | pub/sub |

### 8.5.8.2 为什么 NATS 更原生、更简单

- **没有 Lua**：租约用 KV 的 CAS（`Create` 拿到独占 key；续租用 `Update` 带 revision；释放时比较 revision 再删），全部是 SDK 方法；消息用 durable consumer 的 ack/nak + 自动 redelivery，不需要自己写「认领超时」。
- **租约与消息在同一个系统里**：KV 做锁、Stream 做信箱、core NATS 做实时通知，语义正交且都成熟；旧版 `easybus-sdk` 已经验证过这套用法（虽然旧版不该把所有东西都塞进 NATS，但这不是 NATS 的问题）。
- **内嵌最成熟**：`nats-server` 是单个 Go 二进制/库，能 `go get github.com/nats-io/nats-server/v2/server` 直接在进程里 `RunServer` 起带 JetStream 的嵌入实例（内存/JetStream store 可选），开发/单机/边缘零外部进程；Redis 没有官方嵌入式 Go 服务器，自己实现 RESP+Lua+Streams 兼容层不现实。
- **运维简单**：单进程/单端口，JetStream 落盘 AOF式（file store）自带；集群/Raft 复制是一等能力。
- **我们不需要 Redis 的额外能力**：缓存、数据结构丰富度、原子 multi 等在这里都用不上。
- **"NATS 更复杂"的旧印象**来自旧版：旧版的复杂在于 JetStream stream/consumer 的管理 + `easybus-sdk` 抽象 + 把配置/事件/发现全塞进 NATS。新版只保留「KV 租约 + 每 agent 一个 stream/consumer + pub/sub 唤醒 + 事件扇出」，这是 NATS 最直接的用法，反而比 Redis 的 Lua+Streams+PEL 组合步骤少。

### 8.5.8.3 代价与约束（用 NATS 要接受的）

- JetStream 需要**启用**（`-js` / `JetStream: true`），会落盘占空间；要配 `MaxAge`（消息 TTL）、`MaxMsgs`/`MaxBytes`（每 agent stream 上限）和 `AckWait`/`MaxDeliver`。
- **KV TTL 和 stream TTL 要显式设置**；KV 的“租约过期”用 `TTL`（`MaxAge` per bucket）实现，续租 = `Update` 刷新 revision/值（保留 TTL 策略），逻辑与 Redis `PEXPIRE` 等价。
- **payload 上限**：NATS 默认最大消息 1MB（可配 `max_payload`），消息大内容走 `file_id` 引用，这个规则不变。
- **单写者双持有窗口**：JetStream KV 是 Raft 复制（集群模式），单节点内嵌时就是本地 KV；failover 复制语义比 Redis 主从强（Raft 多数派确认）。仍需消息处理带 `msg_id` 幂等（consumer 重投可能产生重复）。
- **组件抽象**：`Queue`/`Lease` 接口不变，具体加 `NatsQueue` 实现（KV 租约 + JetStream consumer + core NATS 订阅）；`RedisQueue` 作为可选实现保留在接口后面，由配置选择。embedded profile 用内嵌 `nats-server` + JetStream；external profile 连外部 NATS 集群。

### 8.5.8.4 对前述决策的修订

- **强制依赖从 Redis 改为「external 形态强制 NATS（JetStream 开启）；embedded 形态内嵌 nats-server」**；Redis 不再是必需，删掉所有 Lua 脚本需求。
- 8.5.3/8.5.4 的语义（租约、Streams 信箱、payload 内联/上限、唤醒 pub/sub、SSE 扇出）保留，**实现映射到 NATS**：
  - 租约 → JetStream KV bucket `lease-agent`（TTL 30s，key=agent id，value=replica:token，`Create` 抢、`Update` 续、比较后 `Delete` 释放）；
  - 信箱 → 每 agent 一个 JetStream stream `inbox.<agent>` + durable pull consumer `turn`（ack/nak、`AckWait`、redelivery）；
  - payload 上限内直接放消息（受 `max_payload` 限制），超过先变 `file_id`；
  - 唤醒/SSE 实时扇出 → core NATS 主题 `agent.wake.<id>`、`agent.events.<id>`，不可持久、允许丢，权威靠 JetStream/DB 事件 seq。
- 旧版“抛弃 NATS”的原因是旧版把工具注册、发现、配置、群聊、事件全压在一个 NATS 协议栈上并绑死 `easybus-sdk`；**不是 NATS 本身的问题**。新版只用 NATS 的原生 KV/Stream/pub-sub 三件事，配合资源协议与 5 个原生工具，复杂度大幅下降。

## 8.6 组件模式：依赖既可外置也可打包进单个 Go 服务

目标：**core 是一个可单独发布的 Go 二进制**；Redis、数据库、文件反代都通过统一接口接入，部署形态二选一——外置（连外部实例）或内嵌（编译进服务，零外部进程）。

### 8.6.1 抽象成接口（组件契约）

核心只依赖接口，不依赖具体实现：

```go
type Queue interface {        // 信箱 stream + 租约 + 唤醒
    ClaimLease(ctx, agentID) (token, ttl, error)
    RenewLease(ctx, agentID, token) error
    ReleaseLease(ctx, agentID, token) error
    XAdd / XReadGroup / XAck / XDel / XAutoClaim / PublishWake / SubscribeWake
}
type Store interface {        // agent 消息链、报告、授权、invocation、事件
    ... // pgx 实现 / 内嵌实现
}
type FileBackend interface {  // file_id 元数据 + 字节存/取
    Put / Get / Head / Delete / Range
}
type Fileserver interface {   // 反代 handler（可挂到 core mux，也可独立进程）
    Handler() http.Handler
}
```

每个接口给两种实现：**外置驱动**（Redis、Postgres、nginx/外部反代地址）与**内嵌驱动**（纯 Go，编译进同一个二进制）。

### 8.6.2 各组件怎么“内嵌”

| 组件 | 外置模式 | 内嵌模式 | 可行性 |
|---|---|---|---|
| **Redis** | `REDIS_URL` 连外部 Redis | **Redis 协议客户端不变**，内嵌一个最小 Redis 兼容服务器（实现 RESP：`SET NX PX`、Lua 子集、Streams `XADD/XREADGROUP/XACK/XDEL/XAUTOCLAIM/XTRIM`、Pub/Sub） | 可行但工作量大；**前提是内嵌实现仍满足 Streams+PEL+Lua 语义**，否则不要假装兼容。若不想自研，可接受「内嵌=进程内单机队列」但仅限单副本，并明确不是 Redis 协议；推荐正路是外置 Redis 或内嵌一个真正兼容的精简实现。 |
| **数据库** | `DATABASE_URL`（Postgres） | **嵌入式 SQLite**（`modernc.org/sqlite`，纯 Go 无 CGO）；同一套 SQL 通过方言层适配（pg/sqlite），内嵌默认 sqlite 文件 `./data/easy-agent.db` | 成熟可行，单文件零运维；多副本时外置 Postgres |
| **文件反代** | 外部 nginx/Caddy + 共享盘 | **core 内嵌 Go 反代 handler**（`http.ServeContent` 做 Range/ETag/流式 + 缓存头，无鉴权），直接挂到 core 的 mux（`/files/...`）；可选另起独立端口 | 成熟可行，单二进制自带文件服务；面向公网大流量时仍建议外置 nginx |
| **文件存储** | 共享卷/NFS/已有目录 | 本地目录（`-files-dir ./data/files`，内容寻址） | 可行 |

### 8.6.3 打包形态（profiles）

用一个配置项选择，例如 `PROFILE=embedded|external`（或逐项 `DB_DRIVER=sqlite|postgres`、`QUEUE=embedded|redis`、`FILESERVER=embedded|external`）：

- **embedded（单二进制、单进程、单副本）**：内嵌 SQLite + 内嵌队列 + 内嵌文件反代 + 本地盘。`./easy-agent` 直接跑，没有任何外部依赖；适合开发、单机、边缘、轻量部署。
- **external（生产多副本、外置中间件）**：Postgres + 强制 Redis（Streams/AOF）+ 外置 nginx 反代 + 共享文件卷。前面“Redis 必须存在、无降级”的规则**只约束 external 形态**；embedded 形态用内嵌队列，不假装连接 Redis。
- **混合**：比如 external DB/Redis + embedded 文件反代（core 同时提供 `/files/`），或 embedded 单机起步、后续切 external 不变代码。

### 8.6.4 约束（别把内嵌做成第二套语义）

- **行为必须一致**：同一套 interface 的契约测试（租约互斥、Streams PEL/认领、消息上限、file Range/无鉴权、事件 seq 回放）同时跑外置和内嵌实现，避免“内嵌能跑、外置行为不一样”。
- 内嵌 SQLite 仅单副本（文件库不共享），内嵌队列也仅单副本；要用多副本就切 external（Postgres + Redis）。
- 内嵌 Redis 兼容层如果只实现子集，必须在启动时明确标记 `QUEUE=embedded`，不冒充 Redis；不要出现“内嵌里 Lua/Streams 行为与外置不同”的隐性差异。
- 内嵌文件反代无鉴权、file code 即 capability；默认只绑可信网卡，公网直出大文件由 nginx 承担更稳。
- 打包：单二进制 `easy-agent`，可选 `--profile embedded`；Docker 镜像同时支持两种启动方式（embedded 零依赖 / external 连外部服务）。

## 9. 对旧版明确抛弃/保留的边界

**抛弃**：NATS/easybus、`agent.v1` 合约与冻结事件表、tool 预注册/preset 启用、bundled extension（TS 进程）、内置 group-*/spawn/group obligation、同步 tool call 循环、Ask/askSession、running/idle 与旧 lease/KV、idlewatch。

**保留/借鉴**：Go 语言与工程结构；connect-go + protobuf（新 proto 命名空间如 `agent/v2` 或全新 `easyagent`）；自研 LLM provider v4 客户端；消息链模型；GORM 存储；上下文压缩、预算与取消思路（重写为适配新 turn 语义）。

---

## 10. 仓库结构（建议）

```
cmd/easy-agent/           入口（单二进制）
api/proto/                新协议（Core API + ResourceLink 协议）
api/gen/                  生成代码
internal/core/            agent 定义、online 状态、turn 引擎（3 内置工具）
internal/inbox/           信箱与消息链
internal/resourcegw/      资源网关、ResourceLink、invocation、订阅
internal/watcher/
internal/sidetalk/
internal/llm/             provider v4 客户端
internal/store/           GORM 持久化
internal/events/          UI 事件流（新事件契约）
resources/                官方资源服务（github、workspace、groups、web、media）
```

## 11. 里程碑（建议）

1. **M1 骨架**：proto 定义（Agent API + ResourceLink）、存储、3 个内置工具、在线状态/信箱、turn 引擎（含 async invoke 停止语义）。
2. **M2 资源协议**：ResourceLink 双向流、注册/清单、Invoke/Ack/Result/Event、订阅与资源主动消息、幂等与重连；做 1 个示例资源（如 workspace 或 github），并接通管理员分发/撤回与 Agent 申请流程。
3. **M3 生命周期**：online/offline 切换与批量 drain、单写者调度、取消/超时、事件流与 UI 状态。
4. **M4 Watcher** 与 **M5 Sidetalk**。
5. **M6 官方资源服务**：groups/agent-as-resource、github、web/media 等；补齐授权、多租户、审计、可观测性。

### 3.15.1 资源类型声明：每个 Agent 独立资源视图

资源类型在 manifest 里只声明 `{stateful: bool}`，没有 `session_scope`/`collaborative`/`exclusive_instance`：

- **所有资源对每个 Agent 都是独立的 per-agent 视图/会话**：即使 `resource_id` 相同（如 `group:g_123`），每个 Agent 有自己的角色、游标、事件订阅、冷启动实例（VM/session）；provider 以 `(agent_id, resource_type, resource_id)` 为会话键，事件按 `target_agents` 路由（群成员的群消息日志共享是 provider 内部数据，不是协议层共享会话）。
- `stateful:true` 表示调用间保留 per-agent 状态（workspace VM、chrome session、群成员游标）；`stateful:false` 表示无状态纯调用（web.search 等），provider 可自由并发。
- 资源服务不区分租户，只认全局唯一的 `agent_id`。详见 `docs/PROTOCOL.md` 3.1。

### 3.15.2 强类型与参数校验错误

资源服务 manifest 的 `params_schema` 必须完整严格（每个字段有 `type`、`required`、约束、`additionalProperties:false`）。SDK 从强类型 Go 参数结构生成 manifest + 校验器（同一份 schema 用于 core 预校验和 provider 再校验），provider 收到 Invoke 先校验，不通过立即返回 `Result{ok:false, error:{code:"invalid_args", details:{violations:[{path, expected, actual, value?, message}]}}}`，handler 不执行；一次返回全部违规项，路径精确到嵌套字段，指出哪个字段、期望什么类型/约束、实际是什么，让 Agent 一轮即可修正。详见 `docs/PROTOCOL.md` 5.5.1。

### 3.15.3 工具终结语义：report / ask 为终结工具；ask 的选项与自由回答

**工具分两类：**

| 工具 | 是否终结 | 发送后 Agent 状态 | 说明 |
|---|---|---|---|
| `report(content, status)` | **终结** | `online` + **`idle`** | 唯一能把 Agent 置为 idle 的工具；完成本轮任务 |
| `ask(questions, ...)` | **终结** | `online` + **`idle`** | 向用户提问并等待回答；用户回答作为新消息进入信箱再唤醒 |
| `todo`、`resource(list/get/status/request/release)` | 非终结 | `working` | 同步执行，结果回填后模型继续下一步 |
| `invoke` | 非终结（异步） | `working` | 提交后本轮停止，但结果到达会再次唤醒；不属于终结 |

- **终结工具 = report 和 ask**：调用后本轮结束、Agent 进入 `idle`（而不是一直 working），等外部事件（用户答案、资源结果、watcher）再触发新 turn。
- **非终结工具 = todo / resource(同步) / invoke**：`todo`、`resource(list/get/...)` 执行完继续下一 step；`invoke` 提交后本轮停止但状态仍为 `working`（结果来即续），不是"终结"。
- 之前把 ask 后的状态写成 working 是错的；修正为 ask 和 report 一样进入 idle。

**ask 工具（参考 opencode 的 question 工具）**
- 必须**列出选项**让用户选择，**同时保留自由回答**能力：
  ```jsonc
  ask({
    "questions": [{
      "question": "Which branch should I use?",
      "header": "Branch",                     // 可选短标题
      "options": [                            // 至少 1 项；每项 {label, description?}
        {"label": "main", "description": "the default branch"},
        {"label": "feature/x", "description": "the feature branch"}
      ],
      "multiple": false,                      // 可选：是否多选（默认 false）
      "custom": true                          // 可选：是否允许自由回答（默认 true）
    }]
  })
  ```
- 前端/渠道把 `options` 渲染成可选项（`multiple` 时多选），并**自动追加"自定义回答"输入框**（opencode 的 "Type your own answer"）：用户既可以选一项，也可以自由输入；`custom:false` 时才禁止自由输入。
- 回答以消息进入信箱：`{answers: [{questionIndex, selected: [labels], custom?: "..."}]}`；随后 Agent 继续。
- 校验：`questions` 非空、每个 question 的 `options` 非空（或显式 `options: []` 且 `custom:true`）；选项 label 不能重复；`ask` 时给模型 `toolChoice` 仍为 `required`，由模型选择 ask/report/resource/todo。

### 3.15.4 与 opencode 的 todo 完全对齐

- opencode 的 `todowrite` 是**整表替换**：`{todos:[{content, status: pending|in_progress|completed|cancelled, priority: high|medium|low}]}`，没有增量动作；`todoread` 读取。
- 我们**只保留 `get` 和 `set`**，并把工具名改为 **`todo`**：`todo({action:"get"})` 读当前列表；`todo({action:"set", todos:[...]})` 整表替换；每次调用返回完整列表。没有 `add/update/remove/clear`，没有 item id。旧版 `todo-write` 的语义也一致。
- 持久化仍在 `plans` 表（JSON），读旧数据时兼容历史结构。

### 3.15.5 资源申请与批准流程

Agent 调 `resource(action=request, resource_type, resource_id?, reason, scope, ttl?)` → core 落 `resource_requests(pending)` 并向前端广播 `resource.request.created`；管理员在前端 `POST /v1/resource-requests/{id}/approve`（可改 scope/ttl/role/resource_id）→ core 写 grant、经 NATS 向资源服务发 `agent.res.<sid>.provision` → provider 登记资源实例（owner_agent 等，manifest 声明支持 provision）并回 `provision_result` → core 标 `active`，把结果作为 `source=system, kind=request_result` 消息投入 Agent 信箱并唤醒；拒绝/失败同样以消息回报。`resource` 工具本身只负责发起申请（同步返回 `request_id`），不阻塞、不轮询。详细主题、数据模型、时序见 `docs/PROTOCOL.md` 7.1。

### 3.17 让每次 invoke 展示独特前端（工具卡片/面板）

**可以，而且旧版已经验证过这套模式（`easyagent-ui-sdk` + `easyagent-ext-ui-host` + 各 `-ext-ui` 仓库）**：资源类型/方法在 manifest 里声明 UI，前端宿主只做一个通用 iframe 槽位渲染器，按模板挂载资源服务提供的界面；每个方法可以有自己独特的卡片/详情页。新版直接沿用这个模型，只是“扩展”换成“资源服务”。

#### 3.17.1 旧版怎么做（可复用经验）
- **声明式**：工具结果里的 `data.card = {ext, template}` 告诉宿主用哪个模板；扩展的 UI 是独立 git 仓库构建出的静态站点，由 `ext-ui-host` 安装（从 GitHub release）并激活（符号链接原子切换），路径 `/ext/<id>/`。
- **唯一渲染形态是 iframe**：不允许扩展注入脚本/改宿主 DOM/替换宿主渲染器；同源 iframe 只能通过 postMessage + 受控数据桥（宿主代发请求，token 不进 iframe）与宿主交互。
- **三个 postMessage 通道**：主题下发（`?theme=` + theme 消息）、高度上报（`card-height`）、数据下发（`card-data`）与打开完整视图（`open-view`）；卡片渲染“一次工具调用”的结果，完整面板渲染“一个资源实例/一次调用的详情”。
- **安全/约束**：iframe 隔离、版本固定与 sha256 校验、激活可回滚、找不到模板时回退到通用渲染（原文：A template this build does not know... showing raw text is the honest fallback）。

#### 3.17.2 新版设计：资源服务声明 UI，宿主通用渲染

**1) manifest 里声明 UI（可选）**

在 `ResourceType` / `Method` 上增加 `ui` 字段：

```jsonc
{
  "type": "github.repo",
  "methods": [{
    "method_id": "create_pr",
    "ui": {
      "card": "github/create-pr-card",          // 调用结果卡片模板（与方法绑定）
      "detail": "github/repo-panel",            // 可选：资源实例“打开面板”的模板
      "icon": "github/repo",
      "height": 180                               // 建议初始高度（可选）
    }
  }],
  "ui": { "base": "https://ui.example.com/github-res/", "version": "1.2.3" }
}
```
- `ui.base` 指向该资源服务发布 UI bundle 的静态基址（或由 core 的 ui-host 代理到 `/res-ui/<sid>/<version>/`）；`version` 固定，`sha256`/签名可选校验。
- 没有 `ui` 的方法用默认通用卡片（JSON 结果树形展示），**不强制每个资源服务写前端**。
- UI bundle 的发现可以沿用旧版 `/api/v1/ui` 或直接放进 manifest；建议 manifest 自带（少一次协议）。

**2) 宿主（console/front) 只做通用槽位**
- 收到调用结果（`resource_result` 事件 / 查询消息）时看该 `(resource_type, method)` 的 `ui.card`，若存在就挂 `<iframe src="{ui.base}?theme=...#/card/{template}?call_id=...">`，否则回退通用卡片。
- 通过 postMessage 下发给 iframe：`card-data = {call_id, resource_type, resource_id, method, args, ok, result, error, role, duration_ms, agent_id}`（**token 绝不进 iframe**）。
- iframe 可发 `card-height`（宿主调整高度）、`ext-fetch`（数据桥：宿主带 token 代发到 core API，如 `GET /v1/invocations/{call_id}` 或 authz 允许的接口）、`open-view`（打开完整面板 `#/detail/...`）。
- 资源面板（detail）同理：上下文 `{resource_type, resource_id, agent_id, grants, role}`，由资源服务自己的 UI 调自己的 API（同源 `/ext/<id>/api/` 或经宿主代理）。
- 主题、字体、深浅色沿用旧版 `?theme=` + `easyagent:theme` 消息。

**3) UI bundle 的托管与发布**
- 资源服务仓库产出静态 bundle（Svelte/React/任意，构建产物带 hash 清单），发布到 release/对象存储/本地目录；
- 开发期可简化：资源服务进程通过 HTTP 暴露 `/ui/` 静态文件，core 的 `ui-host`（或反代）按 `/res-ui/<sid>/<version>/` 提供；线上由 ui-host 安装/激活固定版本（同旧版：install 不激活、activate 原子切换、sha256 记录可回滚）。
- UI 与 manifest 版本一起发布（`manifest.interface_version` + `ui.version`），manifest 更新时宿主刷新模板缓存；旧模板找不到则回退通用卡片，不阻塞调用。

**4) 安全边界（延续旧版结论）**
- iframe `sandbox` 属性（`allow-scripts allow-same-origin` 按需；尽量避免与宿主同源，或用独立域名 + CSP）；不注入脚本到宿主、不改宿主 DOM、不替换宿主渲染器。
- 数据只走 postMessage + 数据桥，token 不进 iframe；资源 UI 调自己 API 时用资源服务自己的鉴权（或由宿主代理带 token）。
- bundle 完整性：固定版本 + sha256（可签名），UI 只是展示层，不参与授权；即使 UI 被篡改也不能绕过平台的 `resource_grants`/invoke 鉴权（服务端校验永远在）。
- 未声明 UI/加载失败/版本不匹配：一律回退通用 JSON 卡片并显示原因。

**5) 落地步骤（建议）**
1. ARP manifest/protocol 增加 `ui` 字段与 `ui-host` 静态托管约定（最小：资源服务暴露 `/ui/`，core 转发 `/res-ui/<sid>/`）；
2. 前端加通用 `ToolCard` 槽位：按 `(type, method)` 查 manifest.ui.card 挂 iframe，默认 JSON 回退；postMessage 协议参考 `easyagent-ui-sdk`（`card-data`/`card-height`/`open-view`/`theme`）；
3. workspace 先做示例：`status` 卡片显示 VM 状态、`upload_file/download_file` 显示文件链接（`file:<code>`）、资源面板显示 workspace 列表；
4. 后续每个资源服务（github/groups/media）各自发布 UI bundle，宿主零改动。

### 3.17.1 我们的前端用哪个？能不能复用旧前端？

**结论：不直接沿用旧 `easyagent-webui`（它是 Svelte 5 SPA，绑死旧 `agent.v1` Connect RPC、会话/群聊/preset/tool 等旧模型），而是新写一个前端（或先做通用宿主）——但 UI 扩展机制（`@easydev-org/ext-ui` 的 postMessage 协议、iframe 槽位、ext-bridge 数据桥、ext-ui-host 安装/激活）可以照搬，前端组件也可以按需借。**

原因：

- 旧 webui 的 API 层全部是 `agent.v1.AgentService`（session/message/tool/preset/group/provider…），新版 core 的 API 是 `/v1/agents`、`/v1/grants`、`/v1/resource-requests`、`/v1/invocations/{call_id}`、`/v1/services` 等，协议完全不同；adapt 旧 SPA 等价于重写数据层与大部分页面。
- 旧 webui 的“流”是 `WatchSession/WatchSessions` 的 Connect stream + `EVENTS.md` 事件（tool-call/tool-result/text-delta/…）；新版模型是「Agent online/offline + idle/working + 消息链 + report/ask/todo + invoke 卡片」，概念数少很多，直接新写更清晰。
- 可以复用的部分：
  1. `@easydev-org/ext-ui` 的 postMessage 协议（`card-data`/`card-height`/`card-ready`/`open-view`/`theme`/`ext-fetch` 数据桥）与 `ext-card.ts` 的 `data.card={ext,template}` 思路——新版映射为 manifest `ui.card` + `GET /v1/invocations/{call_id}` 的 `ui` 字段（见 3.17 与 PROTOCOL 3.1.1），前端宿主做同样的 iframe 槽位即可（原型里的 `resources/workspace/ui/host-demo.html` 就是这个槽位的最小示例）。
  2. `easyagent-ext-ui-host` 的安装/激活模型（从 release 安装、版本固定、sha256、原子切换、`/ext/<id>/` 同源挂载、`/ext/<id>/api/` 给扩展自己的 API）可改造成 `/res-ui/<service_id>/<version>/` 的 UI bundle host（core 侧或独立进程）。
  3. 旧 webui 的 UI 组件/Svelte 样式（消息气泡、markdown、文件预览、主题）可按需拷贝适配，但数据层要按新 API 重写。

**原型现状**：还没有正式前端；只有 `GET /v1/invocations/{call_id}` 提供 `ui{card,detail,base,version,height}`，workspace UI bundle（`resources/workspace/ui/index.html`）和一个通用槽位 demo（`host-demo.html`）。下一步可新建 `easy-agent-webui`（Svelte/React 均可）实现：Agent 列表与 online/offline 切换、消息链 + report/ask/todo 卡片、invoke 结果卡片的 iframe 槽位、resource requests 审批页、resource 面板。若要严格沿用旧前端，则需给它加一个新版 API adapter 并逐步替换页面，不推荐作为起点。

### 3.15.6 资源归属与冻结/恢复的职责划分

- **谁持有哪个资源**：核心 `resource_grants`（agent_id ↔ resource_type/resource_id 多对多，可带 TTL，管理员分发/撤回）是唯一权威；资源服务不存平台授权，只在 provision 时记 `owner_agent` 作为资源实例元数据（默认归属/审计），invoke 路径的授权由 core 判定。
- **资源实例状态**：归资源服务自己（磁盘、VM、session、日志），core 不缓存运行状态；需要时通过 invoke/status 查询。
- **冻结与恢复**：provider 自己的 reaper 在空闲后 `SIGSTOP`（frozen），更久后 sync+停止+提交 qcow2（snapshotted, 进程退出）。一天后 Agent 重启：core 从 DB 恢复 grant；Agent `resource(list)` 仍看到 ws-a/ws-b；invoke 到达 provider，provider 从自己的持久数据（qcow2/meta）冷启动 VM，调用方无感知。core 重启/provider 重启/Agent 重启顺序无关：provider 启动扫描自己的数据目录重建实例索引。
- **过期/撤回**：grant TTL 到期 core 在 list/invoke 时拒绝并（应补定时器）发 `deprovision`；provider 收到才停止/删除或保留 orphan 磁盘。
- 详见 `docs/PROTOCOL.md` 7.2（含当前原型差距：owners 落盘、vms 启动扫描、TTL 定时清理）。

### 3.16 详细协议文档

完整的 Agent ↔ 资源服务协议（ARP v1：主题、信封、manifest、Invoke/Ack/Progress/Result/Cancel/Event、错误码、鉴权、时序、幂等与限制）见 [`docs/PROTOCOL.md`](./PROTOCOL.md)。
