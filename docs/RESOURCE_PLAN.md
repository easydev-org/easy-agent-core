# 旧版 tool server / extension 盘点与新版资源服务计划

## 旧版有哪些「tool server」

旧版有两类能力来源：

### 1. 进程内 bundled extension（`easyagent/bundled/manifest.yaml`，28 个工具）

| 类别 | 工具 |
|---|---|
| 计划/历史 | `todo-write`、`history-search`、`history-range-read`、`history-read` |
| 文件/媒体读 | `file-info`、`file-read`、`image-read`、`audio-transcribe` |
| 网络 | `web-search`、`web-fetch` |
| 媒体生成 | `image-generate`、`image-edit`、`video-generate`、`tts-generate`、`tts-clone` |
| 群聊/委派 | `group-create`、`group-list`、`group-members`、`group-send`、`spawn` |
| 模型/供应商配置 | `search_provider`、`model.text`、`model.image`、`model.image_edit`、`model.video`、`model.speech`、`model.speech_clone`、`model.transcription` |

### 2. 独立 extension server（独立 repo、独立进程、NATS/easybus 协议、各自带 UI）

| 旧仓库 | 工具数 | 能力 |
|---|---|---|
| `easyagent-sandbox-ext`（+ `-ext-ui`） | 27 | 远程 easyworker 沙箱：`list-sandboxes`、`sandbox-info`、`sandbox-job-{start,output,cancel}`、`sandbox-file-{read,list,patch}`、`sandbox-{upload,download}`、`computer-*`（GUI 可访问性树：snapshot/find/click/type/key/scroll/drag/screenshot） |
| `easyagent-playwright-ext`（+ `-ext-ui`） | ~30 | 远程 Chromium over CDP：`browser-{create-context,close-context,navigate,navigate-back,snapshot,find,wait-for,resize,tabs,click,type,hover,select-option,press-key,drag,fill-form,handle-dialog,evaluate,run-code-unsafe,console-messages,network-requests,network-request,take-screenshot,pdf-save,file-upload,drop,storage-*,...}` |
| `easyagent-gitdev-ext`（+ `-ext-ui`） | ~35 | Git forge + GitHub：`git-branch-{create,delete,sync-upstream}`、`git-file-{list,read,patch}`、`git-push-branch`（mirror 侧）；`gh-issue-{create,list,show,comment,comments,close}`、`gh-pr-{create,files,diff,checks,close,manage}`、`gh-info/whoami/orgs/repos/releases/packages`、`gh-tag-{create,list,show,delete...}`（GitHub 侧） |
| `easyagent-ops-ext` | 44 | Kubernetes 运维：`ops-*` services（list/get/logs/deploy/apply/rollback/scale/pause/resume/delete/manifest）、builds（`ops-build-image`/stream/import/files/create/list/get/cancel）、pvcs、configmaps、secrets、jobs、sandboxes 生命周期（`ops-create/list/get/resolve/delete-sandbox`、logs） |

## 新版资源服务计划（按优先级）

原则：每个资源一个 repo `easy-agent-<name>-res`（含后端 + UI bundle），只依赖 `easy-agent-core/arp`；资源 id 自带 role；不接 webhook 用轮询；租户/身份只在 core。

### P0 —— 跑通平台闭环（已有或立刻可做）
1. **workspace-res**（从旧原型迁出）：Firecracker 微虚拟机 workspace（0.5C/1G、qcow2 持久盘、freeze/hibernate），方法 `create/status/exec/read_file/write_file/list/stat/upload_file/download_file` + UI 卡片。模板：现有 `internal/workspace` + `cmd/workspace-res`。
2. **github-res**（从旧原型迁出并补真实 GitHub API 后端）：角色 maintainer/developer/watcher，分支/PR/tag/action（`run_action` 轮询收口）、poller 事件、`#scope` 资源绑定。已有 Fake 后端与单测。
3. **res-template**（已建）。
4. **web-res**（简单，纯无状态）：`web.search`、`web.fetch`（旧 bundled web-*）；无状态、可共享；最快验证“第三方资源服务”路径。

### P1 —— 高频真实能力
5. **gitdev-res**（合并旧 gitdev-ext 的 mirror + GitHub 能力进 github-res，还是独立 `gitdev-res`）：
   - GitHub 部分建议并入 **github-res** 的方法集（issue/PR/release/tag/packages），mirror（easyvcs 分支/文件/提交）作为独立 `vcs-res`；
   - 事件：`tag_created`、`release_published`、`pr_*`、`issue_*`（poller）。
6. **media-res**（旧 bundled 媒体工具）：`image-generate/image-edit/video-generate/tts-generate/tts-clone/audio-transcribe` + `model.text/image/video/speech` 生成调用；产物走公开文件服务（返回 `file_code`）；`stateful:false`。
7. **files-res**（可选）：把平台文件服务包装成资源（`list/stat/copy/delete`、目录浏览），供 UI/资源服务内部使用；基础能力（`file_id`、上传下载、`image_read`）仍由 core 原生提供。
8. **playwright-res**（旧 playwright-ext）：远程 Chromium over CDP，`stateful:true` 每 agent 独立 context/session（资源 id 带 `#scope`），方法 `navigate/click/type/snapshot/screenshot/pdf/...`；`run_*` 轮询不需要（除 evaluate）。UI：会话截图卡。
9. **sandbox-res**（旧 sandbox-ext 的 worker 部分）：远程 easyworker 沙箱的 exec/file/job `sandbox-*` + `computer-*`（GUI）；与 workspace-res 区别：远程 worker 池、可指定已有 sandbox；角色 watcher/developer/maintainer 按操作危险度分。

### P2 —— 平台级/编排类
10. **groups-res**：群聊/Agent 间消息（旧 `group-*` + `spawn`）：`group` 资源（成员、coordinator、send、history、角色 admin/member），事件 `group.message` 投给成员；底层消息日志 provider 内部共享、每 agent 独立视图；`stateful:true`。
11. **agents-res**（可选）：Agent 间直接消息/发现（把 `spawn` 折进 groups 或独立）；留给后续。
12. **ops-res**（旧 ops-ext，K8s 运维）：`ops-*` services/builds/pvcs/configmaps/secrets/sandboxes；危险操作要求 maintainer + 平台 `repo:admin` 类 scope；先只读（list/get/logs/manifest）再写。

### P3 —— 低频/可延后
13. **history-res**（旧 history-*）：把会话历史检索做成资源（若 core 的上下文/消息链查询不足时）；目前 core 已能读链，优先级低。
14. **model/config 资源**（旧 `search_provider`、`model.*`、预设管理）：属于平台管理面，优先走核心管理员 API，不急于做资源。
15. **notify/webhook 桥**：把外部系统（GitHub webhook 接收端）转成 ARP Event 的可选网关（替代轮询，降延迟）；P1 之后按需。

### 横切事项（每个资源仓库都要）
- 角色模型（watcher/developer/maintainer 或按领域定义）+ `required_role/required_scope`。
- 事件：poller（ETag 条件请求）+ 订阅白名单（`watch_add/list/remove`）+ 顶层 `resource_id` 路由。
- Provision：`resource_id → role` 记录、provider 自己的持久化（磁盘/DB）与重启自恢复。
- 子资源自动授权（create 返回 `*_resource_id`）、公开文件服务用 file code 引用大内容。
- UI bundle（`ui.base`/`ui.card`/`ui.detail`）与 host-demo 槽位；测试用 `arp.NewLocalServer` + `rsdktest`。

### 建议排期（做示例的顺序）
1. workspace-res（迁移） → 2. github-res（迁移 + 真实 API 后端） → 3. web-res（最简新示例） → 4. groups-res（验证多 agent/事件/每 agent 视图） → 5. media-res → 6. playwright-res → 7. sandbox-res → 8. ops-res。
