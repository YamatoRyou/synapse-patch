# Synapse 1.166.0：HTTP 上传准入与大文件暂存优化（组合补丁竞技场）

> 本目录是独立工作副本。它从 `v1.166.0/after/` 完整复制而来，保留原有“大文件上传暂存优化补丁”，并作为第二个“HTTP 请求头阶段上传准入补丁”的唯一开发目录。
>
> **重要状态说明：** 当前目录刚建立时，源码已经包含并启用了第一项大文件暂存优化；第二项 HTTP 上传准入补丁仍处于设计与验证阶段，尚未全部实现。本 README 同时记录组合目标、实现约束和待完成事项，不把设计目标冒充为已交付功能。

## 1. 目录定位与组合规则

- 上游目标版本：Synapse `v1.166.0`。
- 上游基准 commit：`78f7dba4e36204211c9eb47795603c3a10012f2e`。
- 本目录：`v1.166.0/http-upload-admission/`。
- 原始补丁目录：`v1.166.0/after/`。
- 本目录初始内容：逐项复制 `after/` 的全部内容，包括其 README 和完整 `synapse/...` 源码树；本 README 替换副本中的原 README，以说明组合补丁。
- 后续所有第二补丁的源码修改、测试适配和新增迁移文件，都应在本目录完成。不要把本目录当作仅包含第二补丁的差异目录。

最终交付时，本目录源码代表两个补丁叠加后的状态：

1. **大文件上传暂存优化**：上传接收阶段直接写入媒体仓库同文件系统的暂存文件，成功后原子移动到正式媒体路径，避免请求临时文件到媒体仓库的第二次整文件复制。
2. **HTTP 请求头阶段上传准入**：在请求体被 Synapse 接收之前，根据已知请求体长度和用户配额预留额度；只有准入成功才允许 body 继续进入 Synapse。

两个补丁有重叠文件时必须在同一份文件上合并实现，不能把两个补丁分别从上游原版生成后互相覆盖。已知重叠文件至少包括：

- `synapse/http/site.py`
- `synapse/media/media_repository.py`

第一补丁还修改：

- `synapse/media/media_storage.py`

第二补丁可能新增或修改认证、媒体存储数据库及 schema migration 相关文件。最终文件清单必须以源码核查和实现结果为准，不能预先假定只有三个文件，也不能为了减少文件数而把不同职责强行塞入不合适的模块。

## 2. 补丁一：大文件上传暂存优化（当前源码已包含）

### 2.1 现实问题

原有上传链路先把 HTTP body 写入 Twisted 请求临时文件；媒体上传处理随后再读取整个临时文件，并把内容写入媒体仓库正式文件。数百 MiB 文件因此产生额外的整文件读取与写入，增加磁盘 I/O、线程池工作量和上传完成后的处理尾延迟。客户端可能长时间等待服务端完成存储，表现为上传耗时过长，甚至出现客户端等待超时或取消提示。

### 2.2 技术实现

**`synapse/http/site.py`**

- 新增 `StagedUploadFile`，将目标媒体上传请求体写入媒体仓库目录下的 `.incoming/`。
- 使用唯一的 `upload-*.part` 文件，避免并发上传文件名冲突。
- 每次写入时增量计算 SHA-256，避免后续为计算摘要再次完整读取文件。
- 在 HTTP headers 阶段识别指定 POST/PUT 媒体上传端点，并在 Twisted 创建请求体文件前启用暂存。
- 通过 `SynapseRequest.gotLength()` 创建暂存文件；暂存创建失败时回退到 Twisted 原有请求体存储方式。
- 通过 claim/cleanup 所有权机制协调请求连接生命周期与异步媒体处理生命周期，避免过早删除仍在使用的暂存文件。

**`synapse/media/media_repository.py`**

- 在现有媒体上传配额检查之后识别 `StagedUploadFile`。
- 通过 `claim()` 将文件清理责任移交给媒体存储层。
- 使用暂存文件接收阶段累计的 SHA-256。
- 非暂存内容继续走原有透明读取、哈希计算和 `store_file()` 路径。
- 保留原有媒体限制、哈希隔离、媒体数据库登记、缩略图和 storage provider 流程。

**`synapse/media/media_storage.py`**

- 新增 `store_staged_file()`。
- 在媒体仓库同一文件系统内使用 `os.replace()` 将暂存文件原子移动到正式媒体路径，避免再次复制整个文件。
- 继续执行 spam checker 和其他 storage providers。
- 通过最终清理逻辑处理成功、失败和已移动文件。

### 2.3 效果与边界

该补丁减少的是“请求临时文件到媒体正式文件”的第二次整文件复制，不是免除首次落盘，也不跳过媒体检查、数据库操作、缩略图或额外存储提供者。它主要降低大文件上传完成后的存储转存成本。

## 3. 补丁二：HTTP 请求头阶段上传准入（本目录的新增开发目标）

### 3.1 现实问题

Synapse 现有媒体上传限制主要在媒体上传业务处理阶段检查。到达该阶段时，HTTP 请求体通常已经由 Twisted 接收并写入请求内容文件。对于超出用户剩余额度的上传，服务端可能已经接收并落盘大量甚至全部 body，之后才返回配额错误。

这会造成几类现实问题：

- 已经注定会被配额拒绝的超大上传仍然消耗网络带宽、磁盘写入和文件清理成本。
- 多个 Element Desktop 并发上传时，如果只根据已入库媒体总量检查，每个请求可能同时看到相同的旧用量，导致并发请求共同越过额度。
- 仅在上传业务 handler 中检查，无法在 body 接收开始前阻止无额度请求继续发送数据。
- `Expect: 100-continue` 若在准入前被自动确认，客户端可能在服务端完成配额决策前就开始发送 body。

### 3.2 目标行为

第二补丁要把上传配额决策前移到 HTTP 请求头解析完成之后、请求 body 交给 Synapse 之前：

1. 识别受支持的媒体上传请求。
2. 在 headers 阶段解析请求体长度；只有明确、合法且可预先确定长度的请求才进入此准入路径。
3. 暂停 HTTP parser 和底层 TCP transport，等待异步认证及额度预留结果。
4. 根据请求携带的身份凭据识别实际配额归属用户。
5. 以原子、跨 worker 可见的方式预留本次上传额度，防止并发上传使用陈旧用量重复通过。
6. 准入成功后才允许继续接收 body；若请求带有 `Expect: 100-continue`，只能在准入成功后发送 `100 Continue`。
7. 准入失败时在 body 进入 Synapse 前终止请求并返回合适的 HTTP 错误。
8. 上传业务处理成功或失败后，按实际持久化结果提交、释放或结算 reservation，避免重复扣额和额度泄漏。

### 3.3 HTTP 接收层的关键机制

已通过 Twisted 26.10.0 的源码检查和真实 loopback TCP 实验确认以下机制：

- `LineReceiver.dataReceived()` 的解析循环受 `self.paused` 控制；仅暂停 HTTP parser 可阻止已进入 parser 的后续数据被解析。
- HTTPChannel 的 `pauseProducing()` 主要管理 producer 状态，并不等价于设置 LineReceiver 的 `self.paused`。
- 真实 TCP 测试表明，仅暂停 parser 时，transport 仍可能继续把大量 body 读入 parser buffer；因此等待准入时必须同时暂停 parser 和底层 transport。
- parser 暂停后恢复时，需要主动处理已经缓存在 parser buffer 中的数据，并防止旧请求的异步回调误恢复后续 pipeline 请求。
- 零长度请求有独立的立即完成路径，不能只依赖 parser 的 `paused` 标志；必须专门 hold 住 `allContentReceived()`。
- Synapse 的 `allContentReceived()` 会进入请求分发，因此必须保证它只在准入成功后执行。
- Synapse/Twisted 的父类 header 处理可能自动发送 `100 Continue`，所以不能在准入前无条件调用父类完整流程。

这些实验确认了暂停与恢复的底层可行性，但不等于生产准入补丁已经实现或通过全部兼容性测试。

### 3.4 身份认证与配额归属

请求头阶段尚未经过 Twisted `Request.requestReceived()` 的完整 URI/query 参数解析，因此不能直接假设 `request.args` 已经存在。准入预检需要按 Twisted 兼容语义解析 query 参数，并处理 Authorization header 与 query token 冲突等情况。

认证预检必须兼容 Synapse 的不同认证后端：

- InternalAuth 的 token 读取和有效性检查。
- MAS delegated auth 的 token introspection、scope 和 device 校验。
- Application Service token、sender、puppeted user 及其 IP whitelist fallback 行为。

预检应得到最终的有效用户身份（包括 Appservice puppeting 后的目标用户），用于额度归属；但不能简单提前调用完整 `get_user_by_req()`，因为现有认证流程可能写入 client IP 记录、更新 token 使用时间，且包含 endpoint 特定的 locked/expired/guest 策略。正式请求处理阶段仍应执行原有完整认证与授权。

### 3.5 Reservation 与并发一致性

额度预留不能只放在单个 Python worker 的内存字典中。Synapse 可能有多个 worker/进程，内存状态无法提供跨进程原子性，也无法可靠处理进程重启。

设计目标是采用数据库持久化 reservation，并在数据库事务中协调：

- 同一用户、同一配额时间窗口内的已使用额度。
- 尚未完成的上传 reservation。
- 本次请求的 Content-Length。
- 每文件最大上传限制和总窗口限制。
- reservation 的唯一 ID、状态、过期时间和幂等结算。

并发请求必须通过数据库事务/锁定或等价原子机制完成“读取用量 + 检查 + 建立 reservation”，避免两个请求同时基于同一旧用量通过。

持久化 reservation 表只保存三个状态：

- `reserved`：额度已占用，上传尚未完成。
- `committed`：媒体元数据与 reservation 已在同一数据库事务中提交。
- `released`：上传失败、取消或过期，额度不再占用。

body 接收中、媒体文件写入中等阶段属于 HTTP request 生命周期状态，不应伪装成数据库 reservation 状态。

媒体元数据登记与 reservation 结算必须在同一个事务内完成。新媒体插入或现有媒体更新成功时，将 reservation 设为 `committed` 并记录 media_id；如果实际 media_length 与预留字节数不一致、reservation 已过期或状态已终止，则整个媒体元数据事务回滚。这样不会出现“媒体记录已提交但 reservation 仍处于 reserved”的数据库崩溃窗口，也不需要通过检查 media_id 是否存在来猜测结算状态。

不能把 TCP 连接断开一概视为释放：如果业务已经完成媒体元数据提交，reservation 已经是 committed；否则才可以释放 reserved reservation。媒体文件与数据库事务不具备跨文件系统原子性，文件已移动但数据库事务失败时可能留下孤立文件，后续业务接线必须明确清理责任。

### 3.6 与补丁一的合并要求

两个补丁必须作为一条连续上传链路工作：

- HTTP 准入在请求 body 开始进入 Synapse 前完成。
- 准入成功后，原有 `StagedUploadFile` 仍然负责接收 body，并继续增量计算 SHA-256。
- 准入失败时，不应创建或留下无用的暂存文件；若 header 初始化已经创建暂存文件，则必须保证拒绝路径可靠清理。
- 现有媒体上传业务配额检查必须与 reservation 语义协调：不能预留成功后又被原有逻辑按未计入 reservation 的旧用量错误拒绝，也不能为了避免重复检查而跳过现有用户限制语义。
- 媒体存储仍然通过现有 `store_staged_file()` 原子移动路径提交文件。
- reservation 的最终提交/释放必须与媒体存储和数据库登记结果一致。

因此，`site.py` 和 `media_repository.py` 的修改必须直接在本目录现有暂存优化实现上增量合并；不能用从上游原版单独生成的第二补丁文件覆盖它们。除非源码核查证明必要，否则不应改动 `media_storage.py` 已有原子移动实现。

## 4. 当前实验验证记录与边界

截至 2026-12-06，第二补丁的数据库阶段已加入以下实现（尚待目标环境测试）：

- `SCHEMA_VERSION` 从 95 提升到 96，`SCHEMA_COMPAT_VERSION` 保持 84。
- 新增 `local_media_upload_reservations` 表及用户/状态/到期索引。
- 新增 reservation 创建、续租、释放、过期清理接口；创建时支持同时检查 Synapse 的全部 `media_upload_limits` 时间窗口，空限制列表仍持久化 reservation。`MediaRepository` 已接入每 5 分钟一次的过期清理调度。
- PostgreSQL 使用 `users` 用户行 `FOR UPDATE`；SQLite 先执行针对用户行的 no-op `UPDATE` 取得写锁，再读取额度和写入 reservation。
- 新媒体登记或现有媒体更新可选择在同一事务内结算 reservation；实际 `media_length` 必须与预留字节数一致，且 reservation 尚未过期，否则整个媒体元数据事务回滚。异步 PUT 填充预留 media ID 时同步刷新 `created_ts`，使上传完成后的媒体进入正确的滚动配额窗口。
- 额度计算对每个时间窗口分别统计已登记媒体，并将所有仍有效的 reservation 计入每个窗口（即使上传跨过窗口起点）；不使用 `media_id` 是否存在作为结算依据，避免长上传、占位记录和更新旧媒体造成提前释放。
- 新增 `synapse/tests/storage/test_media_upload_reservations.py`，覆盖多窗口额度、跨窗口长上传 reservation、并发 reservation、续租/释放、过期清理及媒体登记原子结算；已纳入 Trial 测试；目标 PostgreSQL 并发验证仍未执行。

这部分尚未通过 Synapse 完整单元测试或 PostgreSQL 并发测试，不能视为已验收。

目前已完成的底层验证包括：

- parser-only 暂停与恢复实验。
- parser + TCP transport 双暂停与恢复实验。
- 真实 loopback TCP 大 body 测试，验证等待期间不再持续向 HTTPChannel 交付 body；恢复后 body 完整且 SHA-256 一致。
- 多组畸形 Content-Length、重复 Content-Length、Content-Length 与 Transfer-Encoding 冲突的真实 wire-level 测试；已测场景没有进入 Synapse 的 headers-complete/body 接收路径。
- Synapse 1.166.0 的 SynapseProtocol、SynapseRequest、SynapseSite、InternalAuth、MAS auth 及媒体上传业务路径源码检查。

上述结果属于机制验证和源码分析。HTTP gate、零长度请求、Expect 处理、请求队列保护、拒绝响应和 POST/PUT 业务接线已加入当前补丁；仍需在完整 Synapse 1.166.0 环境执行回归，并补充目标 PostgreSQL 的并发与故障注入验证。

## 5. 预期解决的问题

两个补丁组合后的目标是同时解决上传链路的两个不同阶段问题：

| 阶段 | 原有问题 | 对应补丁 |
| --- | --- | --- |
| body 接收之前 | 超额度请求仍可能发送并落盘大量 body；并发请求可能因陈旧用量同时通过 | HTTP 请求头阶段上传准入与 reservation |
| body 接收期间 | 大文件请求体需要写入请求临时文件 | 大文件上传暂存优化 |
| body 接收完成后 | 请求临时文件再完整复制到媒体仓库，增加 I/O 和尾延迟 | 同文件系统暂存 + `os.replace()` 原子移动 |
| 多请求并发 | 单纯按已入库用量判断，不能覆盖尚未完成的并发上传 | 数据库持久化、原子 reservation（已接入 HTTP gate，待测试） |

最终预期收益：

- 在 body 接收前拒绝无额度或超出单文件上限的请求，减少无效网络接收和磁盘写入。
- 对并发上传提前占用额度，避免多个请求共同突破同一用户配额。
- 对获准的大文件继续使用暂存优化，减少上传完成后的第二次整文件复制。
- 降低大文件上传对磁盘 I/O、临时空间和线程池的额外压力。
- 缩短上传完成后的处理尾延迟，降低客户端因等待过长而出现超时/取消提示的可能性。

这些是设计目标，不是未经基准测试即可承诺的固定性能百分比。

## 6. 预计涉及的源码与新增文件

已加入竞技场的完整源码文件（均位于本补丁目录的 `synapse/` 子树）：

- `synapse/http/site.py`：HTTP headers 阶段 gate、parser/transport 暂停与恢复、请求生命周期。
- `synapse/api/auth/__init__.py`、`base.py`、`internal.py`、`mas.py`：完整认证模块副本及只读预检入口。
- `synapse/rest/media/upload_resource.py`：POST/PUT 接入 reservation，结束时释放未提交 reservation。
- `synapse/media/media_repository.py`：reservation 模式跳过旧用量快照检查，并把 reservation ID 传入媒体元数据写入。
- `synapse/media/media_storage.py`：沿用第一补丁的大文件暂存实现；未从上游原版覆盖。
- `synapse/storage/databases/main/media_repository.py`：reservation、续租、释放、过期清理及媒体元数据原子结算。
- `synapse/storage/schema/__init__.py`：schema version 96。
- `synapse/storage/schema/main/delta/96/01_http_upload_admission.py`：reservation 表与索引。

测试文件：

- `synapse/tests/api/test_auth_preflight.py`：11 项认证预检测试。
- `synapse/tests/http/test_upload_admission.py`：24 项 HTTP wire-level 准入测试。
- `synapse/tests/storage/test_media_upload_reservations.py`：8 项 reservation 存储层测试。

目前合计 43 项测试已写入竞技场。上一轮临时合并树 Trial 运行结果为 43 tests：19 successes、11 failures、13 errors。随后已修复同步拒绝后仍进入零长度请求分派、HTTP 测试夹具依赖公开注册/登录、Twisted `Request.content` 断言不正确，以及 reservation 清理调度间隔类型错误。**这些修正后的当前版本尚待重新运行**；目标 PostgreSQL 并发验证也尚未执行。测试数量不代表通过数量。

在完整 Synapse 1.166.0 源码根目录叠加本补丁后，可集中运行这三组测试（当前测试 harness 默认使用 Synapse 测试数据库；这不替代目标 PostgreSQL 并发验证）：

```bash
python -m twisted.trial \\
  synapse.tests.api.test_auth_preflight \\
  synapse.tests.http.test_upload_admission \\
  synapse.tests.storage.test_media_upload_reservations
```

## 7. 安全、兼容性和失败处理要求

- 不得在请求准入前发送 `100 Continue`。
- 对缺少 Content-Length、chunked 或无法确定长度的请求，应明确拒绝或采用经过论证的安全路径；不得假装已知最终 body 大小。
- 必须覆盖重复/冲突 Content-Length、Transfer-Encoding 冲突、畸形长度、超单文件上限、超总额度等情况。
- 拒绝路径必须正确生成响应并关闭/收敛连接状态，不能手动伪造 `requestDone()` 或破坏 Twisted pipeline 队列。
- 异步回调必须绑定原请求身份和连接生命周期，防止迟到的旧回调恢复后续请求。
- 连接断开时取消或失效 pending admission，但 reservation 的最终处理必须依据实际文件和数据库提交阶段。
- 正常请求仍需执行 Synapse 原有认证、授权、媒体限制和安全检查。
- 非目标上传请求应保持原有行为。
- 不得把实验室模拟通过等同于生产环境已验证。

## 8. 开发约定

1. 本目录是第二补丁唯一工作区；原 `after/` 不作为第二补丁开发目录。
2. 所有与第一补丁重叠的修改必须在现有暂存优化代码上合并。
3. 每次实现前核对 Synapse `v1.166.0` 的实际源码和 Twisted 26.10.0 行为。
4. 优先批量设计和测试，避免将验证拆成大量零碎交互。
5. 未经明确授权，不修改生产 Synapse 容器中的源码，也不把未验证实现发布为正式补丁。
6. 只有在第二补丁实现、迁移、并发、生命周期和回归测试完成后，才能将本 README 中“待实现/设计目标”更新为“已实现/已验证”。

## 认证预检层与 HTTP gate（已加入竞技场，尚待目标环境测试）

截至本次提交，已在 `synapse/api/auth/` 下加入完整 Synapse 1.166.0 认证模块副本，并增加上传预检入口：

- `BaseAuth.get_user_by_req_for_upload_preflight()` 临时提供 Twisted 兼容的 query args，复用 Authorization/Bearer token 和 Appservice 身份解析；无论成功或异常都会恢复原始 `request.args`。
- 预检不调用 `_record_request()`，不设置 `request.requester`。
- `InternalAuth` 将 token 查询抽取为共用实现；正式请求仍更新 token 使用时间，预检不会调用 `mark_access_token_as_used()`。opaque token 的有效期检查和 guest macaroon 验证保持原逻辑。
- `MasDelegatedAuth` 的预检入口复用原 introspection、active、scope、用户名及设备检查。
- `parse_query_args_for_upload_preflight()` 使用 Twisted 自身的 `parse_qs(query, 1)`，与 `Request.requestReceived()` 的 byte query parsing 保持一致。
- 新增 `synapse/tests/api/test_auth_preflight.py`（11 项）、`synapse/tests/http/test_upload_admission.py`（24 项）及 `synapse/tests/storage/test_media_upload_reservations.py`（8 项），合计 43 项。上一轮 Trial 的结果及当前修正后的待复测状态见上文。

认证预检 API 已由 `SynapseProtocol.allHeadersReceived()` 调用：目标上传请求在 headers 阶段暂停 parser 与 TCP transport，验证 Content-Length、认证身份、模块大小回调及异步 PUT 的目标媒体归属，并创建 reservation；准入成功后才进入 Twisted 原有 headers/body 流程。`Expect: 100-continue` 因而只会在准入后由 Twisted 发送。缺少 Content-Length、Transfer-Encoding、非支持 Expect、超单文件上限及超 quota 请求会在 body 接收前拒绝。

reservation 已传递到 POST/PUT 上传业务层，并在 `store_local_media` / `update_local_media` 的媒体元数据事务中原子结算；采用 reservation 的上传跳过原有只读用量检查，避免并发请求在前一个 reservation 结算后被重复计算。请求失败或在 body 接收前断开时会释放，上传 body 接收期间及媒体存储/数据库结算期间均每 5 分钟续租，直到请求处理结束；后台每 5 分钟清理过期 reservation。以上代码已在临时合并树执行过上一轮 Trial，但当时未通过；当前修正版本尚未重新运行。目标 PostgreSQL 并发、故障注入和完整回归仍未验收，因此不能标记为通过或生产可用。
