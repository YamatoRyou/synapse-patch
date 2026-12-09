# Synapse 1.167.0 staged upload 与 HTTP 上传准入补丁（after）

## 1. 目录定位与版本基准

本目录保存针对 Synapse **v1.167.0** 移植和验证的 HTTP 上传准入、额度预留及 staged upload 补丁源码。

- 本目录：`v1.167.0/after/`
- 补丁源码根目录：`v1.167.0/after/synapse/`
- 上游项目：[element-hq/synapse](https://github.com/element-hq/synapse)
- 上游版本：[v1.167.0](https://github.com/element-hq/synapse/tree/v1.167.0)
- 当前归档用途：源码审查、版本对照和移植记录；不是可直接覆盖其他 Synapse 版本的通用补丁包。

`before/` 保存对应上游版本的原始源码基准；本目录只保存补丁后的源码和本项目测试。不要将本目录中的文件误认为 Synapse 上游 v1.167.0 自带文件。

## 2. 补丁目的

本补丁围绕媒体上传链路处理三个相互关联的问题：

1. **上传准入发生得太晚。** 如果只在上传 Servlet 已经开始处理请求体后才检查认证和额度，大请求体可能已经被接收并写入临时存储；并发上传也可能同时基于相同的历史用量获得准入。
2. **并发上传需要占用额度。** 只统计已登记媒体的实际大小，无法反映尚未完成的上传。多个并发请求可能因此重复使用同一份剩余额度。
3. **请求体与正式媒体文件之间存在额外搬运。** 常规请求体先写入临时文件，后续媒体存储再复制到正式媒体目录，会增加整文件读写。

补丁在 HTTP 请求体接收阶段增加上传预检和 reservation，并让适用的上传请求体直接写入媒体仓库文件系统内的暂存文件。媒体存储层随后提交该暂存文件，减少从请求临时文件到正式媒体文件的额外整文件复制。

补丁不绕过 Synapse 正常媒体上传业务逻辑。上传 Servlet、媒体大小及配额复核、媒体安全检查、媒体元数据登记和后续处理仍由 Synapse 正常链路负责。

## 3. 文件清单与职责

### 3.1 修改的 Synapse 源码

| 文件 | 职责 |
| --- | --- |
| `synapse/api/auth/__init__.py` | 接入上传预检所需的认证入口。 |
| `synapse/api/auth/base.py` | 提供认证基类层面的上传预检支持。 |
| `synapse/api/auth/internal.py` | 实现 InternalAuth 上传预检认证，并补齐锁定账户、账户有效期和 guest 状态检查；保留 appservice 对锁定/过期检查的既有豁免。 |
| `synapse/api/auth/mas.py` | 适配 MAS 委托认证的上传预检令牌解析。 |
| `synapse/http/site.py` | 在 HTTP 请求体接收阶段识别上传请求、执行预检、管理 reservation 与 staged request body，并处理连接断开及请求生命周期收尾。 |
| `synapse/media/media_repository.py` | 将 staged file 和 reservation 接入媒体仓库上传流程。 |
| `synapse/media/media_storage.py` | 接管暂存文件、提交到正式媒体路径，并负责接管后的暂存文件清理。 |
| `synapse/rest/media/upload_resource.py` | 将预检得到的 reservation 信息传递给媒体上传处理流程，并处理请求结束时尚未提交的 reservation。 |
| `synapse/storage/databases/main/media_repository.py` | 实现 reservation 的创建、额度计算、续期/过期处理、提交与释放，以及媒体元数据登记时的事务协作。 |
| `synapse/storage/schema/__init__.py` | 将 schema 版本推进至 97，并登记对应迁移。 |

### 3.2 新增数据库迁移

`synapse/storage/schema/main/delta/97/01_http_upload_admission.py`

创建媒体上传 reservation 所需的数据表和索引。该迁移逻辑从 v1.166.0 补丁中的 delta 96 迁移移植而来；在 v1.167.0 中使用 delta 97 编号。迁移文件内容与 v1.166.0 补丁对应文件相同，不能因此将其视为 Synapse 上游自带迁移。

### 3.3 新增测试

| 文件 | 覆盖重点 |
| --- | --- |
| `tests/api/test_auth_preflight.py` | 上传预检认证，包括 InternalAuth 账户状态检查及 appservice 豁免行为。 |
| `tests/http/test_upload_admission.py` | HTTP 上传准入、拒绝响应、请求生命周期、reservation 续期和断连行为。 |
| `tests/media/test_staged_upload.py` | staged upload 文件接管、提交失败和清理行为。 |
| `tests/storage/test_media_upload_reservations.py` | reservation 的数据库状态、提交、释放和额度相关行为。 |

这些测试由本补丁项目新增或维护，不是上游 v1.167.0 原有测试文件。测试路径采用 Synapse 仓库根目录下的 `tests/` 布局。

## 4. HTTP 预检与 reservation

### 4.1 请求体接收前的预检

HTTP 层识别受支持的媒体上传请求，在请求体完整接收前执行上传准入。预检使用认证模块解析请求身份，并检查请求声明的长度及适用的上传限制。

预检通过后创建 reservation，并将预检结果和 reservation 标识关联到请求上下文，供后续上传处理使用。预检拒绝则由 HTTP 层直接返回错误响应，不继续将该请求体交给正常媒体上传流程。

预检不是独立的弱化认证机制：不能仅凭客户端提交的用户 ID 等未验证字段创建 reservation。后续上传 Servlet 仍执行正常业务检查。

### 4.2 Reservation 生命周期

Reservation 表示已经准入、但尚未完成媒体登记的上传字节数。它使并发额度计算能够考虑正在进行中的上传，而不只是已经写入媒体表的文件。

主要状态流转：

```text
请求通过预检
    |
    v
 reserved
    |
    +---- 媒体元数据成功登记 ----> committed
    |
    +---- 请求失败或未完成 ------> released
```

已过期的 reservation 不再作为有效占用；其状态和清理由存储层生命周期逻辑处理。释放操作需要能够安全应对重复调用。

### 4.3 断连后的续期和收尾

HTTP 连接断开不等于上传 handler 或媒体存储工作已经结束。连接断开时，如果请求仍在处理且 reservation 尚未完成，代码会保留必要的请求引用并继续续期，避免后台媒体处理尚未结束时 reservation 提前过期。

请求生命周期在 handler 真正结束后统一收尾：停止续期，并对尚未提交的 reservation 执行后台释放。若媒体登记已经在数据库事务中提交 reservation，后续释放逻辑不会将已提交记录错误地回退。

## 5. Staged upload 文件生命周期

对于启用 staged upload 的请求，HTTP 层将请求体写入媒体仓库文件系统内的暂存文件。暂存文件由请求层创建并持有；当媒体仓库调用 `claim()` 接管后，清理责任转移给媒体存储层。

主要流程：

```text
HTTP 层接收请求体
    |
    v
写入媒体仓库暂存文件
    |
    v
上传 Servlet 执行正常业务校验
    |
    v
MediaRepository 接管 staged file
    |
    v
MediaStorage 提交到正式媒体路径
    |
    v
媒体安全检查及 provider 处理
    |
    v
数据库登记媒体元数据并提交 reservation
```

关键清理边界：

- 暂存文件创建失败时，HTTP 层可回退到 Twisted 原有请求体存储路径。
- 暂存文件尚未被媒体仓库接管时，由请求层负责清理。
- 媒体存储层接管后，由媒体存储层负责清理暂存文件。
- 路径生成、provider 检查或提交等接管后的操作发生异常时，仍应进入媒体存储层的清理路径。
- 文件删除属于尽力而为操作；文件系统权限、磁盘故障等原因仍可能导致删除失败并产生 warning。

## 6. 数据库事务与文件系统提交边界

**数据库事务不包含文件系统操作。** 当前实现的顺序是：

1. staged file 被提交到正式媒体路径；
2. 媒体安全检查及相关 provider 处理；
3. 数据库事务登记或更新媒体元数据，并在同一事务中提交对应 reservation。

媒体元数据写入与 reservation 提交在数据库事务内协作：事务失败时，两者一起回滚；成功时，两者一起提交。

但正式媒体文件的提交发生在数据库事务之外。因此，如果正式文件提交成功而后续媒体元数据事务失败，正式文件可能残留。这个文件系统与数据库之间的边界并非本补丁新引入：上游原有媒体存储流程同样先写入正式媒体文件，再登记数据库元数据。

本补丁没有引入跨文件系统/数据库的补偿事务。尤其是覆盖已有媒体 ID 的场景，盲目在数据库失败后删除正式目标文件可能误删既有数据，不应将其作为通用回滚方式。

缩略图等后续处理失败也不等同于上传文件和媒体元数据未提交；应按其实际处理阶段判断状态。

## 7. 关键生命周期修复

本版本移植和后续审查重点包括：

- **请求断开后继续持有 reservation：** 连接关闭时，若 handler 仍在处理且 reservation 仍处于有效的未完成状态，续期逻辑继续运行。
- **请求结束与 handler 完成解耦：** `finish()` 不会在 handler 仍处于 processing 时提前结束 reservation 生命周期；processing 收尾路径负责最终清理。
- **断连期间后台存储不被提前取消：** 测试覆盖客户端断开后 staged upload commit 仍继续完成的情况。
- **staged file 路径生成异常清理：** 路径生成及后续接管操作处于清理保护范围内，避免路径生成失败时遗留暂存文件。
- **staging 文件关闭失败后的清理：** 请求断连时，即使缓冲文件 flush/close 抛出 `OSError`，仍独立尝试删除未接管的暂存文件；关闭和删除失败分别记录 warning。
- **InternalAuth 预检安全检查：** 预检复用认证基类入口，并补齐锁定账户、过期账户和 guest 检查；appservice 的锁定/过期豁免保持不变，guest 仍被拒绝。
- **reservation 与媒体登记原子提交：** 在同一个数据库事务中登记媒体元数据并提交 reservation。

## 8. 测试与验证记录

以下结果来自 Synapse v1.167.0 Docker 测试环境中的实际运行记录。

### 8.1 源码编译

在本轮最终修复同步到测试目录后执行：

```text
python3 -m compileall -q synapse tests
```

结果：通过。

### 8.2 完整测试套件（此前记录，非本轮最终修复版本）

此前在本轮最终 staging 文件关闭失败清理修复同步前，执行过完整 Trial 测试：

```text
trial tests

Ran 5929 tests in 2057.347s
PASSED (skips=215, successes=5714)
```

该记录仅作为历史测试结果保留；它不覆盖当时尚未同步的最终 `site.py` 和 `test_upload_admission.py` 修改。

### 8.3 Ruff 静态检查与格式化

在 Synapse v1.167.0 Docker 测试环境中，使用 Ruff **0.14.6**（版本依据上游 `pyproject.toml` 的 dev dependency group）对完整 trial 源码树执行检查：

```text
ruff check --output-format=concise .
All checks passed!
```

Ruff check 有 3 条既存 noqa 警告，位于上游文件 `synapse/types/state.py:40`、`synapse/app/__init__.py:33` 和 `synapse/config/key.py:403`；没有 lint errors。未为消除这些上游旧注释警告而修改无关文件。

首次格式检查发现 7 个补丁涉及文件需要格式化。使用同一 Ruff 版本及上游项目配置格式化后，再次执行：

```text
ruff format --check .
1035 files already formatted
```

随后重新执行全量测试。格式化操作发生在 NAS trial 工作副本；本 README 记录的测试结果对应该格式化后的 trial 树。

### 8.4 最新完整测试套件（格式化后）

在上述 Ruff 格式化完成后，从 Synapse 仓库根目录运行：

```text
trial tests

Ran 5930 tests in 2055.478s
PASSED (skips=215, successes=5715)
```

结果：
- 测试总数：5,930
- 成功：5,715
- 跳过：215
- 失败或错误：0
- 用时：2,055.478 秒（约 34 分 15 秒）

这是本轮最终 staged upload 清理修复和 Ruff 格式化后的全量测试结果。215 项 skip 包含 PostgreSQL 或其他特定运行条件相关测试；本次没有完成 PostgreSQL 专项测试覆盖，不能将其表述为 PostgreSQL 后端全量通过。

此前在本轮最终 staging 文件关闭失败清理修复同步前，执行过完整 Trial 测试：

```text
trial tests

Ran 5929 tests in 2057.347s
PASSED (skips=215, successes=5714)
```

结果：
- 测试总数：5,929
- 成功：5,714
- 跳过：215
- 失败：0
- 用时：约 34 分 17 秒

**该全量测试记录不覆盖本轮最终的 `site.py` 和 `test_upload_admission.py` 修改，不能作为当前工作分支最终状态的全量测试通过证明。** 本轮没有为这次修复重新运行全量测试。

### 8.5 最新定向回归测试

在本轮最终修复同步后，按以下顺序运行五组测试：

```text
trial \
  tests.api.test_auth_preflight \
  tests.media.test_staged_upload \
  tests.media.test_media_storage \
  tests.http.test_upload_admission \
  tests.storage.test_media_upload_reservations

Ran 178 tests in 42.268s
PASSED (successes=178)
```

结果：178 项成功，0 失败，0 跳过。

另行验证了整个 `UploadAdmissionAcceptedHTTPTestCase`（16 项）和此前出现 logcontext sentinel 错误的断连期间 staged upload commit 单项测试；两者均通过。四模块组合回归也通过（170 项）。早期一次五模块组合运行曾出现 1 项 logcontext sentinel 错误，但该单项独立运行、整个测试类、四模块组合及随后完整五模块组合均通过，未能稳定复现。

### 8.6 验证限制

- 此前完整测试中的 215 项 skip 包含依赖 PostgreSQL 或特定运行条件的场景。因此，不能将此前全量结果表述为 PostgreSQL 专项测试全部通过。
- 官方 Synapse Docker 测试镜像未安装 Ruff，本次没有执行 Ruff 静态检查。
- 测试日志证明了对应测试命令及结果，但日志本身没有打印 Git commit SHA；因此不应将日志描述成独立证明了某个 SHA 的构建产物。
- 最新 178 项定向测试只代表上述 v1.167.0 Docker 测试环境和实际执行范围，不等于对所有部署环境、数据库后端或升级路径的覆盖保证。
- 本 README 记录的是已提供的测试日志，不代表本次文档提交后重新运行了测试。

## 9. 与 v1.166.0 补丁的关系

本目录是面向 Synapse v1.167.0 的独立移植归档，不是将 v1.166.0 文件原样覆盖到新版本。

移植时保留了补丁自身的上传预检、reservation 和 staged upload 机制，并根据 v1.167.0 上游源码调整相关实现。数据库迁移从 delta 96 调整为 delta 97；测试文件改用上游仓库根目录的 `tests/` 布局。新增测试及迁移文件属于本补丁项目，不是 Synapse 上游 v1.167.0 新增文件。

升级或再次移植时，仍需以目标版本的上游源码为基准，重新检查 HTTP/Twisted 请求生命周期、认证接口、媒体存储调用关系和 schema migration。

## 10. 许可与来源

本目录中的 Synapse 上游源码保留其原有版权和许可声明。新增或修改内容应结合各文件头部声明及仓库许可文件判断。Synapse 上游采用 AGPL-3.0-or-later；使用、修改或再分发时应遵守适用的许可义务。
