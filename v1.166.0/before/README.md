# before：Synapse 官方原始源码

本目录保存 **Synapse 1.166.0 官方发布版本中、尚未应用本仓库补丁的原始源码**，作为同版本补丁目录的对照基准。

## 上游来源

- 上游仓库：[element-hq/synapse](https://github.com/element-hq/synapse)
- 发布 Tag：[`v1.166.0`](https://github.com/element-hq/synapse/tree/v1.166.0)
- Tag 指向的 commit：[`78f7dba4e36204211c9eb47795603c3a10012f2e`](https://github.com/element-hq/synapse/commit/78f7dba4e36204211c9eb47795603c3a10012f2e)

## 归档文件

本目录按上游仓库的目录结构保存以下 10 个官方源码文件：

| 本目录中的文件 | 上游仓库原始路径 |
| --- | --- |
| `synapse/api/auth/__init__.py` | `synapse/api/auth/__init__.py` |
| `synapse/api/auth/base.py` | `synapse/api/auth/base.py` |
| `synapse/api/auth/internal.py` | `synapse/api/auth/internal.py` |
| `synapse/api/auth/mas.py` | `synapse/api/auth/mas.py` |
| `synapse/http/site.py` | `synapse/http/site.py` |
| `synapse/media/media_repository.py` | `synapse/media/media_repository.py` |
| `synapse/media/media_storage.py` | `synapse/media/media_storage.py` |
| `synapse/rest/media/upload_resource.py` | `synapse/rest/media/upload_resource.py` |
| `synapse/storage/databases/main/media_repository.py` | `synapse/storage/databases/main/media_repository.py` |
| `synapse/storage/schema/__init__.py` | `synapse/storage/schema/__init__.py` |

## 完整性与用途

以上文件均以 Synapse 上游 `v1.166.0` Tag 为唯一来源，归档内容保留上游原始实现，不包含本项目的补丁逻辑。文件清单对应 `after2/synapse/` 中实际涉及的上游源码文件；仅保留上游原本存在的文件。

**本目录不收录补丁新增文件**，包括数据库迁移文件 `synapse/storage/schema/main/delta/96/01_http_upload_admission.py`，也不收录 `after2` 中新增的测试文件。它们不是上游 `v1.166.0` 的原始源码。

本目录主要用于：

- 对照补丁前后的源码实现；
- 使用 diff 工具审查具体修改；
- 在后续 Synapse 版本升级时，确认补丁所依赖的上游代码变化。

需要查看补丁后的实现，请对照同版本目录下的 `after2/synapse/`。本目录中的文件应始终保持为上游原始版本，不得用补丁后的文件覆盖。
