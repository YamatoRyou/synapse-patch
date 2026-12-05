# before：Synapse 官方原始源码

本目录保存 **Synapse 1.166.0 官方发布版本中、尚未应用本仓库补丁的原始源码**，作为 `after/` 补丁版本的对照基准。

## 上游来源

- 上游仓库：[element-hq/synapse](https://github.com/element-hq/synapse)
- 发布 Tag：[`v1.166.0`](https://github.com/element-hq/synapse/tree/v1.166.0)
- Tag 指向的 commit：[`78f7dba4e36204211c9eb47795603c3a10012f2e`](https://github.com/element-hq/synapse/commit/78f7dba4e36204211c9eb47795603c3a10012f2e)

## 归档文件

本目录按上游仓库的目录结构保存以下三个文件：

| 本目录中的文件 | 上游仓库原始路径 |
| --- | --- |
| `synapse/http/site.py` | `synapse/http/site.py` |
| `synapse/media/media_repository.py` | `synapse/media/media_repository.py` |
| `synapse/media/media_storage.py` | `synapse/media/media_storage.py` |

## 完整性与用途

归档时，以上文件均从上游 `v1.166.0` Tag 对应的源码取得。写入本仓库后，又分别读取归档文件，并与上游对应文件的完整内容逐一比较；三份文件的内容均完全一致。

这里保存的是**未修改的上游基准文件**，不包含本项目的补丁逻辑。需要查看补丁后的实现，请对照同版本目录下的 `after/synapse/`。

本目录主要用于：

- 对照补丁前后的源码实现；
- 使用 diff 工具审查具体修改；
- 在后续 Synapse 版本升级时，确认补丁所依赖的上游代码变化。

除本 README 外，请勿在此目录中放入补丁后的文件，以免混淆原始基准与修改版本。
