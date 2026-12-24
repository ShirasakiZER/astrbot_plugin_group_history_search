# 更新日志

本文件记录 `astrbot_plugin_group_history_search` 的主要版本变更。

## [1.0.1] - 2026-12-24

### 修复与改进
- 彻底移除 Python 内置 `logging` 模块依赖，统一使用 `from astrbot.api import logger`（符合 AstrBot 插件市场审核规范）。
- 黑名单模式包含任意非法群号时改为失败关闭（暂停采集）并在管理指令中直接展示配置告警，降低误配置风险。
- 规范化群号输入：支持全角数字（如 `５２９`）、前导零（如 `0529`）及中英文逗号分隔粘贴，统一转为标准十进制正整数。
- 统一文档与包元数据中的开源许可证标识为 `GNU AGPL-3.0-or-later`。

## [1.0.0] - 2026-12-24

### 新增功能
- 注册独立命名的 LLM 工具 `search_group_history`，仅查询本地 SQLite 缓存（可选 0–5 秒短等待），彻底规避 120 秒工具超时。
- 基于 SQLite（WAL + 可选 FTS5 trigram）实现群消息本地缓存、`(group_id, seq)` 去重与显式 `coverage` 覆盖区间管理，避免空洞被误标为完整覆盖。
- 实现后台按需回填 worker：按 `message_seq` + 显式 `count`（2–200）翻页、单群单飞、每轮页数/耗时预算让出、持久化游标支持进程重启或强杀后自动断点续传；针对 OneBot 适配器未就绪场景自动退避保活重试。
- 支持 `group_filter_mode`（白名单 / 黑名单）与 `enabled_groups` 群过滤，停用群的既有任务在请求前、重试前和落库前均自动拦截取消。
- 支持实时群消息被动入库（`live_capture`），并提供 `/群记录 状态`、`/群记录 补`、`/群记录 清理`（仅机器人管理员）管理指令。
- 通过 AstrBot v4.30.5 + NeroNet 2.3.3 真机验收（T1–T8）与 GitHub Actions CI（Python 3.11 / 3.12）。
