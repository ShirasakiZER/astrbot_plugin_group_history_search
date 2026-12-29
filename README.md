# astrbot_plugin_group_history_search

给 AstrBot 中的 LLM 装上 QQ 群聊记忆：**本地 SQLite 缓存 + 后台按需补数 + 断点续传**，查询秒回不超时。

> 仅支持 `aiocqhttp`（OneBot v11）平台。已在 **NeroNet ≥ 2.3.3** 完成全套真机验收；同时按通用 `get_group_msg_history` 协议兼容 **NapCat**、**LLOneBot** 等支持 `message_seq` 的 OneBot v11 实现（缺 `message_seq` 时自动退回内存 `message_id` 翻页）。

---

## 核心特性

- **工具调用永不阻塞**：`search_group_history` 只读取本地 SQLite（可选 0–5 秒短等待），绝不直接同步翻页，彻底规避 AstrBot 120 秒工具超时。
- **显式覆盖区间（不靠 MIN/MAX 推断）**：独立 `coverage` 表记录已完整抓取的时间窗口，失败或中断绝不写入伪覆盖，避免历史空洞被永远跳过。
- **后台按需回填 + 自动预热 + 断点续传**：活跃群自动低优先级预热近期历史并定时增量补齐，减少首次查询等待；用户查询与手动补拉高优先级插队；按 `message_seq` + 显式 `count`（默认 200）翻页，单群单飞、每轮有页数/耗时预算，重启 AstrBot 后从持久化游标续跑。
- **实时入库**：监听群消息事件直接写入本地库，减少后续回填压力。
- **零第三方运行依赖**：仅使用 Python 标准库（`sqlite3`、`asyncio`、`zoneinfo` 等），在支持的 SQLite 版本上自动启用 FTS5 trigram 中文子串检索，否则平滑回退 `LIKE`。

---

## 安装

### 方式一：AstrBot 插件市场

在 AstrBot WebUI 插件市场搜索 **群聊记录查询**（`astrbot_plugin_group_history_search`）直接安装。

### 方式二：手动从 GitHub 安装

在 AstrBot WebUI 的 **插件管理 → 手动安装插件** 中填入仓库地址：

```text
https://github.com/ShirasakiZER/astrbot_plugin_group_history_search
```

---

## LLM 工具：`search_group_history`

插件向 LLM 注册工具 `search_group_history`（独立命名，避免与同类插件冲突），仅限查询**当前所在 QQ 群**：

| 参数 | 类型 | 说明 |
|---|---|---|
| `query` | `string` | 可选，关键词（支持中文子串匹配） |
| `start` | `string` | 可选，起始时间，支持 ISO 8601（如 `2026-12-23`、`2026-12-23T10:00:00`）或相对时间（`24h`、`7d`、`today`、`yesterday`） |
| `end` | `string` | 可选，结束时间，支持 ISO 8601，留空为当前时间 |
| `user_id` | `string` | 可选，按发言人 QQ 号过滤 |
| `limit` | `number` | 可选，最多返回条数（1–100，默认按插件配置） |

返回内容中会明确标注 `coverage: full | partial`、`missing_ranges` 与 `queued` 状态；当存在未覆盖区间时，会明确提示 LLM 当前结果不完整，不伪装全量。

---

## 手动管理命令

在 QQ 群内可使用以下指令：

- `/群记录 状态`：查看本群缓存消息数、时间跨度、已确认覆盖区间及最近后台任务。
- `/群记录 补 <起>..<止>`：手动排队补拉指定时间窗口，例如 `/群记录 补 2026-12-20..2026-12-24` 或 `/群记录 补 3d`。
- `/群记录 清理 [天数]`（**仅机器人管理员**）：清理本群超过指定天数（默认按 `retention_days`）的旧消息，并同步裁剪对应覆盖区间。

---

## 配置项

在 AstrBot WebUI 插件配置页中可直接修改：

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `group_filter_mode` | `whitelist` | 群过滤模式：`whitelist`（白名单）或 `blacklist`（黑名单） |
| `enabled_groups` | `[]` | 群号列表；白名单模式下留空表示允许所有群，黑名单模式下填写要禁用的群号 |
| `page_size` | `200` | 单页拉取条数（2–200） |
| `tick_max_pages` | `20` | 后台单轮最大翻页数 |
| `tick_max_seconds` | `8.0` | 后台单轮最大耗时（秒） |
| `server_call_delay` | `0.25` | 页间请求延迟（秒） |
| `retention_days` | `90` | 手动清理时的默认保留天数（当前版本不会自动定时删除） |
| `query_default_days` | `7` | 未指定时间时默认查询最近天数 |
| `result_limit` | `50` | 工具单次默认返回条数（上限 100） |
| `query_wait_seconds` | `3.0` | 查询遇缺口时的短等待上限（0–5 秒） |
| `on_query_sync` | `true` | 查询遇缺口时是否自动排后台补数 |
| `live_capture` | `true` | 是否开启实时群消息入库 |
| `auto_warmup_days` | `3` | 活跃群首次无覆盖时自动低优先级预热天数（0–30，0 关闭） |
| `auto_sync_interval_hours` | `6.0` | 已知启用群定时增量补齐间隔小时数（0–168，0 关闭） |
| `store_raw_json` | `false` | 是否保存原始 OneBot 消息 JSON |
| `timezone` | `Asia/Shanghai` | 时间解析与展示时区 |

---

## 隐私与数据说明

- **本地存储内容与默认范围**：插件以**明文 SQLite** 保存在 AstrBot 插件数据目录（`StarTools.get_data_dir()/history.db`），包含启用群的聊天文本、发言人 QQ 号、昵称或群名片及时间戳。默认开启实时采集（`live_capture=true`）、活跃群 3 天自动预热（`auto_warmup_days=3`）与每 6 小时定时增量补齐（`auto_sync_interval_hours=6`），过滤模式默认为白名单且列表为空（允许所有群）；请按需配置 `group_filter_mode`、`enabled_groups` 及自动预热参数，并告知相关群成员。
- **数据流向与模型调用**：插件本身不会主动向第三方上传缓存数据库；但当 LLM 调用 `search_group_history` 工具后，命中的聊天文本、发言人昵称/群名片及 QQ 号会作为工具结果返回给 AstrBot，并随对话上下文发送给所配置的模型服务商（若使用云端模型）。
- **数据保留与清理**：`retention_days` 默认值为 `90`，仅作为机器人管理员手动执行 `/群记录 清理` 时的默认保留天数；**当前版本不会自动定时删除到期记录**。停用或卸载插件后可直接删除数据目录中的 `history.db`。

---

## 本地开发与测试

```bash
pip install ruff pytest
ruff format --check .
ruff check .
pytest -v
```

---

## 灵感来源与许可

- 本项目的功能设计受到 [Angel Eye](https://github.com/kawayiYokami/astrbot_plugin_angel_eye)（AGPL-3.0）启发，采用独立的代码架构和技术实现，包括显式多区间覆盖管理、持久化后台任务及断点续传机制。
- 本项目采用 **GNU AGPL-3.0-or-later** 许可证开源。
