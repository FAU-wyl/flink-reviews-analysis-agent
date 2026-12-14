# Flink Agents 电商评论实时分析 Demo

[English](./README.md)

基于 **Apache Flink Agents (0.3+)** 与 **MySQL Binlog** 的单进程电商评论实时分类与情感分析 Demo。监听 MySQL 评论源表增量变更，动态关联商品维表与分类标签维表，执行 **Fast 初筛 → 按需 Deep 复核（含本地 Skills）**，并将最终标签实时写回 MySQL 结果表。

## 架构与数据流

```text
MySQL ecommerce_comments (INSERT / UPDATE / DELETE)
        │  binlog (ROW + FULL metadata)
        ▼
  flink_read.py  ── 本地事务位点 (.binlog-state/*.json)
        │  Xid 提交后回调 handle_event()
        ▼
  短连接查维表：products（商品名/品类/品牌/价格）+ category_labels（启用话题）
        │
        ▼
  CommentAnalysisAgent (Flink Agents LocalRunner)
   ├── Fast 初筛（结合 user/SKU 短期记忆）
   └── 条件升级 Deep 复核（低置信度 / 反讽 / 多维评价 / 高危客诉）
         └── SDK load_skill() 动态加载 skills/comment-*/SKILL.md
        │
        ▼
  MySQL comment_analysis_result (按 comment_id upsert / delete)
```

## 核心特性

- **双阶段路由（Fast → Deep）**：常规评论单次 Fast 完成；低置信度、反讽、多维褒贬混合或安全/投诉高危评论自动升级 Deep 复核。
- **Flink Agents 本地 Skills**：为 Deep 阶段注册 3 个专用分析技能：
  - `skills/comment-sarcasm/SKILL.md`：反讽识别与情感极性修正
  - `skills/comment-aspects/SKILL.md`：多维评价拆解与主诉判定
  - `skills/comment-complaint-risk/SKILL.md`：客诉风险分级与处理建议
- **感知记忆与短期记忆**：`sensory_memory` 负责 Action 间状态流转；`short_term_memory` 按用户和 SKU 维护近 7 天最多 5 条评价摘要，更新/重放同一评论时自动排除自身旧摘要。
- **MySQL 维表动态补充**：实时按 `product_id` 查 `products` 回填 `product_name` / `category`，并从 `category_labels` 动态加载启用的 `topic` 分类列表与描述。
- **纯配置文件管理**：所有模型、数据库与表字段配置集中在 `config.py` / `config_local.py`，不依赖环境变量，私有凭据与本机模型名通过 `.gitignore` 隔离。

## 目录结构

| 文件 / 目录 | 说明 |
|---|---|
| `flink_read.py` | MySQL 8.0 binlog 增量订阅器，按事务提交交付并原子保存位点 |
| `flink_analysis_agent.py` | Flink Agents 评论分析工作流、维表查询与 MySQL 落库回调 |
| `config.py` | 通用配置入口（不含具体模型版本与密码，可安全提交） |
| `config_local.example.py` | 本机私有配置模板，复制为 `config_local.py` 后使用 |
| `skills/comment-*/SKILL.md` | Deep 阶段可动态加载的 3 个评论分析技能 |
| `comment_analysis_demo.sql` | 完整 4 表 DDL（源表、商品维表、标签维表、结果表）、授权与种子数据 |
| `docker/mysql/docker-compose.yml` | MySQL 8.0 Docker Compose（内置 binlog FULL 参数） |
| `docker/mysql/.env.example` | Docker MySQL 密码配置模板 |

## 快速开始

### 1. 安装依赖

```powershell
# 安装基础 Python 依赖
pip install -r requirements.txt

# 安装兼容的 Apache Flink Agents 0.3+ Python SDK（示例为从本地源码安装）
pip install -e /path/to/flink-agents/python
```

### 2. 配置本机模型与数据库

```powershell
Copy-Item config_local.example.py config_local.py
```

在 `config_local.py` 中填写本机 Ollama 已安装的 `OLLAMA_FAST_MODEL` / `OLLAMA_DEEP_MODEL` 及 `MYSQL_PASSWORD`。

> 如果你使用的是纯 Thinking 模型（例如 `Qwen3-Thinking` 系列），请在 `config_local.py` 中设置 `OLLAMA_THINK = True` 与 `OLLAMA_TEMPERATURE = 0.6`。

### 3. 运行离线 Demo

```powershell
# 运行真实 Ollama 离线 Demo（不连接 MySQL）
python flink_analysis_agent.py --demo
python flink_analysis_agent.py --demo-workflow
```

### 4. 启动 MySQL 并运行实时消费

```powershell
# 1. 准备 Docker MySQL 密码并启动容器（已默认启用 ROW / FULL binlog 参数）
Copy-Item docker/mysql/.env.example docker/mysql/.env
# 编辑 docker/mysql/.env 后启动：
docker compose -f docker/mysql/docker-compose.yml up -d

# 2. 使用 MySQL 客户端导入 comment_analysis_demo.sql（建表、授权、初始化种子数据）
#    如使用既有 MySQL 8.0 实例，请确认已开启：
#      log_bin=ON, binlog_format=ROW, binlog_row_image=FULL, binlog_row_metadata=FULL

# 3. 确认可见表并启动实时分析消费者
python flink_read.py --list-tables
python flink_analysis_agent.py
```

启动后向 `ecommerce_demo.ecommerce_comments` 执行 `INSERT` / `UPDATE` / `DELETE` 并 `COMMIT`，即可在 `ecommerce_demo.comment_analysis_result` 中看到实时分析结果与维表补充信息。

## Demo 边界说明

- 本项目定位为**单进程 Python Demo**（基于 Flink Agents `LocalRunner`），不提交至 Apache Flink 集群，不含分布式 checkpoint 与 exactly-once 保证。
- 消费语义为**至少一次（at-least-once）**：进程异常重启会从上一已确认事务位点续读，可能重放重调模型，但结果表按 `comment_id` 主键 upsert 不会产生重复主键。
- 短期记忆保存在单进程内存中，进程重启后清空；首次启动只消费启动后的 binlog 增量，不自动回填历史存量评论。
