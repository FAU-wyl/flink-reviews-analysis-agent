# Flink Agents Real-Time E-Commerce Review Analysis Demo

[Chinese Version (README_ZH.md)](./README_ZH.md)

A single-process real-time e-commerce review classification and sentiment analysis demo built with **Apache Flink Agents (0.3+)** and **MySQL Binlog**. It subscribes to incremental changes on the MySQL review table, dynamically enriches rows from product and label dimension tables, runs a **Fast screening -> on-demand Deep review (with local Skills)** workflow, and writes final labels back to MySQL in real time.

## Architecture & Data Flow

```text
MySQL ecommerce_comments (INSERT / UPDATE / DELETE)
        │  binlog (ROW + FULL metadata)
        ▼
  flink_read.py  ── local transaction checkpoint (.binlog-state/*.json)
        │  invokes handle_event() upon InnoDB Xid commit
        ▼
  Short-lived lookup: products (name/category/brand/price) + category_labels (active topics)
        │
        ▼
  CommentAnalysisAgent (Flink Agents LocalRunner)
   ├── Fast screening (with user/SKU short-term memory)
   └── Conditional Deep escalation (low confidence / sarcasm / multi-aspect / high-risk complaint)
         └── SDK load_skill() dynamically loads skills/comment-*/SKILL.md
        │
        ▼
  MySQL comment_analysis_result (upsert / delete by comment_id)
```

## Key Features

- **Two-Stage Routing (Fast -> Deep)**: Straightforward reviews finish in a single Fast pass; low-confidence, sarcastic, multi-aspect mixed, or safety/complaint high-risk reviews automatically escalate to Deep review.
- **Flink Agents Local Skills**: Three specialized analysis skills registered exclusively for the Deep stage:
  - `skills/comment-sarcasm/SKILL.md`: Sarcasm detection and intended sentiment correction
  - `skills/comment-aspects/SKILL.md`: Multi-aspect decomposition and primary intent selection
  - `skills/comment-complaint-risk/SKILL.md`: Complaint risk grading and recommended actions
- **Sensory & Short-Term Memory**: `sensory_memory` carries per-review orchestration state across actions; `short_term_memory` maintains up to 5 recent review summaries within 7 days per user and per SKU (up to 200 identities each), excluding the review's own prior summary on updates or replays.
- **Dynamic MySQL Dimension Lookup**: Looks up `products` by `product_id` to enrich `product_name` / `category` and dynamically fetches enabled `topic` labels and descriptions from `category_labels`.
- **Config-File-Only Management**: All model, database, and schema settings are managed via `config.py` and `config_local.py` without relying on environment variables; local secrets and model names are excluded via `.gitignore`.

## Project Structure

| File / Directory | Description |
|---|---|
| `flink_read.py` | MySQL 8.0 binlog subscriber with commit-ordered delivery and atomic local checkpoints |
| `flink_analysis_agent.py` | Flink Agents review analysis workflow, dimension lookups, and MySQL sink callback |
| `config.py` | Shared configuration module (no hardcoded model versions or passwords) |
| `config_local.example.py` | Local configuration template; copy to `config_local.py` before running |
| `skills/comment-*/SKILL.md` | Three Deep-stage analysis skills dynamically loaded by the Flink Agents SDK |
| `comment_analysis_demo.sql` | Full 4-table DDL (source, products dim, labels dim, result), grants, and seed data |
| `docker/mysql/docker-compose.yml` | MySQL 8.0 Docker Compose with binlog FULL settings preconfigured |
| `docker/mysql/.env.example` | Docker MySQL password configuration template |

## Quick Start

### 1. Install Dependencies

```powershell
# Install base Python dependencies
pip install -r requirements.txt

# Install a compatible Apache Flink Agents 0.3+ Python SDK (e.g. from local source)
pip install -e /path/to/flink-agents/python
```

### 2. Configure Local Models and Database

```powershell
Copy-Item config_local.example.py config_local.py
```

Edit `config_local.py` and fill in your locally installed Ollama model names (`OLLAMA_FAST_MODEL` / `OLLAMA_DEEP_MODEL`) and `MYSQL_PASSWORD`.

> If you use a thinking-only model (such as a `Qwen3-Thinking` checkpoint), set `OLLAMA_THINK = True` and `OLLAMA_TEMPERATURE = 0.6` in `config_local.py`.

### 3. Run Offline Demos

```powershell
# Run real Ollama offline demos (no MySQL connection required)
python flink_analysis_agent.py --demo
python flink_analysis_agent.py --demo-workflow
```

### 4. Start MySQL and Run Real-Time Consumption

```powershell
# 1. Prepare Docker MySQL credentials and start the container (ROW / FULL binlog enabled)
Copy-Item docker/mysql/.env.example docker/mysql/.env
# Edit docker/mysql/.env, then start:
docker compose -f docker/mysql/docker-compose.yml up -d

# 2. Import comment_analysis_demo.sql via a MySQL client (schema, grants, and seed data).
#    If using an existing MySQL 8.0 instance, ensure the following are enabled:
#      log_bin=ON, binlog_format=ROW, binlog_row_image=FULL, binlog_row_metadata=FULL

# 3. Verify visible tables and start the real-time consumer
python flink_read.py --list-tables
python flink_analysis_agent.py
```

Once subscribed, run `INSERT` / `UPDATE` / `DELETE` statements on `ecommerce_demo.ecommerce_comments` followed by `COMMIT` to observe real-time analysis results and dimension enrichment in `ecommerce_demo.comment_analysis_result`.

## Demo Scope & Limitations

- Designed as a **single-process Python demo** on Flink Agents `LocalRunner`, not a distributed Apache Flink cluster job (no distributed checkpointing or exactly-once guarantees).
- Delivery semantics are **at-least-once**: after an unexpected restart, unacknowledged transactions are replayed and re-analyzed, while primary-key upsert on `comment_id` prevents duplicate result rows.
- Short-term memory lives in-process and resets upon restart; initial startup tails from the current binlog end without backfilling historical rows.
