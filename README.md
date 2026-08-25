# Flink Agents 股票交易决策 Agent

基于Apache Flink Agents构建的**多阶段股票交易决策系统**。项目实现 Workflow Agent 模式，通过「技术分析 → 交易决策」两阶段事件链，结合三级记忆系统与 Skills 技能系统，完成从行情数据到交易决策的完整闭环。

## 目录

- [项目简介](#项目简介)
- [核心功能](#核心功能)
- [系统架构](#系统架构)
- [项目结构](#项目结构)
- [执行流程](#执行流程)
- [Agent 工具](#agent-工具)
- [记忆系统](#记忆系统)
- [Skills 技能](#skills-技能)
- [环境要求](#环境要求)
- [安装与启动](#安装与启动)
- [使用方法](#使用方法)
- [模型配置](#模型配置)
- [可视化 Dashboard](#可视化-dashboard)
- [项目定位](#项目定位)

---

## 项目简介

在当前的 AI Agent 技术生态中，以 LangChain、CrewAI 为代表的主流框架，其核心交互模式是 **“请求-响应”**。它们擅长处理单次、明确的用户指令，通过链式调用或图编排来组合大语言模型（LLM）与工具。然而，这种架构天然假设运行环境是单进程、无状态且面向单用户的，在面对需要**持续处理高吞吐量实时数据流**的场景时，会面临根本性的挑战。

本项目所构建的 **Flink Agent 股票实时分析系统**，正是为解决这一关键缺口而设计的实践。与简单的“一问一答”式 Agent 不同，它的核心创新在于，将 Agent 的推理与决策过程建模为 **Apache Flink 事件驱动的数据流**。这使得 Agent 不再是等待用户提问的“对话型”服务，而是一个能够**持续监听、分析并响应实时行情事件**的自主分析实体。


## 核心功能

### 1. Workflow Agent 两阶段处理

通过 `@action` 自定义完整事件链，将一次分析拆解为两个阶段：

- **阶段 1 — 技术分析**：`technical_model` 调用 RSI / MACD / 持仓查询工具，输出技术面结论。
- **阶段 2 — 交易决策**：`decision_model` 基于技术分析结果与当前持仓，调用 `execute_trade` 工具做出买卖/持有决策。

### 2. 双模型职责分离

`technical_model` 与 `decision_model` 共享同一个连接，但拥有完全独立的 prompt 与工具集。技术分析模型的工具集**不包含交易执行工具**，从架构层面防止了"分析阶段误触发交易"的风险。

### 3. 两级记忆系统

- **感知记忆（sensory_memory）**：在 Action 之间传递 tick / symbol / 分析结果等中间状态，并充当阶段标记区分两次 `ChatResponseEvent`。
- **短期记忆（short_term_memory）**：跨 tick 持久化持仓状态（shares / avg_cost / last_decision），确保决策模型看到的持仓与工具层一致。

### 4. Skills 技能集成

通过 `@skills` 装饰器加载本地 `market-screener` 技能包。框架启动时只注入技能的名称与描述（约 100 token），LLM 按需调用内置 `load_skill` 工具加载完整规则。


### 5. 持续监控模式

可以周期性清除缓存、获取最新行情并重新执行完整两阶段分析。生产环境中同一套 Agent 代码可直接对接 Flink 的 `from_datastream()` 消费 Kafka 实时行情流。

### 6. 可视化 Dashboard

Streamlit 界面展示行情数据、历史价格走势、技术分析、交易决策与持仓变化。

## 系统架构

### 事件处理链

```mermaid
graph TB
    subgraph 阶段1["阶段 1: 技术分析"]
        A1["InputEvent<br>(行情 tick)"]
        A2["process_input<br>解析数据 + 存感知记忆"]
        A3["ChatRequestEvent<br>→ technical_model"]
        A4["LLM + RSI/MACD/持仓工具"]
        A5["ChatResponseEvent<br>技术分析报告"]
    end

    subgraph 阶段2["阶段 2: 交易决策"]
        B1["process_response (第1次)<br>存分析结果 + 读持仓"]
        B2["ChatRequestEvent<br>→ decision_model"]
        B3["LLM + execute_trade 工具"]
        B4["ChatResponseEvent<br>交易决策"]
        B5["process_response (第2次)<br>更新持仓 + 输出"]
        B6["OutputEvent"]
    end

    A1 --> A2 --> A3 --> A4 --> A5
    A5 --> B1 --> B2 --> B3 --> B4
    B4 --> B5 --> B6
```

### Agent 类结构

```text
┌──────────────────────────────────────────────────────────────┐
│ StockTradingAgent(Agent)                                     │
│                                                              │
│  资源声明                                                     │
│  ├── @chat_model_connection   连接（通义千问 / Ollama）       │
│  ├── @prompt                  technical_prompt / decision_prompt │
│  ├── @tool                    RSI / MACD / 持仓 / 交易        │
│  ├── @skills                  market-screener                │
│  └── @chat_model_setup        technical_model / decision_model│
│                                                              │
│  事件处理                                                     │
│  ├── @action  process_input    接收 InputEvent，发起技术分析   │
│  └── @action  process_response 处理两次 ChatResponseEvent      │
└──────────────────────────────────────────────────────────────┘
```

## 项目结构

```text
flink-stock-trading-agent/
├── workflow_agent_ollama.py    # Workflow Agent
├── agent_dashboard_ea.py       # Streamlit 仪表盘
├── config.py                   # LLM 连接 / 模型 / 温度等全局配置
├── data_source.py              # 数据源代理（mock / real 自动委托）
├── mock_data.py                # 模拟行情数据生成器（确定性随机）
├── real_data.py                # AKShare 真实行情（美股日线 + 新闻）
├── models.py                   # Pydantic 数据模型（StockTick 等）
├── prompts.py                  # Prompt 模板（技术分析 / 交易决策）
├── tools.py                    # 工具函数（RSI / MACD / 持仓 / 交易）
├── requirements.txt            # 依赖清单
└── skills/
    └── market-screener/
        ├── SKILL.md            # 股票筛选技能（英文）
        └── SKILL.zh.md         # 股票筛选技能（中文）
```

## 执行流程

一次完整处理遵循以下事件流转：

1. 外部行情以 `InputEvent` 进入 Agent
2. `process_input` 解析 tick，存入感知记忆，发送 `ChatRequestEvent` 到 `technical_model`
3. 内置 `ChatModelAction` 调用 LLM，期间触发 RSI / MACD / 持仓工具调用
4. LLM 返回 `ChatResponseEvent`（技术分析报告）
5. `process_response` 第 1 次收到响应，保存分析结果、读取持仓，发送 `ChatRequestEvent` 到 `decision_model`
6. 内置 `ChatModelAction` 再次调用 LLM，必要时触发 `execute_trade`
7. LLM 返回 `ChatResponseEvent`（交易决策）
8. `process_response` 第 2 次收到响应，将最新持仓写入短期记忆，发送 `OutputEvent`

```mermaid
sequenceDiagram
    participant 行情 as 外部行情
    participant PI as process_input
    participant CMA1 as ChatModelAction<br>(technical_model)
    participant PR as process_response
    participant CMA2 as ChatModelAction<br>(decision_model)
    participant 下游 as 下游系统

    行情->>PI: InputEvent(AAPL tick)
    Note over PI: 存感知记忆: tick, symbol
    PI->>CMA1: ChatRequestEvent(technical_model)
    CMA1->>CMA1: 调用 LLM + RSI/MACD/持仓工具
    CMA1->>PR: ChatResponseEvent(技术分析报告)
    Note over PR: 第1次: 存 technical_analysis<br>读短期记忆获取持仓
    PR->>CMA2: ChatRequestEvent(decision_model)
    CMA2->>CMA2: 调用 LLM + execute_trade 工具
    CMA2->>PR: ChatResponseEvent(交易决策)
    Note over PR: 第2次: 写入 shares/avg_cost<br>到短期记忆
    PR->>下游: OutputEvent(最终结果)
```

## Agent 工具

Workflow Agent 通过 `@tool` 装饰器注册四个工具，由框架依据 numpydoc 格式的 docstring 自动提取参数元数据：

| 工具 | 说明 | 归属阶段 |
|------|------|----------|
| `calculate_rsi` | 计算 RSI 相对强弱指数及超买/超卖解读 | 技术分析 |
| `calculate_macd` | 计算 MACD 线、信号线、柱状图及趋势判断 | 技术分析 |
| `check_portfolio` | 查询指定股票持仓数量、成本与浮动盈亏 | 技术分析 |
| `execute_trade` | 执行模拟交易下单（buy / sell），更新持仓 | 交易决策 |

另有内部辅助函数（未注册为工具）：

- `get_portfolio_state` — 读取工具层持仓状态，供 `process_response` 写入短期记忆。
- `get_stock_news` — 获取股票新闻并做情绪分析（real 模式走 AKShare，demo 模式走内置新闻库）。

## 记忆系统

| 记忆类型 | 用途 | 生命周期 |
|----------|------|----------|
| `sensory_memory` 感知记忆 | 跨 Action 传递 `tick` / `symbol` / `technical_analysis`；通过 `is_exist("technical_analysis")` 充当阶段标记 | 每次新 `InputEvent` 到来时自动清除 |
| `short_term_memory` 短期记忆 | 跨 tick 持久化 `shares` / `avg_cost` / `last_decision` | 跨多次运行保留（分布式下基于 Flink Keyed MapState 按股票代码分区） |


## Skills 技能

`market-screener` 技能定义了一套基于技术指标的股票筛选与评分规则：

- **RSI 筛选**：RSI < 30 超卖（买入候选），RSI > 70 超买（卖出候选）。
- **MACD 筛选**：金叉为买入信号，死叉为卖出信号。
- **成交量筛选**：放量（> 2 倍均量）趋势加速，缩量（< 0.5 倍均量）趋势减弱。
- **综合评分**：三维度合并为 0–3 分，3 分强烈信号、2 分中等信号、1 分弱信号、0 分无信号。

技能通过 `@skills` 装饰器 + `@chat_model_setup` 的 `skills=["market-screener"]` 参数关联到 `technical_model`。

## 环境要求

- Python 3.10+
- 通义千问 API Key（使用 `workflow_agent_demo.py` 或 `agent_dashboard.py` 时需要）
- Ollama 本地服务 + 已拉取的模型（使用 `workflow_agent_ollama.py` 或 `agent_dashboard_ea.py` 时，可选）

## 安装与启动

```bash
git clone <your-repo-url>
cd flink-stock-trading-agent

python -m venv .venv
# Windows
.venv\Scripts\activate
# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt

# Flink Agents Python SDK（如尚未发布到 PyPI，需从源码安装）
pip install -e /path/to/flink-agents/python/
```

依赖清单见 `requirements.txt`：

- `flink-agents>=0.3.dev0` — Apache Flink Agents Python SDK
- `dashscope>=1.24.2` — 通义千问 LLM 集成
- `pydantic>=2.0.0` — 数据模型
- `akshare>=1.14.0` — 真实行情（`--source real`）
- `streamlit` / `streamlit-autorefresh` / `plotly` / `pandas` — 可视化 Dashboard

## 使用方法



### 命令行（Ollama 本地版）

```bash
# 先启动 Ollama 并拉取模型
ollama pull qwen3:4b

### 可视化 Dashboard

```bash

streamlit run agent_dashboard_ea.py   # Ollama 本地版（需本地 Ollama 服务）
```

浏览器访问 `http://localhost:8501`。

## 模型配置

全局配置集中在 `config.py`：

| 后端 | 连接方式 | 模型 | 温度 |
|------|----------|------|------|
| 通义千问 | `TONGYI_CONNECTION` | `qwen-flash` | 0.3 |
| Ollama | `OLLAMA_CONNECTION`（`base_url=http://localhost:11434`） | `qwen3:4b` | 0.3 |

`workflow_agent_ollama.py` 中连接通过 `@chat_model_connection` 声明 `OLLAMA_CONNECTION` 并指定 `base_url`，模型配置通过 `OLLAMA_SETUP` 引用该连接。`workflow_agent_demo.py` 中则使用 `TONGYI_CONNECTION` / `TONGYI_SETUP` 对接通义千问。

## 可视化 Dashboard

- **行情数据**：以表格展示当前价格、成交量、最高/最低/开盘价与时间。
- **历史价格**：Plotly 折线图展示该股票历史收盘价走势。
- **技术分析**：LLM 调用 RSI / MACD / 持仓查询工具后的技术面结论。
- **交易决策**：LLM 调用 `execute_trade` 工具后的买卖/持有决策与理由。
- **当前持仓**：模拟下单后的持股数、成本价、市值与浮动盈亏。
- **自动刷新**：`agent_dashboard_ea.py` 支持定时自动获取最新行情并重跑 Agent。

## 项目定位

本项目定位为 Flink Agents Workflow 模式的工程化实践，重点验证：

- 多阶段事件链如何实现"先分析、后决策"的可控执行顺序
- 双模型职责分离如何从架构层面保证工具调用的安全边界
- 感知记忆与短期记忆如何支撑跨 Action、跨 tick 的状态传递
- 同一套 Agent 代码如何在通义千问与本地 Ollama 之间、模拟与真实数据之间无缝切换

适用于以下方向的研究与实践：

- Flink Agents 框架学习与 Workflow Agent 实现
- 多阶段 LLM 智能体与工具调用
- 金融行情数据分析与交易决策 Agent
- Streamlit 可视化 Agent 监控
