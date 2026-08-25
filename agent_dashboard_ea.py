"""Workflow Agent 可视化 Web 界面 — Streamlit 版本。

对应命令行 Demo: workflow_agent_demo.py
本文件只负责把该 Demo 的运行过程可视化，Agent 逻辑完全复用 StockTradingAgent。

事件流:
  InputEvent → [process_input] → ChatRequestEvent(technical_model)
    → [内置 ChatModelAction: LLM + 工具调用] → ChatResponseEvent
    → [process_response 第1阶段] → ChatRequestEvent(decision_model)
    → [内置 ChatModelAction: LLM + 工具调用] → ChatResponseEvent
    → [process_response 第2阶段] → OutputEvent

运行:
  export DASHSCOPE_API_KEY=your_key
  uv run streamlit run agent_dashboard.py

浏览器访问: http://localhost:8501
"""

import json
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from streamlit_autorefresh import st_autorefresh

from flink_agents.api.execution_environment import AgentsExecutionEnvironment

from config import TONGYI_MODEL, TONGYI_TEMPERATURE
from data_source import (
    clear_cache,
    generate_stock_ticks,
    get_price_history_json,
    set_source,
)
from tools import check_portfolio
from workflow_agent_demo_ollama import StockTradingAgent

# ============================================================
# 页面配置
# ============================================================

st.set_page_config(
    page_title="AI Stock Trading Agent",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("📈 AI Stock Trading Agent Dashboard")
st.markdown("基于 Flink Agents 的多步骤股票交易决策 Workflow Agent")

if "history" not in st.session_state:
    st.session_state.history = []
if "last_result" not in st.session_state:
    st.session_state.last_result = None

# ============================================================
# 侧边栏配置
# ============================================================

with st.sidebar:
    st.header("⚙️ 配置")

    data_source = st.radio(
        "数据源",
        options=["模拟数据", "真实行情"],
        index=0,
        help="模拟数据: 快速测试；真实行情: 通过 AKShare 获取，需要网络",
    )

    st.subheader("股票代码")
    symbols_input = st.text_input(
        "输入股票代码（逗号分隔）",
        value="AAPL,TSLA",
        help="例如: AAPL,TSLA,NVDA",
    )
    symbols = [s.strip().upper() for s in symbols_input.split(",") if s.strip()]

    st.subheader("刷新设置")
    auto_refresh = st.checkbox("自动刷新", value=False, help="每隔 N 秒自动获取最新行情并重跑 Agent")
    auto_refresh_count = 0
    if auto_refresh:
        refresh_interval = st.slider(
            "刷新间隔（秒）", min_value=10, max_value=300, value=60, step=10
        )
        auto_refresh_count = st_autorefresh(
            interval=refresh_interval * 1000, key="dashboard_autorefresh"
        )

    st.subheader("LLM 配置")
    st.text(f"模型: {TONGYI_MODEL}")
    st.text(f"温度: {TONGYI_TEMPERATURE}")

    st.divider()

    col1, col2 = st.columns(2)
    with col1:
        run_button = st.button("🚀 运行分析", use_container_width=True)
    with col2:
        clear_button = st.button("🗑️ 清除缓存", use_container_width=True)

    if clear_button:
        clear_cache()
        st.success("✅ 缓存已清除")

# ============================================================
# 事件流说明
# ============================================================

with st.expander("🔗 Agent 事件流", expanded=False):
    st.markdown(
        """
```
InputEvent
  → process_input          发起技术分析请求 (technical_model)
  → ChatResponseEvent      LLM + RSI/MACD/持仓查询工具
  → process_response 阶段1 发起交易决策请求 (decision_model)
  → ChatResponseEvent      LLM + 交易执行工具
  → process_response 阶段2 输出最终结果
OutputEvent
```
"""
    )

if not symbols:
    st.error("❌ 请输入至少一个股票代码")
    st.stop()


def _render_price_chart(symbol: str) -> None:
    """绘制该股票的历史价格走势。"""
    try:
        prices = json.loads(get_price_history_json(symbol))
    except (json.JSONDecodeError, TypeError, ValueError):
        return

    if not prices:
        return

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=list(range(len(prices))),
            y=prices,
            mode="lines+markers",
            name=symbol,
        )
    )
    fig.update_layout(
        title=f"{symbol} 历史价格",
        xaxis_title="交易日序号",
        yaxis_title="收盘价 (USD)",
        height=280,
        margin=dict(l=10, r=10, t=40, b=10),
    )
    st.plotly_chart(fig, use_container_width=True)


def _render_portfolio(symbols_to_show: list) -> None:
    """展示 execute_trade 工具作用后的模拟持仓。"""
    rows = []
    total_value = 0.0

    for symbol in symbols_to_show:
        pos = json.loads(check_portfolio(symbol))
        total_value += pos["position_value"]
        rows.append(
            {
                "股票": pos["symbol"],
                "持股数": pos["shares"],
                "成本价": f"${pos['avg_cost']:.2f}",
                "持仓市值": f"${pos['position_value']:.2f}",
                "浮动盈亏": f"${pos['unrealized_pnl']:.2f}",
            }
        )

    if rows:
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        st.metric("总持仓市值", f"${total_value:.2f}")
    else:
        st.info("📭 当前无持仓")


# ============================================================
# 执行分析 — 对齐 workflow_agent_demo._run_once
# ============================================================

# 手动点击按钮 或 自动刷新定时器触发时，都执行分析
should_run = run_button or (auto_refresh and auto_refresh_count > 0)

if should_run:
    try:
        set_source("demo" if data_source == "模拟数据" else "real")
        clear_cache()  # 清除缓存，确保获取最新数据

        # 1. 生成行情数据: [{"key": "AAPL", "value": StockTick(...)}, ...]
        with st.spinner("🔄 正在获取行情数据..."):
            input_list = generate_stock_ticks(symbols, num_ticks=1)

        if not input_list:
            st.error("❌ 未获取到行情数据")
            st.stop()

        # 缓存行情表格数据
        tick_rows = [
            {
                "股票代码": item["key"],
                "当前价格": f"${item['value'].price:.2f}",
                "成交量": f"{item['value'].volume:,}",
                "最高价": f"${item['value'].high:.2f}",
                "最低价": f"${item['value'].low:.2f}",
                "开盘价": f"${item['value'].open_price:.2f}",
                "时间": item["value"].timestamp,
            }
            for item in input_list
        ]
        chart_symbols = [item["key"] for item in input_list]

        # 立即渲染行情数据和图表（不用等 Agent 跑完）
        st.subheader("📊 行情数据")
        st.dataframe(pd.DataFrame(tick_rows), use_container_width=True, hide_index=True)

        chart_cols = st.columns(min(len(chart_symbols), 3))
        for idx, sym in enumerate(chart_symbols):
            with chart_cols[idx % len(chart_cols)]:
                _render_price_chart(sym)

        # 2. 提交给 Agent 执行
        with st.spinner("🔄 Agent 正在进行技术分析与交易决策..."):
            env = AgentsExecutionEnvironment.get_execution_environment()
            output_list = (
                env.from_list(input_list).apply(StockTradingAgent()).to_list()
            )
            env.execute()

        # 3. 解析决策结果
        decisions = []
        analyzed_symbols = []
        for output in output_list:
            for key, value in output.items():
                analyzed_symbols.append(key)
                try:
                    parsed = json.loads(value)
                except (json.JSONDecodeError, TypeError):
                    parsed = None
                decisions.append({"key": key, "raw": str(value), "parsed": parsed})

        # 4. 存入 session_state（重跑脚本时不丢失）
        st.session_state.last_result = {
            "tick_rows": tick_rows,
            "chart_symbols": chart_symbols,
            "decisions": decisions,
            "analyzed_symbols": analyzed_symbols,
            "portfolio_symbols": symbols[:],
        }

        # 5. 记录历史
        st.session_state.history.append(
            {
                "时间": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "数据源": data_source,
                "股票": ",".join(symbols),
                "决策数": len(analyzed_symbols),
            }
        )

    except Exception as exc:  # noqa: BLE001 - 页面需展示任意运行期错误
        st.error(f"❌ 执行出错: {exc}")
        import traceback

        with st.expander("查看详细错误"):
            st.code(traceback.format_exc())

# ============================================================
# 渲染结果（基于 session_state，重跑脚本时仍然显示）
# ============================================================

if st.session_state.last_result is not None:
    result = st.session_state.last_result

    st.subheader("📊 行情数据")
    st.dataframe(
        pd.DataFrame(result["tick_rows"]),
        use_container_width=True,
        hide_index=True,
    )

    chart_cols = st.columns(min(len(result["chart_symbols"]), 3))
    for idx, sym in enumerate(result["chart_symbols"]):
        with chart_cols[idx % len(chart_cols)]:
            _render_price_chart(sym)

    st.success(f"✅ 分析完成，共产生 {len(result['decisions'])} 条决策结果")

    st.subheader("📋 交易决策结果")
    for item in result["decisions"]:
        with st.container(border=True):
            st.markdown(f"### {item['key']}")
            if item["parsed"] is None:
                st.code(item["raw"])
                continue

            tab_decision, tab_technical = st.tabs(["💡 交易决策", "📐 技术分析"])
            with tab_decision:
                st.markdown(item["parsed"].get("trading_decision", "N/A"))
            with tab_technical:
                st.markdown(item["parsed"].get("technical_analysis", "N/A"))

    st.subheader("💼 当前持仓")
    _render_portfolio(result["portfolio_symbols"])

# ============================================================
# 历史记录
# ============================================================

with st.expander("📜 历史记录", expanded=False):
    if st.session_state.history:
        st.dataframe(
            pd.DataFrame(st.session_state.history),
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("还没有历史记录")

# ============================================================
# 帮助信息
# ============================================================

with st.expander("❓ 帮助", expanded=False):
    st.markdown(
        """
### 使用指南

1. **配置股票代码** — 在侧边栏输入要分析的股票代码
2. **选择数据源** — 模拟数据（离线）或真实行情（AKShare，需要网络）
3. **运行分析** — 点击「运行分析」按钮
4. **查看结果**
   - 📊 行情数据与历史价格走势
   - 📐 技术分析：LLM 调用 RSI / MACD / 持仓查询工具后的结论
   - 💡 交易决策：LLM 调用 execute_trade 工具后的决策说明
   - 💼 当前持仓：模拟下单后的持仓状态

### 前置条件

需要设置环境变量：

```
DASHSCOPE_API_KEY=your_key
```

### 对应的命令行版本

```
uv run python workflow_agent_demo.py --source demo --symbols AAPL TSLA
```
"""
    )

# ============================================================
# 页脚
# ============================================================

st.divider()
st.caption(
    f"🚀 由 Flink Agents + Streamlit 驱动 | "
    f"模型: {TONGYI_MODEL} | 温度: {TONGYI_TEMPERATURE}"
)
