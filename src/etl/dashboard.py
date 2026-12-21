"""Chart builders for the NSE dashboard. Input = pandas DataFrames, output = plotly figures (testable locally)."""
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

GREEN, RED, BLUE, GREY = "#16a34a", "#dc2626", "#2563eb", "#64748b"
LAYOUT = dict(template="plotly_white", margin=dict(l=40, r=20, t=50, b=40), height=420, hovermode="x unified")


def to_pdf(sdf):
    """Spark DataFrame -> pandas, decimals cast to double so plotly can plot them."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType
    for f in sdf.schema.fields:
        if isinstance(f.dataType, DecimalType):
            sdf = sdf.withColumn(f.name, F.col(f.name).cast("double"))
    return sdf.toPandas()


def kpi_summary(summary: pd.DataFrame) -> dict:
    last = summary.sort_values("trade_date").iloc[-1]
    return {
        "Latest trading day": str(last.trade_date)[:10],
        "Stocks traded": f"{int(last.stocks_traded):,}",
        "Turnover (Rs crore)": f"{last.total_turnover / 1e7:,.0f}",
        "Advances / Declines": f"{int(last.advances):,} / {int(last.declines):,}",
        "Avg % change": f"{last['avg_pct_change']:+.2f}%",
    }


def fig_turnover(summary: pd.DataFrame):
    d = summary.sort_values("trade_date")
    f = go.Figure(go.Scatter(x=d.trade_date, y=d.total_turnover / 1e7, fill="tozeroy", line=dict(color=BLUE), name="Turnover"))
    f.update_layout(title="Market turnover (Rs crore / day)", yaxis_title="Rs crore", **LAYOUT)
    f.update_xaxes(rangeslider_visible=True)
    return f


def fig_advance_decline(summary: pd.DataFrame):
    d = summary.sort_values("trade_date")
    f = go.Figure([go.Bar(x=d.trade_date, y=d.advances, name="Advances", marker_color=GREEN),
                   go.Bar(x=d.trade_date, y=-d.declines, name="Declines", marker_color=RED)])
    f.update_layout(title="Market breadth: advances vs declines", barmode="relative", **LAYOUT)
    return f


def fig_candles(prices: pd.DataFrame, symbol: str):
    d = prices.sort_values("trade_date")
    f = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.75, 0.25], vertical_spacing=0.03)
    f.add_trace(go.Candlestick(x=d.trade_date, open=d.open, high=d.high, low=d.low, close=d.close, name=symbol,
                               increasing_line_color=GREEN, decreasing_line_color=RED), row=1, col=1)
    f.add_trace(go.Scatter(x=d.trade_date, y=d.ma_20, name="20-day avg", line=dict(color="#f59e0b", width=1.5)), row=1, col=1)
    colors = [GREEN if c >= o else RED for o, c in zip(d.open, d.close)]
    f.add_trace(go.Bar(x=d.trade_date, y=d.volume, name="Volume", marker_color=colors), row=2, col=1)
    f.update_layout(title=f"{symbol}: price, 20-day average and volume", **{**LAYOUT, "height": 620},
                    xaxis_rangeslider_visible=False, showlegend=True)
    return f


def fig_movers(movers: pd.DataFrame, day: str):
    d = movers.copy()
    d["label"] = d.symbol
    g = d[d.direction == "GAINER"].sort_values("pct_change")
    l = d[d.direction == "LOSER"].sort_values("pct_change", ascending=False)
    f = make_subplots(rows=1, cols=2, subplot_titles=("Top gainers", "Top losers"), horizontal_spacing=0.18)
    f.add_trace(go.Bar(x=g["pct_change"], y=g["label"], orientation="h", marker_color=GREEN, text=g["pct_change"].round(2), name="Gainers"), row=1, col=1)
    f.add_trace(go.Bar(x=l["pct_change"], y=l["label"], orientation="h", marker_color=RED, text=l["pct_change"].round(2), name="Losers"), row=1, col=2)
    f.update_layout(title=f"Top movers on {day} (turnover >= Rs 10 lakh)", template="plotly_white", height=460,
                    margin=dict(l=40, r=20, t=70, b=40), showlegend=False)
    return f


def fig_top_turnover(top: pd.DataFrame, n: int):
    d = top.sort_values("turnover")
    f = go.Figure(go.Bar(x=d.turnover / 1e7, y=d.symbol, orientation="h", marker_color=BLUE))
    f.update_layout(title=f"Top {n} stocks by turnover in selected period (Rs crore)", template="plotly_white",
                    height=max(360, 26 * n + 120), margin=dict(l=40, r=20, t=50, b=40))
    return f


def fig_monthly_heatmap(ohlc: pd.DataFrame, symbol: str):
    d = ohlc.copy()
    d["month"] = pd.to_datetime(d["month"])
    d["ret"] = d["month_return_pct"] if "month_return_pct" in d else (d.close / d.open - 1) * 100
    d["year"], d["m"] = d.month.dt.year, d.month.dt.month
    pv = d.pivot_table(index="year", columns="m", values="ret").reindex(columns=range(1, 13))
    names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    f = go.Figure(go.Heatmap(z=pv.values, x=names, y=pv.index.astype(str), colorscale="RdYlGn", zmid=0,
                             text=pv.round(1).values, texttemplate="%{text}", colorbar=dict(title="% return")))
    f.update_layout(title=f"{symbol}: monthly return % (compounded daily, adjusted for splits/bonus)", template="plotly_white",
                    height=max(360, 28 * len(pv) + 120), margin=dict(l=40, r=20, t=50, b=40))
    f.update_yaxes(autorange="reversed")
    return f
