"""Light Mode financial Plotly chart builders for Crypto Market Explorer."""
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from .config import COLORS, PALETTE, SYMBOL_COLORS


def _style(fig: go.Figure, height: int, top: int = 44) -> go.Figure:
    fig.update_layout(
        height=height,
        paper_bgcolor=PALETTE["card"],
        plot_bgcolor=PALETTE["card"],
        font=dict(family="Inter, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif", color=PALETTE["text"], size=12),
        margin=dict(l=12, r=12, t=top, b=12),
        legend=dict(
            orientation="h",
            y=1.08,
            x=0,
            bgcolor="rgba(255,255,255,0.85)",
            font=dict(size=11, color=PALETTE["text"]),
        ),
        hovermode="x unified",
        hoverlabel=dict(
            bgcolor=PALETTE["card"],
            bordercolor=PALETTE["border"],
            font=dict(color=PALETTE["text"], size=12),
        ),
    )
    fig.update_xaxes(
        gridcolor=COLORS["grid"],
        linecolor=PALETTE["border"],
        tickfont=dict(color=PALETTE["muted"], size=11),
        zeroline=False,
    )
    fig.update_yaxes(
        gridcolor=COLORS["grid"],
        linecolor=PALETTE["border"],
        tickfont=dict(color=PALETTE["muted"], size=11),
        zeroline=False,
    )
    return fig


def build_price_chart(
    df: pd.DataFrame,
    candles: bool = True,
    show_sma: bool = True,
    show_rsi: bool = True,
    show_volume: bool = True,
) -> go.Figure:
    has_sma = show_sma and "sma_20" in df.columns and df["sma_20"].notna().any()
    has_rsi = show_rsi and "rsi_14" in df.columns and df["rsi_14"].notna().any()
    panels = ["Giá (nến 1 phút)"] + (["Khối lượng"] if show_volume else []) + (["RSI-14"] if has_rsi else [])
    heights = {1: [1.0], 2: [0.74, 0.26], 3: [0.60, 0.18, 0.22]}[len(panels)]
    fig = make_subplots(
        rows=len(panels),
        cols=1,
        shared_xaxes=True,
        row_heights=heights,
        vertical_spacing=0.06,
        subplot_titles=panels,
    )

    if candles:
        fig.add_trace(
            go.Candlestick(
                x=df["time"],
                open=df["open"],
                high=df["high"],
                low=df["low"],
                close=df["close"],
                name="OHLC",
                increasing_line_color=COLORS["up"],
                increasing_fillcolor=COLORS["up"],
                decreasing_line_color=COLORS["down"],
                decreasing_fillcolor=COLORS["down"],
            ),
            1,
            1,
        )
    else:
        fig.add_trace(
            go.Scatter(
                x=df["time"],
                y=df["close"],
                name="Giá đóng cửa",
                line=dict(color=COLORS["line"], width=2.2),
                fill="tozeroy",
                fillcolor="rgba(62, 142, 126, 0.08)",
            ),
            1,
            1,
        )

    if has_sma:
        fig.add_trace(
            go.Scatter(
                x=df["time"],
                y=df["sma_20"],
                name="SMA-20",
                line=dict(color=PALETTE["warning"], width=1.8),
            ),
            1,
            1,
        )

    row = 2
    if show_volume:
        colors = [COLORS["up"] if c >= o else COLORS["down"] for o, c in zip(df["open"], df["close"])]
        fig.add_trace(
            go.Bar(
                x=df["time"],
                y=df["volume"],
                name="Khối lượng (coin)",
                marker_color=colors,
                opacity=0.65,
            ),
            row,
            1,
        )
        row += 1
    if has_rsi:
        fig.add_trace(
            go.Scatter(
                x=df["time"],
                y=df["rsi_14"],
                name="RSI-14",
                line=dict(color=PALETTE["navy"], width=1.8),
            ),
            row,
            1,
        )
        for lvl in (30, 70):
            fig.add_hline(y=lvl, line_dash="dot", line_color=PALETTE["muted"], line_width=1, row=row, col=1)
        fig.update_yaxes(range=[0, 100], row=row, col=1)

    fig.update_layout(xaxis_rangeslider_visible=False)
    for ann in fig.layout.annotations:
        ann.font = dict(size=12, color=PALETTE["text"])
    return _style(fig, {1: 440, 2: 540, 3: 640}[len(panels)])


def build_comparison_chart(norm: pd.DataFrame, as_index: bool) -> go.Figure:
    col = "index_100" if as_index else "return_pct"
    fig = go.Figure()
    for sym, sub in norm.groupby("symbol"):
        fig.add_trace(
            go.Scatter(
                x=sub["time"],
                y=sub[col],
                mode="lines",
                name=sym,
                line=dict(color=SYMBOL_COLORS.get(sym, PALETTE["teal"]), width=2.3),
                customdata=sub["close"],
                hovertemplate=(
                    f"<b>{sym}</b>: %{{y:.3f}}"
                    + ("" if as_index else "%")
                    + " · $%{customdata:,.4f}<extra></extra>"
                ),
            )
        )
    fig.add_hline(y=100.0 if as_index else 0.0, line_dash="dot", line_color=PALETTE["muted"], line_width=1)
    fig.update_yaxes(title="Chỉ số (mốc cơ sở = 100)" if as_index else "Thay đổi so với mốc cơ sở (%)")
    return _style(fig, 440, top=28)


def build_bar_chart(overview: pd.DataFrame, col: str, title: str, fmt: str) -> go.Figure:
    data = overview.dropna(subset=[col]).sort_values(col, ascending=False)
    if col == "change_pct":
        colors = [COLORS["up"] if v >= 0 else COLORS["down"] for v in data[col]]
    else:
        colors = [SYMBOL_COLORS.get(s, PALETTE["teal"]) for s in data["symbol"]]
    fig = go.Figure(
        go.Bar(
            x=data["symbol"],
            y=data[col],
            marker_color=colors,
            text=[fmt.format(v) for v in data[col]],
            textposition="outside",
            textfont=dict(size=11, color=PALETTE["text"]),
        )
    )
    fig.update_layout(title=dict(text=title, font=dict(size=13, color=PALETTE["text"])), showlegend=False)
    return _style(fig, 320, top=44)


def build_anomaly_chart(df_sym: pd.DataFrame, events: pd.DataFrame, symbol: str) -> go.Figure:
    fig = go.Figure(
        go.Scatter(
            x=df_sym["time"],
            y=df_sym["close"],
            mode="lines",
            name=f"Giá {symbol}",
            line=dict(color=SYMBOL_COLORS.get(symbol, PALETTE["teal"]), width=2.2),
        )
    )
    if not events.empty:
        fig.add_trace(
            go.Scatter(
                x=events["time"],
                y=events["close_price"],
                mode="markers",
                name="Biến động bất thường",
                marker=dict(
                    symbol="diamond",
                    size=10,
                    color=PALETTE["warning"],
                    line=dict(width=1.2, color=PALETTE["navy"]),
                ),
                text=events["type"],
                customdata=events["description"],
                hovertemplate="<b>%{text}</b><br>%{customdata}<extra></extra>",
            )
        )
    return _style(fig, 340, top=24)
