"""Reusable Light Mode financial UI components and styling for Crypto Market Explorer."""
from html import escape
import re

from .config import PALETTE


def get_base_css() -> str:
    """Clean, minimal CSS implementing the Light Mode financial design system."""
    p = PALETTE
    return f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

html, body, [class*="css"] {{
    font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    color: {p['text']};
}}
.stApp {{
    background-color: {p['bg']};
}}
section[data-testid="stSidebar"] {{
    background-color: {p['card']};
    border-right: 1px solid {p['border']};
}}
header[data-testid="stHeader"] {{
    background: transparent;
}}
.block-container {{
    padding-top: 3.75rem;
    padding-bottom: 2rem;
    max-width: 1380px;
}}

/* Tabs */
.stTabs [data-baseweb="tab-list"] {{
    gap: 0.35rem;
    border-bottom: 1px solid {p['border']};
    padding-bottom: 0.2rem;
}}
.stTabs [data-baseweb="tab"] {{
    background-color: transparent;
    border-radius: 6px;
    padding: 0.45rem 0.9rem;
    font-weight: 500;
    color: {p['muted']};
}}
.stTabs [aria-selected="true"] {{
    background-color: {p['card']};
    color: {p['navy']};
    border: 1px solid {p['border']};
    font-weight: 600;
}}

/* Header */
.cme-header {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.75rem;
    background: {p['card']};
    border: 1px solid {p['border']};
    border-radius: 10px;
    padding: 0.9rem 1.25rem;
    margin-bottom: 1rem;
    box-shadow: 0 1px 2px rgba(18, 59, 54, 0.04);
}}
.cme-brand {{
    display: flex;
    align-items: center;
    gap: 0.75rem;
}}
.cme-logo {{
    width: 36px;
    height: 36px;
    border-radius: 8px;
    background: {p['navy']};
    color: {p['card']};
    display: flex;
    align-items: center;
    justify-content: center;
    font-weight: 700;
    font-size: 0.95rem;
    letter-spacing: 0.5px;
}}
.cme-title {{
    font-size: 1.05rem;
    font-weight: 700;
    letter-spacing: 0.04em;
    color: {p['navy']};
    line-height: 1.2;
}}
.cme-subtitle {{
    font-size: 0.8rem;
    color: {p['muted']};
    margin-top: 0.1rem;
}}
.cme-header-right {{
    display: flex;
    align-items: center;
    gap: 0.65rem;
    flex-wrap: wrap;
}}

/* Pills & Badges */
.cme-pill {{
    display: inline-flex;
    align-items: center;
    gap: 0.35rem;
    padding: 0.25rem 0.65rem;
    border-radius: 999px;
    font-size: 0.75rem;
    font-weight: 600;
    border: 1px solid {p['border']};
}}
.cme-pill-live {{ background: #E9F7F0; color: {p['up']}; border-color: {p['accent']}; }}
.cme-pill-warn {{ background: #FEF6E7; color: #9C6B14; border-color: #F3D9A4; }}
.cme-pill-down {{ background: #FDECEC; color: {p['down']}; border-color: #F5C2C2; }}
.cme-pill-muted {{ background: {p['bg']}; color: {p['muted']}; border-color: {p['border']}; }}

/* KPI Cards */
.cme-kpi-card {{
    background: {p['card']};
    border: 1px solid {p['border']};
    border-radius: 10px;
    padding: 0.95rem 1.1rem;
    box-shadow: 0 1px 2px rgba(18, 59, 54, 0.03);
    height: 100%;
}}
.cme-kpi-label {{
    font-size: 0.76rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.03em;
    color: {p['muted']};
    margin-bottom: 0.35rem;
}}
.cme-kpi-value {{
    font-size: 1.45rem;
    font-weight: 700;
    color: {p['text']};
    line-height: 1.2;
}}
.cme-kpi-delta {{
    font-size: 0.82rem;
    font-weight: 600;
    margin-top: 0.3rem;
}}
.cme-up {{ color: {p['up']}; }}
.cme-down {{ color: {p['down']}; }}
.cme-muted {{ color: {p['muted']}; }}

/* Market Pulse Card */
.cme-pulse-card {{
    background: {p['card']};
    border: 1px solid {p['border']};
    border-left: 4px solid {p['teal']};
    border-radius: 10px;
    padding: 1rem 1.2rem;
    margin: 0.75rem 0 1rem 0;
    box-shadow: 0 1px 2px rgba(18, 59, 54, 0.03);
}}
.cme-pulse-head {{
    font-size: 0.96rem;
    font-weight: 600;
    color: {p['navy']};
    margin-bottom: 0.45rem;
}}
.cme-pulse-list {{
    margin: 0;
    padding-left: 1.15rem;
    color: {p['text']};
    font-size: 0.87rem;
    line-height: 1.55;
}}

/* Section title */
.cme-section-title {{
    font-size: 0.95rem;
    font-weight: 600;
    color: {p['navy']};
    margin: 0.9rem 0 0.45rem 0;
}}

/* Activity Feed */
.cme-feed-item {{
    background: {p['card']};
    border: 1px solid {p['border']};
    border-radius: 8px;
    padding: 0.75rem 1rem;
    margin-bottom: 0.55rem;
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    gap: 1rem;
    flex-wrap: wrap;
}}
.cme-feed-meta {{
    display: flex;
    align-items: center;
    gap: 0.5rem;
    flex-wrap: wrap;
    margin-bottom: 0.25rem;
}}
.cme-feed-sym {{
    font-weight: 700;
    font-size: 0.9rem;
    color: {p['navy']};
}}
.cme-feed-time {{
    font-size: 0.78rem;
    color: {p['muted']};
}}
.cme-feed-desc {{
    font-size: 0.84rem;
    color: {p['text']};
}}
.cme-feed-val {{
    font-weight: 700;
    font-size: 0.92rem;
    color: {p['navy']};
    text-align: right;
    white-space: nowrap;
}}

/* Compact Sidebar System Monitor */
.cme-sys-box {{
    background: {p['bg']};
    border: 1px solid {p['border']};
    border-radius: 8px;
    padding: 0.7rem 0.8rem;
    font-size: 0.78rem;
    color: {p['text']};
    line-height: 1.55;
}}
.cme-sys-row {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 0.5rem;
}}
</style>
"""


def _bold_md_to_html(text: str) -> str:
    escaped = escape(text)
    return re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escaped)


def render_header(is_live: bool, status_label: str, updated_str: str, window_label: str) -> str:
    pill_cls = "cme-pill-live" if is_live else "cme-pill-warn"
    dot = "●"
    return f"""
<div class="cme-header">
  <div class="cme-brand">
    <div class="cme-logo">CM</div>
    <div>
      <div class="cme-title">CRYPTO MARKET EXPLORER</div>
      <div class="cme-subtitle">Real-time Market Monitoring &amp; Analytics · {escape(window_label)}</div>
    </div>
  </div>
  <div class="cme-header-right">
    <span class="cme-pill {pill_cls}">{dot} {escape(status_label)}</span>
    <span class="cme-pill cme-pill-muted">Cập nhật: {escape(updated_str)}</span>
  </div>
</div>
"""


def render_kpi_card(label: str, value: str, delta: str = "", tone: str = "muted") -> str:
    tone_cls = {"up": "cme-up", "down": "cme-down", "muted": "cme-muted"}.get(tone, "cme-muted")
    delta_html = f'<div class="cme-kpi-delta {tone_cls}">{escape(delta)}</div>' if delta else ""
    return f"""
<div class="cme-kpi-card">
  <div class="cme-kpi-label">{escape(label)}</div>
  <div class="cme-kpi-value">{escape(value)}</div>
  {delta_html}
</div>
"""


def render_market_pulse_card(headline: str, details: list[str], note: str = "") -> str:
    items = "".join(f"<li>{_bold_md_to_html(d)}</li>" for d in details)
    note_html = f'<div class="cme-subtitle" style="margin-top:0.45rem;">{escape(note)}</div>' if note else ""
    return f"""
<div class="cme-pulse-card">
  <div class="cme-pulse-head">Market Pulse — {escape(headline)}</div>
  <ul class="cme-pulse-list">{items}</ul>
  {note_html}
</div>
"""


def render_activity_item(time_str: str, symbol: str, ev_type: str, severity: str, value: str, z_score: float, desc: str) -> str:
    if "tăng" in ev_type.lower():
        type_cls = "cme-pill-live"
    elif "giảm" in ev_type.lower():
        type_cls = "cme-pill-down"
    else:
        type_cls = "cme-pill-warn"
    sev_cls = "cme-pill-down" if severity == "Cao" else "cme-pill-muted"
    return f"""
<div class="cme-feed-item">
  <div>
    <div class="cme-feed-meta">
      <span class="cme-feed-sym">{escape(symbol)}</span>
      <span class="cme-pill {type_cls}">{escape(ev_type)}</span>
      <span class="cme-pill {sev_cls}">Mức độ: {escape(severity)}</span>
      <span class="cme-feed-time">{escape(time_str)}</span>
    </div>
    <div class="cme-feed-desc">{escape(desc)}</div>
  </div>
  <div class="cme-feed-val">
    {escape(value)}<br>
    <span class="cme-feed-time">Z = {z_score:+.2f}</span>
  </div>
</div>
"""
