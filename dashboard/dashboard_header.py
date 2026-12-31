"""Header of the dashboard: the question, answered by two supermarket price tags."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd

TITLE = "Is shelf inflation the same as the official CPI?"

_STYLE = """
<style>
.gondola-header { background: #12372A; color: #F7F3E8; border-radius: 16px;
  padding: clamp(1.25rem, 4vw, 2.25rem);
  display: flex; flex-wrap: wrap; gap: 2rem; align-items: center; justify-content: space-between; }
.gondola-question { flex: 1 1 20rem; }
.gondola-question h1 { color: inherit; font-size: clamp(1.8rem, 4vw, 2.7rem); line-height: 1.12;
  font-weight: 800; margin: 0 0 .75rem; padding: 0; }
.gondola-question p { color: inherit; opacity: .85; margin: 0; }
.gondola-tags { display: flex; gap: 1rem; border-top: 8px solid #3E6253; }
.gondola-tag { color: #12372A; border-radius: 0 0 8px 8px; flex: 1;
  padding: 1rem clamp(.7rem, 2vw, 1.4rem);
  transform-origin: top center; animation: gondola-hang .9s ease-out; }
.gondola-tag span { display: block; font-size: .85rem; font-weight: 600; white-space: nowrap; }
.gondola-tag strong { display: block; font-size: clamp(1.7rem, 4vw, 2.7rem); line-height: 1.15;
  font-weight: 800; }
.gondola-shelf { background: #FFD23F; }
.gondola-cpi { background: #F7F3E8; }
@keyframes gondola-hang { 0% { transform: rotate(-5deg); } 45% { transform: rotate(3deg); }
  75% { transform: rotate(-1deg); } 100% { transform: none; } }
@media (prefers-reduced-motion: reduce) { .gondola-tag { animation: none; } }
</style>
"""


def header_html(comparison: pd.DataFrame, place: str, source: str) -> str:
    """Build the header with the latest month that has both a shelf index and a CPI.

    Args:
        comparison: Output of ``cpi_comparison``.
        place: Name of the selected geography.
        source: Who publishes its CPI.

    Returns:
        The HTML of the header, without the price tags if there is nothing to compare yet.
    """
    detail = "Packaged food and drinks in Argentine supermarkets, from the prices they publish."
    tags = ""
    both = comparison.dropna(subset=["shelf_index", "cpi_index"])
    if not both.empty:
        base, latest = both.iloc[0], both.iloc[-1]
        detail = (
            f"Food prices in {place}, {base['price_month']:%B %Y} to {latest['price_month']:%B %Y}."
        )
        tags = (
            '<div class="gondola-tags">'
            '<div class="gondola-tag gondola-shelf"><span>Packaged, on shelf</span>'
            f"<strong>{latest['shelf_index'] - 100:+.1f}%</strong></div>"
            f'<div class="gondola-tag gondola-cpi"><span>Official CPI ({source})</span>'
            f"<strong>{latest['cpi_index'] - 100:+.1f}%</strong></div></div>"
        )
    return (
        f'{_STYLE}<div class="gondola-header"><div class="gondola-question">'
        f"<h1>{TITLE}</h1><p>{detail}</p></div>{tags}</div>"
    )
