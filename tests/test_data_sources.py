"""Attribution guardrails: every city's data source is documented, and
Portland's post-2020 sharing change is pinned so manual CSVs are not
ingested from the wrong place.

Portland's trip-level archive froze in 2020-08; PBOT now shares only
aggregated quarterly MDS metrics via the Ride Report dashboard
(© Ride Report, no public license). Ingesting those aggregates — or
scraping the dashboard — would misattribute and misuse the data.
"""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "DATA_SOURCES.md"
INDEX = ROOT / "index.html"
DATA_PY = ROOT / "src" / "bike_network_traffic" / "data.py"


def test_data_sources_doc_covers_all_cities() -> None:
    text = SOURCES.read_text(encoding="utf-8")
    for city in (
        "nyc",
        "boston",
        "dc",
        "chicago",
        "baywheels",
        "portland",
        "columbus",
        "losangeles",
        "philadelphia",
        "austin",
        "pittsburgh",
        "montreal",
    ):
        assert f"`{city}`" in text


def test_portland_sharing_change_is_documented() -> None:
    text = SOURCES.read_text(encoding="utf-8")
    # The frozen pre-Lyft archive is the only trip-level source.
    assert "biketown-tripdata-public" in text
    assert "2020-08" in text
    # The post-2020 channel: PBOT + Ride Report aggregates, no license.
    assert "public.ridereport.com/pdx" in text
    assert "© Ride Report" in text
    assert "no public license" in text.lower() or "no public" in text.lower()
    # The rule: dashboard aggregates must not be ingested.
    assert "Do not scrape or" in text or "must not be ingested" in text.lower()
    # Attribution wording: PBOT owns the program, Lyft operates it.
    assert "Portland Bureau of Transportation" in text
    assert "operated by Lyft" in text


def test_portland_spec_comment_records_the_rule() -> None:
    text = DATA_PY.read_text(encoding="utf-8")
    start = text.index('"portland": _CitySpec')
    spec = text[start : start + 1200]
    assert "Ride Report" in spec
    assert "DATA_SOURCES.md" in spec


def test_homepage_attributes_portland() -> None:
    text = INDEX.read_text(encoding="utf-8")
    assert "Data sources &amp; attribution" in text
    assert "PBOT pre-Lyft archive" in text
    assert "https://public.ridereport.com/pdx" in text
    assert 'href="DATA_SOURCES.md"' in text
