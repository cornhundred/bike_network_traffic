"""Annual trip-archive URL table for BIXI Montréal.

BIXI publishes one zip per year on ``bixi.com/en/open-data/``. The upload
path and filename scheme changed twice, so these URLs are scraped verbatim
from the page (Jan 2027) — do not guess patterns:

- 2014-2021: ``Historique-BIXI-YYYY.zip`` — per-month ``OD_YYYY-MM.csv``
  files (``start_date``/``start_station_code`` schema, ISO dates) plus a
  ``Stations_YYYY.csv`` lookup (``code,name,latitude,longitude``).
- 2022: ``DonneesOuverte2022.zip`` — a single annual CSV with embedded
  station names + coordinates and epoch-millisecond timestamps.
- 2023+: ``DonneesOuvertesYYYY_<months>.zip`` — same modern schema; the
  filename suffix encodes the months included (2026 has months 01-10).
"""

from __future__ import annotations

BIXI_ANNUAL_URLS: dict[int, str] = {
    2014: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2014.zip",
    2015: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2015.zip",
    2016: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2016.zip",
    2017: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2017.zip",
    2018: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2018.zip",
    2019: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2019.zip",
    2020: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2020.zip",
    2021: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2021.zip",
    2022: "https://cdn.bixi.com/wp-content/uploads/2023/08/DonneesOuverte2022.zip",
    2023: "https://cdn.bixi.com/wp-content/uploads/2024/01/DonneesOuvertes2023_12.zip",
    2024: "https://cdn.bixi.com/wp-content/uploads/2025/01/DonneesOuvertes2024_010203040506070809101112.zip",
    2025: "https://cdn.bixi.com/wp-content/uploads/2026/02/DonneesOuvertes2025_010203040506070809101112.zip",
    2026: "https://cdn.bixi.com/wp-content/uploads/2026/11/DonneesOuvertes2026_01020304050607080910.zip",
}
