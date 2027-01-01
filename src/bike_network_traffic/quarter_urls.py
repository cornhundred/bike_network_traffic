"""Quarterly trip-archive URL tables for the Revolution BTS cities.

LA Metro Bike Share and Indego publish one zipped CSV per quarter from
WordPress ``wp-content/uploads`` with irregular filenames (``-v2``, ``-1``,
``-2`` suffixes, ``gbfs_trips`` stems, upload months that do not match the
quarter). These tables are scraped verbatim from each data page
(``bikeshare.metro.net/about/data/``, ``rideindego.com/about/data/``) and
are the single source of truth for download URLs — do not guess patterns.

Station tables are single current snapshots (updated 2026-10-15 on both
pages); trip files carry station *ids* only, so names come from these.
"""

from __future__ import annotations

LA_QUARTER_URLS: dict[tuple[int, int], str] = {
    (
        2016,
        3,
    ): "https://bikeshare.metro.net/wp-content/uploads/2021/11/MetroBikeShare_2016_Q3_trips-2.zip",
    (
        2016,
        4,
    ): "https://bikeshare.metro.net/wp-content/uploads/2018/09/metro-bike-share-trips-2016-q4.csv.zip",
    (
        2017,
        1,
    ): "https://bikeshare.metro.net/wp-content/uploads/2021/11/la_metro_gbfs_trips_Q1_2017-2.zip",
    (
        2017,
        2,
    ): "https://bikeshare.metro.net/wp-content/uploads/2017/07/la_metro_gbfs_trips_Q2_2017.csv.zip",
    (
        2017,
        3,
    ): "https://bikeshare.metro.net/wp-content/uploads/2016/10/metro-bike-share-trips-2017-q3.csv.zip",
    (
        2017,
        4,
    ): "https://bikeshare.metro.net/wp-content/uploads/2018/02/metro-bike-share-trips-2017-q4-v2.csv.zip",
    (
        2018,
        1,
    ): "https://bikeshare.metro.net/wp-content/uploads/2018/04/metro-bike-share-trips-2018-q1.csv.zip",
    (
        2018,
        2,
    ): "https://bikeshare.metro.net/wp-content/uploads/2018/08/metro-bike-share-trips-2018-q2.csv.zip",
    (
        2018,
        3,
    ): "https://bikeshare.metro.net/wp-content/uploads/2018/10/metro-bike-share-trips-2018-q3.csv.zip",
    (
        2018,
        4,
    ): "https://bikeshare.metro.net/wp-content/uploads/2019/01/metro-bike-share-trips-2018-q4.csv.zip",
    (
        2019,
        1,
    ): "https://bikeshare.metro.net/wp-content/uploads/2019/04/metro-bike-share-trips-2019-q1.csv.zip",
    (
        2019,
        2,
    ): "https://bikeshare.metro.net/wp-content/uploads/2019/08/metro-bike-share-trips-2019-q2.csv.zip",
    (
        2019,
        3,
    ): "https://bikeshare.metro.net/wp-content/uploads/2019/10/metro-bike-share-trips-2019-q3-1.zip",
    (
        2019,
        4,
    ): "https://bikeshare.metro.net/wp-content/uploads/2020/01/metro-bike-share-trips-2019-q4.csv.zip",
    (
        2020,
        1,
    ): "https://bikeshare.metro.net/wp-content/uploads/2020/04/metro-bike-share-trips-2020-q1.zip",
    (2020, 2): "https://bikeshare.metro.net/wp-content/uploads/2021/03/metro-trips-2020-q2-v2.zip",
    (2020, 3): "https://bikeshare.metro.net/wp-content/uploads/2020/10/metro-trips-2020-q3.zip",
    (2020, 4): "https://bikeshare.metro.net/wp-content/uploads/2021/01/metro-trips-2020-q4.zip",
    (2021, 1): "https://bikeshare.metro.net/wp-content/uploads/2021/04/metro-trips-2021-q1-1.zip",
    (2021, 2): "https://bikeshare.metro.net/wp-content/uploads/2021/07/metro-trips-2021-q2.zip",
    (2021, 3): "https://bikeshare.metro.net/wp-content/uploads/2021/10/metro-trips-2021-q3.zip",
    (2021, 4): "https://bikeshare.metro.net/wp-content/uploads/2022/01/metro-trips-2021-q4.zip",
    (2022, 1): "https://bikeshare.metro.net/wp-content/uploads/2022/04/metro-trips-2022-q1.zip",
    (2022, 2): "https://bikeshare.metro.net/wp-content/uploads/2022/07/metro-trips-2022-q2.zip",
    (2022, 3): "https://bikeshare.metro.net/wp-content/uploads/2022/10/metro-trips-2022-q3.zip",
    (2022, 4): "https://bikeshare.metro.net/wp-content/uploads/2023/01/metro-trips-2022-q4.zip",
    (2023, 1): "https://bikeshare.metro.net/wp-content/uploads/2023/04/metro-trips-2023-q1.zip",
    (2023, 2): "https://bikeshare.metro.net/wp-content/uploads/2023/07/metro-trips-2023-q2.zip",
    (2023, 3): "https://bikeshare.metro.net/wp-content/uploads/2023/10/metro-trips-2023-q3.zip",
    (2023, 4): "https://bikeshare.metro.net/wp-content/uploads/2024/01/metro-trips-2023-q4.zip",
    (2024, 1): "https://bikeshare.metro.net/wp-content/uploads/2024/04/metro-trips-2024-q1.zip",
    (2024, 2): "https://bikeshare.metro.net/wp-content/uploads/2024/07/metro-trips-2024-q2.zip",
    (2024, 3): "https://bikeshare.metro.net/wp-content/uploads/2024/10/metro-trips-2024-q3.zip",
    (2024, 4): "https://bikeshare.metro.net/wp-content/uploads/2025/01/metro-trips-2024-q4.zip",
    (2025, 1): "https://bikeshare.metro.net/wp-content/uploads/2025/04/metro-trips-2025-q1.zip",
    (2025, 2): "https://bikeshare.metro.net/wp-content/uploads/2025/07/metro-trips-2025-q2.zip",
    (2025, 3): "https://bikeshare.metro.net/wp-content/uploads/2025/10/metro-trips-2025-q3.zip",
    (2025, 4): "https://bikeshare.metro.net/wp-content/uploads/2026/01/metro-trips-2025-q4.zip",
    (2026, 1): "https://bikeshare.metro.net/wp-content/uploads/2026/04/metro-trips-2026-q1.zip",
    (2026, 2): "https://bikeshare.metro.net/wp-content/uploads/2026/07/metro-trips-2026-q2.zip",
    (2026, 3): "https://bikeshare.metro.net/wp-content/uploads/2026/10/metro-trips-2026-q3.zip",
}

INDEGO_QUARTER_URLS: dict[tuple[int, int], str] = {
    (2015, 2): "https://www.rideindego.com/wp-content/uploads/2016/01/Indego_Trips_2015Q2.zip",
    (2015, 3): "https://www.rideindego.com/wp-content/uploads/2016/01/Indego_Trips_2015Q3.zip",
    (2015, 4): "https://rideindego.com/wp-content/uploads/2016/01/Indego_Trips_2015Q4.zip",
    (2016, 1): "https://www.rideindego.com/wp-content/uploads/2016/07/Indego_Trips_2016Q1.zip",
    (2016, 2): "https://www.rideindego.com/wp-content/uploads/2016/07/Indego_Trips_2016Q2.zip",
    (2016, 3): "https://www.rideindego.com/wp-content/uploads/2016/10/Q3_2016_trips.zip",
    (2016, 4): "https://www.rideindego.com/wp-content/uploads/2017/01/Indego_trips_Q4_2016.zip",
    (
        2017,
        1,
    ): "https://www.rideindego.com/wp-content/uploads/2017/04/indego_gbfs_trips_Q1_2017.zip",
    (
        2017,
        2,
    ): "https://www.rideindego.com/wp-content/uploads/2017/07/indego_gbfs_trips_Q2_2017.csv.zip",
    (2017, 3): "https://www.rideindego.com/wp-content/uploads/2015/12/indego-trips-2017-q3.csv.zip",
    (2017, 4): "https://www.rideindego.com/wp-content/uploads/2018/01/indego-trips-2017-q4.csv.zip",
    (2018, 1): "https://www.rideindego.com/wp-content/uploads/2018/04/indego-trips-2018-q1.csv.zip",
    (2018, 2): "https://www.rideindego.com/wp-content/uploads/2018/09/indego-trips-2018-q2.csv.zip",
    (2018, 3): "https://www.rideindego.com/wp-content/uploads/2019/01/indego-trips-2018-q3.csv.zip",
    (2018, 4): "https://www.rideindego.com/wp-content/uploads/2019/01/indego-trips-2018-q4.csv.zip",
    (2019, 1): "https://www.rideindego.com/wp-content/uploads/2019/04/indego-trips-2019-q1.csv.zip",
    (2019, 2): "https://www.rideindego.com/wp-content/uploads/2019/07/indego-trips-2019-q2.csv.zip",
    (2019, 3): "https://www.rideindego.com/wp-content/uploads/2019/10/indego-trips-2019-q3-1.zip",
    (2019, 4): "https://www.rideindego.com/wp-content/uploads/2020/01/indego-trips-2019-q4.csv.zip",
    (2020, 1): "https://www.rideindego.com/wp-content/uploads/2020/04/indego-trips-2020-q1.csv.zip",
    (2020, 2): "https://www.rideindego.com/wp-content/uploads/2020/08/indego-trips-2020-q2.zip",
    (2020, 3): "https://www.rideindego.com/wp-content/uploads/2020/10/indego-trips-2020-q3.zip",
    (2020, 4): "https://www.rideindego.com/wp-content/uploads/2021/01/indego-trips-2020-q4.zip",
    (2021, 1): "https://www.rideindego.com/wp-content/uploads/2021/04/indego-trips-2021-q1.zip",
    (2021, 2): "https://www.rideindego.com/wp-content/uploads/2021/07/indego-trips-2021-q2.zip",
    (2021, 3): "https://www.rideindego.com/wp-content/uploads/2021/10/indego-trips-2021-q3.zip",
    (2021, 4): "https://www.rideindego.com/wp-content/uploads/2022/01/indego-trips-2021-q4.zip",
    (2022, 1): "https://www.rideindego.com/wp-content/uploads/2022/04/indego-trips-2022-q1.zip",
    (2022, 2): "https://www.rideindego.com/wp-content/uploads/2022/07/indego-trips-2022-q2.zip",
    (2022, 3): "https://www.rideindego.com/wp-content/uploads/2022/12/indego-trips-2022-q3.zip",
    (2022, 4): "https://www.rideindego.com/wp-content/uploads/2023/01/indego-trips-2022-q4.zip",
    (2023, 1): "https://www.rideindego.com/wp-content/uploads/2023/04/indego-trips-2023-q1.zip",
    (2023, 2): "https://www.rideindego.com/wp-content/uploads/2023/07/indego-trips-2023-q2.zip",
    (2023, 3): "https://www.rideindego.com/wp-content/uploads/2023/10/indego-trips-2023-q3.zip",
    # The data page's "2023 Q4" link is mis-pointed at the 2024-q3 file
    # (same href twice); the real 2023-q4 zip follows the upload-month
    # pattern and verifies with a Range probe (5.58 MB, PK zip).
    (2023, 4): "https://www.rideindego.com/wp-content/uploads/2024/01/indego-trips-2023-q4.zip",
    (2024, 1): "https://www.rideindego.com/wp-content/uploads/2024/04/indego-trips-2024-q1.zip",
    (2024, 2): "https://www.rideindego.com/wp-content/uploads/2024/07/indego-trips-2024-q2.zip",
    (2024, 3): "https://www.rideindego.com/wp-content/uploads/2024/10/indego-trips-2024-q3.zip",
    (2024, 4): "https://www.rideindego.com/wp-content/uploads/2025/01/indego-trips-2024-q4.zip",
    (2025, 1): "https://www.rideindego.com/wp-content/uploads/2025/04/indego-trips-2025-q1.zip",
    (2025, 2): "https://www.rideindego.com/wp-content/uploads/2025/07/indego-trips-2025-q2.zip",
    (2025, 3): "https://www.rideindego.com/wp-content/uploads/2025/10/indego-trips-2025-q3.zip",
    (2025, 4): "https://www.rideindego.com/wp-content/uploads/2026/01/indego-trips-2025-q4.zip",
    (2026, 1): "https://www.rideindego.com/wp-content/uploads/2026/04/indego-trips-2026-q1.zip",
    (2026, 2): "https://www.rideindego.com/wp-content/uploads/2026/07/indego-trips-2026-q2.zip",
    (2026, 3): "https://www.rideindego.com/wp-content/uploads/2026/10/indego-trips-2026-Q3.zip",
}

LA_STATION_TABLE_URL: str = "https://bikeshare.metro.net/wp-content/uploads/2026/10/metro-bike-share-stations-2026-10-15.csv"
INDEGO_STATION_TABLE_URL: str = (
    "https://www.rideindego.com/wp-content/uploads/2026/10/indego-stations-2026-10-15.csv"
)
