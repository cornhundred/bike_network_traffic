"""Phase 2 adapters (Austin, POGOH, BIXI) — network-free, real headers.

Fixtures are copied from live sample files (Austin Socrata tyfh-5r8s,
WPRDC POGOH/Healthy Ride, BIXI annual zips) so the adapters stay pinned
to the sources' actual schemas.
"""

from __future__ import annotations

import pandas as pd
import pytest

from bike_network_traffic import data as data_mod


def test_phase2_specs_wired() -> None:
    assert data_mod.CITIES["austin"].socrata == "tyfh-5r8s"
    assert data_mod.CITIES["pittsburgh"].ckan_trip == "pogoh-trip-data"
    assert data_mod.CITIES["pittsburgh"].ckan_archive == "healthyride-trip-data"
    assert data_mod.CITIES["pittsburgh"].ckan_station == "station-locations"
    assert data_mod.CITIES["pittsburgh"].ckan_station_archive == "healthyride-stations"
    urls = data_mod.CITIES["montreal"].annual_zip_urls
    assert sorted(urls) == list(range(2014, 2027))
    assert urls[2014].endswith("Historique-BIXI-2014.zip")
    assert urls[2022].endswith("DonneesOuverte2022.zip")


def test_read_austin_csv_derives_end_time_and_joins_kiosks() -> None:
    df = pd.DataFrame(
        {
            "trip_id": ["100616215"],
            "membership_type": ["Annual"],
            "bicycle_id": ["202"],
            "bike_type": ["EFIT"],
            "checkout_datetime": ["2026-01-01T00:01:00.000"],
            "checkout_date": ["2026-01-01T00:00:00.000"],
            "checkout_time": ["0:01:00"],
            "checkout_kiosk_id": ["10020"],
            "checkout_kiosk": ["W 3rd/West"],
            "return_kiosk_id": ["10028"],
            "return_kiosk": ["W 6th/Lavaca"],
            "trip_duration_minutes": ["5.15"],
            "month": ["1"],
            "year": ["2026"],
        }
    )
    out = data_mod._read_austin_csv(
        df, {"w 3rd/west": (30.268, -97.742), "w 6th/lavaca": (30.275, -97.748)}
    )
    row = out.iloc[0]
    assert row["start_station_id"] == 10020
    assert row["start_station_name"] == "W 3rd/West"
    assert row["start_lat"] == pytest.approx(30.268)
    assert row["end_lng"] == pytest.approx(-97.748)
    assert str(row["start_time"]) == "2026-01-01 00:01:00"
    # No end timestamp upstream: derived from duration (5.15 min).
    assert str(row["end_time"]) == "2026-01-01 00:06:09"


def test_read_pogoh_trip_joins_station_coords() -> None:
    df = pd.DataFrame(
        {
            "Closed Status": ["NORMAL"],
            "Duration": [205],
            "Start Station Id": [34],
            "Start Date": ["2026-11-30 23:57:47"],
            "Start Station Name": ["N Dithridge St & Centre Ave"],
            "End Date": ["2026-12-01 00:01:12"],
            "End Station Id": [33],
            "End Station Name": ["Schenley Dr & Schenley Dr Ext"],
            "Rider Type": ["Annual"],
        }
    )
    out = data_mod._read_pogoh_trip(df, {34: (40.44, -79.99), 33: (40.44, -79.93)})
    row = out.iloc[0]
    assert row["start_station_id"] == 34
    assert row["start_lat"] == pytest.approx(40.44)
    assert row["end_lng"] == pytest.approx(-79.93)
    assert str(row["start_time"]) == "2026-11-30 23:57:47"
    assert str(row["end_time"]) == "2026-12-01 00:01:12"


def test_read_healthy_ride_csv_blank_ids_stay_nan() -> None:
    df = pd.DataFrame(
        {
            "trip_id": [139914921, 139916218],
            "starttime": ["4/1/2022 0:58", "4/1/2022 1:37"],
            "stoptime": ["4/1/2022 1:03", "4/1/2022 1:50"],
            "bikeid": [70707, 70149],
            "tripduration": [300, 743],
            "from_station_id": ["", 1004],
            "from_station_name": ["BIKE 70707", "First Ave & B St (T Station)"],
            "to_station_id": ["", 1048],
            "to_station_name": ["BIKE 70707", "S 18th St & Sidney St"],
            "usertype": ["Subscriber", "Customer"],
        }
    )
    out = data_mod._read_healthy_ride_csv(df, {1004: (40.44, -79.99), 1048: (40.44, -79.98)})
    assert pd.isna(out.iloc[0]["start_station_id"])  # undocked bike: no station
    assert out.iloc[1]["start_lat"] == pytest.approx(40.44)
    assert str(out.iloc[1]["start_time"]) == "2022-04-01 01:37:00"


def test_read_bixi_legacy_csv_joins_station_lookup(tmp_path) -> None:
    (tmp_path / "Stations_2014.csv").write_text(
        "code,name,latitude,longitude\n"
        "6209,Milton / Clark,45.51252,-73.57062\n"
        "6436,Côte St-Antoine / Clarke,45.48645209646392,-73.59523415565491\n",
        encoding="utf-8",
    )
    od = tmp_path / "OD_2014-04.csv"
    od.write_text(
        "start_date,start_station_code,end_date,end_station_code,duration_sec,is_member\n"
        "2014-04-15 00:01,6209,2014-04-15 00:18,6436,1061,1\n",
        encoding="utf-8",
    )
    out = data_mod._read_bixi_csv(od)
    row = out.iloc[0]
    assert row["start_station_id"] == 6209
    assert row["start_station_name"] == "Milton / Clark"
    assert row["start_lat"] == pytest.approx(45.51252)
    assert row["end_lng"] == pytest.approx(-73.59523415565491)
    assert str(row["start_time"]) == "2014-04-15 00:01:00"


def test_read_bixi_modern_csv_epoch_ms_and_synthesized_ids(tmp_path) -> None:
    csv_path = tmp_path / "DonneesOuverte2022.csv"
    csv_path.write_text(
        "STARTSTATIONNAME,STARTSTATIONARRONDISSEMENT,STARTSTATIONLATITUDE,"
        "STARTSTATIONLONGITUDE,ENDSTATIONNAME,ENDSTATIONARRONDISSEMENT,"
        "ENDSTATIONLATITUDE,ENDSTATIONLONGITUDE,STARTTIMEMS,ENDTIMEMS\n"
        "St-Urbain / René-Lévesque,Ville-Marie,45.507838,-73.563136,"
        "Mansfield / Ste-Catherine,Ville-Marie,45.5013987,-73.5717863,"
        "1653343831220,1653344213703\n"
        "St-Urbain / René-Lévesque,Ville-Marie,45.507838,-73.563136,,,,,1653343831220,\n",
        encoding="utf-8",
    )
    out = data_mod._read_bixi_csv(csv_path)
    row = out.iloc[0]
    assert row["start_station_name"] == "St-Urbain / René-Lévesque"
    assert row["start_lat"] == pytest.approx(45.507838)
    assert str(row["start_time"]) == "2022-05-23 22:10:31.220000"
    # Blank end station stays NaN-ended.
    assert pd.isna(out.iloc[1]["end_station_id"])
