"""Calibrate per-OD payload bytes from Boston HTML + kernel mass ceilings."""
import json

from bike_network_traffic import get_bike_data
from bike_network_traffic.viz import compute_transition_topk

SEP = "||"

# --- 1. bytes per OD from the shipped Boston payload -------------------------
html = open("Boston_widget.html", encoding="utf-8").read()
i = html.find('"routes_payload"')
obj, _ = json.JSONDecoder().raw_decode(html, html.find("{", i))
blob = json.dumps(obj, separators=(",", ":"))
n_od = len(obj["route_by_od"])
print(f"boston payload: {len(blob)/1e6:.1f} MB for {n_od} ODs "
      f"= {len(blob)/n_od:.0f} bytes/OD")

# --- 2. kernel mass ceiling: same-station + unobserved ODs are uncoverable ---
for city, year, month in [("nyc", 2026, 3), ("chicago", 2026, None)]:
    ds = get_bike_data(city, year=year, month=month, return_trips=True)
    trips = ds.trips
    observed = {
        f"{a}{SEP}{b}"
        for a, b in trips.loc[trips.start_station_name != trips.end_station_name,
                              ["start_station_name", "end_station_name"]].itertuples(index=False)
    }
    topk = compute_transition_topk(ds.transition_prob)
    tot = same = unobs = 0.0
    for o, es in topk.items():
        for d, w in topk_o := es:
            w = float(w)
            tot += w
            k = f"{o}{SEP}{d}"
            if o == d:
                same += w
            elif k not in observed:
                unobs += w
    print(f"{city}: kernel mass 100% | same-station {100*same/tot:.1f}% "
          f"| unobserved {100*unobs/tot:.1f}% "
          f"| coverable ceiling {100*(tot-same-unobs)/tot:.1f}%")
from bike_network_traffic import get_bike_data
from bike_network_traffic.viz import compute_transition_topk

SEP = "||"
for city, year, month in [("nyc", 2026, 3), ("chicago", 2026, None)]:
    ds = get_bike_data(city, year=year, month=month, return_trips=True)
    trips = ds.trips
    counts = (trips[trips.start_station_name != trips.end_station_name]
              .groupby(["start_station_name", "end_station_name"]).size())
    order = counts.sort_values(ascending=False)
    total = float(order.sum())
    topk = compute_transition_topk(ds.transition_prob)
    edges = [(f"{o}{SEP}{d}", float(w))
             for o, es in topk.items() for d, w in es]
    tot_mass = sum(w for _, w in edges)
    print(f"{city}: kernel {len(edges)} edges, mass {tot_mass:.1f}", flush=True)
    for n in (60_000, 80_000, 100_000, 150_000):
        covered = {f"{a}{SEP}{b}" for a, b in order.index[:n]}
        trip_cov = float(order.iloc[:n].sum()) / total
        mass = sum(w for k, w in edges if k in covered)
        pairs = sum(1 for k, _ in edges if k in covered)
        print(f"  cap {n:>7,}: trips {100*trip_cov:5.1f}%  "
              f"kernel pairs {100*pairs/len(edges):5.1f}%  mass {100*mass/tot_mass:5.1f}%",
              flush=True)