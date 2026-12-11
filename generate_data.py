"""Generate >=100 MB of raw landing data for the Airline Operations lakehouse.

landing/
  airports/airports.json                JSON    - airport master with UTC offsets and coordinates
  airlines/airlines.xlsx                Excel   - carrier master
  aircraft/aircraft.xml                 XML     - fleet register (tail -> type, seats)
  schedules/schedules.parquet           Parquet - published schedule in LOCAL airport time
  flight_events/flight_events.csv       CSV     - ACARS OOOI events (OUT/OFF/ON/IN) in UTC, LONG format (~70%)
  manifests/manifests.jsonl             JSONL   - nested passenger manifests from the departure-control system (~30%)
"""
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from common.datagen import MB, cli, dirty, fill_until, ids, variants, write_file  # noqa: E402
from common.geo import haversine_km  # noqa: E402

AIRPORTS = {"DEL": ("Indira Gandhi Intl", "Delhi", "IN", 28.556, 77.100, 5.5),
            "BOM": ("Chhatrapati Shivaji Intl", "Mumbai", "IN", 19.089, 72.868, 5.5),
            "BLR": ("Kempegowda Intl", "Bengaluru", "IN", 13.199, 77.706, 5.5),
            "MAA": ("Chennai Intl", "Chennai", "IN", 12.990, 80.169, 5.5),
            "HYD": ("Rajiv Gandhi Intl", "Hyderabad", "IN", 17.240, 78.429, 5.5),
            "CCU": ("Netaji Subhas Intl", "Kolkata", "IN", 22.654, 88.447, 5.5),
            "DXB": ("Dubai Intl", "Dubai", "AE", 25.253, 55.365, 4.0),
            "SIN": ("Changi", "Singapore", "SG", 1.364, 103.991, 8.0),
            "KTM": ("Tribhuvan Intl", "Kathmandu", "NP", 27.697, 85.359, 5.75),
            "LHR": ("Heathrow", "London", "GB", 51.470, -0.454, 0.0)}
AIRPORT_P = [0.18, 0.18, 0.14, 0.1, 0.1, 0.08, 0.08, 0.06, 0.04, 0.04]
CARRIERS = {"AI": ("Air India", "Star Alliance"), "6E": ("IndiGo", "None"), "UK": ("Vistara", "Star Alliance"), "SG": ("SpiceJet", "None")}
AIRCRAFT_TYPES = {"A320": (180, 0), "A321": (220, 0), "B738": (189, 0), "B788": (256, 24), "ATR72": (70, 0)}
EVENT_VARIANTS = {"OUT": ["OUT", "out", "Gate Out"], "OFF": ["OFF", "Wheels Off"], "ON": ["ON", "Wheels On", "on"], "IN": ["IN", "in", "Gate In"]}
START = pd.Timestamp("2024-03-01")
N_DAYS, LEGS_PER_DAY, MIN_TURN = 90, 4, 35
EVENT_ROW_BYTES = 48


def generate(landing, target_mb=100, seed=42):
    landing = Path(landing)
    rng = np.random.default_rng(seed)
    codes = np.array(list(AIRPORTS))
    n_ap = len(codes)
    lat, lon = np.array([AIRPORTS[c][3] for c in codes]), np.array([AIRPORTS[c][4] for c in codes])
    offset = np.array([AIRPORTS[c][5] for c in codes])
    country = np.array([AIRPORTS[c][2] for c in codes])
    write_file(pd.DataFrame({"iata": codes, "airport_name": [AIRPORTS[c][0] for c in codes], "city": [AIRPORTS[c][1] for c in codes],
                             "country": country, "latitude": lat, "longitude": lon, "utc_offset_hours": offset}),
               landing / "airports" / "airports.json", "json")
    write_file(pd.DataFrame({"carrier_code": list(CARRIERS), "airline_name": [v[0] for v in CARRIERS.values()],
                             "alliance": [v[1] for v in CARRIERS.values()]}), landing / "airlines" / "airlines.xlsx", "xlsx")

    n_flights = max(200, math.ceil(target_mb * 0.7 * MB / (EVENT_ROW_BYTES * 4)))
    n_tails = max(2, math.ceil(n_flights / (N_DAYS * LEGS_PER_DAY)))
    tails = ids("VT-", np.arange(1, n_tails + 1), 4)
    carrier = rng.choice(list(CARRIERS), n_tails, p=[0.25, 0.4, 0.2, 0.15])
    actype = rng.choice(list(AIRCRAFT_TYPES), n_tails, p=[0.45, 0.2, 0.2, 0.08, 0.07])
    seats = np.array([AIRCRAFT_TYPES[t][0] for t in actype])
    business = np.array([AIRCRAFT_TYPES[t][1] for t in actype])
    write_file(pd.DataFrame({"tail_number": tails, "aircraft_type": actype, "seats": seats, "carrier_code": carrier,
                             "delivered": "2019-06-01"}), landing / "aircraft" / "aircraft.xml", "xml")

    loc = rng.choice(3, n_tails)
    first_offset = rng.integers(0, 240, n_tails)
    prev_in, prev_sched_arr = np.full(n_tails, -1e9), np.full(n_tails, -1e9)
    rec = {k: [] for k in ["tail", "day", "leg", "origin", "dest", "sched_dep", "sched_arr", "out", "off", "on", "in", "cancelled"]}
    for d in range(N_DAYS):
        sched_dep = np.maximum(d * 1440 + 60 + first_offset, prev_sched_arr + 60)
        for leg in range(LEGS_PER_DAY):
            dest = rng.choice(n_ap, n_tails, p=AIRPORT_P)
            dest = np.where(dest == loc, (dest + 1) % n_ap, dest)
            block = np.round((haversine_km(lat[loc], lon[loc], lat[dest], lon[dest]) / 780 * 60 + 35) / 5) * 5
            sched_arr = sched_dep + block
            hour_local = ((sched_dep + offset[loc] * 60) % 1440) / 60
            u = rng.random(n_tails)
            own = np.where(u < 0.6, rng.uniform(-5, 10, n_tails), np.where(u < 0.9, rng.uniform(10, 45, n_tails), rng.uniform(45, 240, n_tails)))
            out = np.maximum(sched_dep + own * (1 + hour_local / 24), prev_in + MIN_TURN)
            off_t = out + rng.gamma(4, 4, n_tails) + 5
            on_t = off_t + (block - 25) * rng.uniform(0.92, 1.08, n_tails)
            in_t = on_t + rng.gamma(3, 2.5, n_tails) + 3
            cancelled = rng.random(n_tails) < 0.015
            for k, v in zip(rec, [np.arange(n_tails), np.full(n_tails, d), np.full(n_tails, leg), loc, dest, sched_dep, sched_arr,
                                  out, off_t, on_t, in_t, cancelled]):
                rec[k].append(v)
            prev_in, prev_sched_arr = np.where(cancelled, sched_arr, in_t), sched_arr
            loc = dest
            sched_dep = sched_arr + rng.choice([45, 50, 60, 75], n_tails)
    f = {k: np.concatenate(v) for k, v in rec.items()}
    t, o, de = f["tail"], f["origin"], f["dest"]
    to_ts = lambda minutes: START + pd.to_timedelta(minutes, unit="min")
    op_date = (START + pd.to_timedelta(f["day"], unit="D")).strftime("%Y%m%d").to_numpy().astype(str)
    flight_no = (100 + t * LEGS_PER_DAY + f["leg"]).astype(str)
    flight_ids = np.char.add(np.char.add(np.char.add(carrier[t].astype(str), flight_no), "-"), op_date).astype(object)
    schedules = pd.DataFrame({
        "flight_id": flight_ids, "carrier": carrier[t], "flight_no": flight_no, "tail_number": tails[t],
        "origin": codes[o], "dest": codes[de],
        "sched_dep_local": to_ts(f["sched_dep"] + offset[o] * 60).strftime("%Y-%m-%d %H:%M"),
        "sched_arr_local": to_ts(f["sched_arr"] + offset[de] * 60).strftime("%Y-%m-%d %H:%M"),
    })
    write_file(dirty(schedules, rng, rate=0.001, corrupt={"tail_number": ["VT-XXXX"]}), landing / "schedules" / "schedules.parquet", "parquet")

    nc = np.flatnonzero(~f["cancelled"])
    times = np.stack([f["out"], f["off"], f["on"], f["in"]], axis=1)
    events = np.array(list(EVENT_VARIANTS))

    def oooi(rng, start, size):
        k = np.arange(start, start + size) % (len(nc) * 4)
        fl, e = nc[k // 4], k % 4
        df = pd.DataFrame({"flight_id": flight_ids[fl], "event_type": variants(events[e], EVENT_VARIANTS, rng),
                           "event_time_utc": to_ts(np.round(times[fl, e])).strftime("%Y-%m-%d %H:%M:%S"),
                           "source": rng.choice(["ACARS", "ACARS", "ACARS", "MANUAL"], size)})
        return dirty(df, rng, rate=0.002, corrupt={"event_time_utc": ["1970-01-01 00:00:00"], "event_type": ["TAXI"], "flight_id": ["XX999-20240301"]})

    dist = haversine_km(lat[o], lon[o], lat[de], lon[de])
    intl = (country[o] != "IN") | (country[de] != "IN")

    def manifests(rng, start, size):
        fl = nc[np.arange(start, start + size) % len(nc)]
        s, b = seats[t[fl]], business[t[fl]]
        e_seats = s - b
        eb = np.minimum((e_seats * rng.uniform(0.55, 1.05, size)).astype(int), e_seats + 5)
        bb = (b * rng.uniform(0.3, 1.0, size)).astype(int)
        e_board = np.minimum((eb * rng.uniform(0.9, 1.0, size)).astype(int), e_seats)
        b_board = (bb * rng.uniform(0.9, 1.0, size)).astype(int)
        pax_rev = np.where(intl[fl], dist[fl] * 0.09 + 40, dist[fl] * 4.5 + 2500)
        currency = np.where(intl[fl], np.where(codes[o[fl]] == "DXB", "AED", "USD"), "INR")
        amount = (e_board + 3 * b_board) * pax_rev * np.where(currency == "AED", 1 / 0.27, 1.0)
        df = pd.DataFrame({
            "manifest_id": ids("MF", np.arange(start + 1, start + size + 1), 9), "flight_id": flight_ids[fl],
            "cabin__economy_booked": eb, "cabin__economy_boarded": e_board, "cabin__business_booked": bb, "cabin__business_boarded": b_board,
            "revenue__amount": amount.round(2), "revenue__currency": currency,
            "dcs_system": rng.choice(["Altea", "Navitaire", "SITA"], size),
            "closed_at": to_ts(f["sched_dep"][fl] - 20).strftime("%Y-%m-%dT%H:%M:%S"),
        })
        return dirty(df, rng, rate=0.003, corrupt={"cabin__economy_boarded": ["999"], "revenue__amount": ["-100"], "flight_id": ["XX999-20240301"]})

    fill_until(landing / "flight_events" / "flight_events.csv", oooi, target_mb * 0.7, "csv", seed=seed + 1)
    fill_until(landing / "manifests" / "manifests.jsonl", manifests, target_mb * 0.3, "jsonl", seed=seed + 2)


if __name__ == "__main__":
    cli(generate, Path(__file__).resolve().parent)
