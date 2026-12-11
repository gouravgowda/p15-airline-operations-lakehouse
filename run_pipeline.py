"""P15 Airline Operations Lakehouse - local medallion pipeline. Pure stdlib.

Three layers, mirroring the AWS architecture exactly:

  BRONZE  output/bronze/   Raw files ingested AS-IS (zero cleaning).
                           Source of truth + an ingest manifest.
  SILVER  output/silver/   Cleaned + conformed:
                             - airports validated (bad UTC offset rejected)
                             - aircraft XML -> tabular
                             - schedules: LOCAL airport time -> UTC
                             - flight_events: OOOI variants normalised,
                               TAXI/epoch junk dropped, deduped (stays long)
                             - manifests: nested -> flat, FX -> INR
  GOLD    output/gold/     Business metrics:
                             - OOOI long -> wide pivot, delays, taxi/air/block
                             - flight_performance, otp_by_carrier_month,
                               airport_performance, delay_by_local_hour,
                               route_stats (haversine, load factor, RASK),
                               delay_propagation

  output/data_quality_report.csv   every defect found + what we did about it

Run:  python run_pipeline.py --sample
"""
import argparse
import csv
import json
import math
import shutil
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Documented sample FX rates (approx. Mar-2024). In production these come
# from a rates table refreshed daily -- never hard-code silently.
FX_TO_INR = {"INR": 1.0, "USD": 83.0, "AED": 22.6}
MIN_TURN_MIN = 35          # minimum turnaround time (minutes) - from sir's generator
EPOCH = datetime(1970, 1, 1)

EVENT_MAP = {
    "OUT": "OUT", "GATE OUT": "OUT",
    "OFF": "OFF", "WHEELS OFF": "OFF",
    "ON": "ON", "WHEELS ON": "ON",
    "IN": "IN", "GATE IN": "IN",
}

# Files ingested verbatim into Bronze (never modified at this layer).
BRONZE_FILES = [
    "airports/airports.json",
    "airlines/airlines.csv",
    "aircraft/aircraft.xml",
    "schedules/schedules.csv",
    "flight_events/flight_events.csv",
    "manifests/manifests.jsonl",
]


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    print(f"  wrote {path}  ({len(rows)} rows)")


def parse_ts(s, fmt="%Y-%m-%d %H:%M:%S"):
    try:
        return datetime.strptime(s.strip(), fmt)
    except (ValueError, AttributeError):
        return None


def fmt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt else ""


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def mins(a, b):
    """Minutes from b to a (a-b), or '' if either missing."""
    return int((a - b).total_seconds() // 60) if a and b else ""


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * r * math.asin(min(1.0, math.sqrt(a)))


def strip(rows):
    """Drop internal helper keys (leading underscore) before writing to CSV."""
    return [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="use bundled sample_data/")
    ap.add_argument("--input", default=None)
    ap.add_argument("--output", default="output")
    args = ap.parse_args()

    here = Path(__file__).resolve().parent
    src = Path(args.input) if args.input else here / "sample_data"
    out = Path(args.output) if Path(args.output).is_absolute() else here / args.output
    silver, gold = out / "silver", out / "gold"
    bronze = out / "bronze"
    dq = []  # data-quality findings: dict(layer, key, issue, action)

    def flag(layer, key, issue, action):
        dq.append({"layer": layer, "record_key": key, "issue": issue, "action": action})

    # ============================================================ BRONZE
    # Ingest raw files verbatim. Zero cleaning: Bronze is the audit trail and
    # the source of truth. In AWS this layer is literally "the file landed in
    # S3 raw/" + an ingest manifest for lineage.
    print("BRONZE  raw ingest (verbatim)")
    ingest = []
    for rel in BRONZE_FILES:
        s, d = src / rel, bronze / rel
        if not s.exists():
            print(f"  MISSING {rel} (skipped)")
            continue
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(s, d)
        ingest.append({"file": rel, "bytes": s.stat().st_size,
                       "ingested_at_utc": now_utc()})
    # converted helpers produced by convert_reference_files.py, if present
    for rel in ("aircraft/aircraft.csv", "airports/airports.jsonl"):
        s, d = src / rel, bronze / rel
        if s.exists():
            d.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(s, d)
            ingest.append({"file": rel, "bytes": s.stat().st_size,
                           "ingested_at_utc": now_utc()})
    write_csv(bronze / "_ingest_manifest.csv", ingest, ["file", "bytes", "ingested_at_utc"])

    # ---------- SILVER: airports (validate UTC offset) ----------
    print("SILVER  airports (validate offsets)")
    airports_raw = json.loads((src / "airports" / "airports.json").read_text(encoding="utf-8"))
    airports, airport_master = {}, []
    for a in airports_raw:
        off = float(a["utc_offset_hours"])
        if not (-12.0 <= off <= 14.0):       # real-world offset range
            flag("airports", a["iata"], f"utc_offset_hours={off} out of range [-12,14]", "REJECTED")
            continue
        airports[a["iata"]] = a
        airport_master.append(a)

    # ---------- SILVER: airlines + aircraft (XML -> tabular) ----------
    print("SILVER  airlines / aircraft (XML -> rows)")
    airline_rows = read_csv(src / "airlines" / "airlines.csv")
    carriers = {r["carrier_code"]: r for r in airline_rows}

    aircraft, aircraft_rows = {}, []
    xml_path = src / "aircraft" / "aircraft.xml"
    if xml_path.exists():
        for rec in ET.parse(xml_path).getroot().iter("record"):
            row = {c.tag: (c.text or "").strip() for c in rec}
            row["seats"] = int(row["seats"])
            aircraft[row["tail_number"]] = row
            aircraft_rows.append(row)

    # ---------- SILVER: schedules (LOCAL -> UTC) ----------
    print("SILVER  schedules (local -> UTC)")
    schedule_rows, schedules = [], {}
    for s in read_csv(src / "schedules" / "schedules.csv"):
        fid = s["flight_id"]
        if s["origin"] == s["dest"]:
            flag("schedules", fid, f"origin == dest ({s['origin']})", "REJECTED")
            continue
        if s["origin"] not in airports or s["dest"] not in airports:
            flag("schedules", fid, "unknown/invalid airport code", "REJECTED")
            continue
        dep_local = parse_ts(s["sched_dep_local"], "%Y-%m-%d %H:%M")
        arr_local = parse_ts(s["sched_arr_local"], "%Y-%m-%d %H:%M")
        if dep_local is None or arr_local is None:
            flag("schedules", fid, "unparseable schedule timestamp", "REJECTED")
            continue
        origin_off = float(airports[s["origin"]]["utc_offset_hours"])
        dest_off = float(airports[s["dest"]]["utc_offset_hours"])
        dep_utc = dep_local - timedelta(hours=origin_off)
        arr_utc = arr_local - timedelta(hours=dest_off)
        known_tail = s["tail_number"] in aircraft
        if not known_tail:
            flag("schedules", fid, f"unknown tail_number {s['tail_number']}", "KEPT, flagged UNKNOWN_TAIL")
        row = {
            "flight_id": fid, "carrier": s["carrier"], "flight_no": s["flight_no"],
            "tail_number": s["tail_number"], "origin": s["origin"], "dest": s["dest"],
            "sched_dep_local": fmt(dep_local), "sched_arr_local": fmt(arr_local),
            "sched_dep_utc": fmt(dep_utc), "sched_arr_utc": fmt(arr_utc),
            "dep_local_hour": dep_local.hour,
            "origin_offset": origin_off, "dest_offset": dest_off,
            "quality_flag": "" if known_tail else "UNKNOWN_TAIL",
            "_dep_utc": dep_utc, "_arr_utc": arr_utc, "_dep_local": dep_local,
        }
        schedules[fid] = row
        schedule_rows.append(row)

    # ---------- SILVER: flight events (normalise, validate, dedupe; stays LONG) ----------
    print("SILVER  flight_events (OOOI normalise + dedupe)")
    seen, long_rows = set(), []
    for e in read_csv(src / "flight_events" / "flight_events.csv"):
        fid, raw_type = e["flight_id"], e["event_type"]
        norm = EVENT_MAP.get(raw_type.strip().upper())
        if norm is None:
            flag("flight_events", fid, f"invalid event_type '{raw_type}'", "REJECTED")
            continue
        t = parse_ts(e["event_time_utc"])
        if t is None or t <= EPOCH + timedelta(days=1):
            flag("flight_events", fid, f"epoch/invalid timestamp '{e['event_time_utc']}'", "REJECTED")
            continue
        if fid not in schedules:
            flag("flight_events", fid, "flight_id not in schedules", "REJECTED")
            continue
        key = (fid, norm, t)
        if key in seen:
            flag("flight_events", fid, f"duplicate {norm} at {fmt(t)}", "DEDUPLICATED")
            continue
        seen.add(key)
        long_rows.append({"flight_id": fid, "event_type": norm, "event_time_utc": fmt(t), "source": e["source"]})

    # ---------- SILVER: manifests (flatten nested, FX -> INR, validate) ----------
    print("SILVER  manifests (flatten + FX -> INR)")
    manifest_rows, manifest_by_flight = [], {}
    for line in (src / "manifests" / "manifests.jsonl").read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        m = json.loads(line)
        fid = m["flight_id"]
        if fid not in schedules:
            flag("manifests", m.get("manifest_id", fid), f"flight_id {fid} not in schedules", "REJECTED")
            continue
        cabin, rev = m.get("cabin", {}), m.get("revenue", {})
        amount = float(rev.get("amount", 0))
        currency = str(rev.get("currency", "")).strip().upper()   # 'usd' -> 'USD'
        rate = FX_TO_INR.get(currency)
        issues = []
        if amount < 0:
            issues.append("NEGATIVE_REVENUE")
        if rate is None:
            issues.append("UNKNOWN_CURRENCY")
        eb, ebd = int(cabin.get("economy_booked", 0)), int(cabin.get("economy_boarded", 0))
        bb, bbd = int(cabin.get("business_booked", 0)), int(cabin.get("business_boarded", 0))
        if ebd > eb or bbd > bb:
            issues.append("BOARDED_EXCEEDS_BOOKED")
        seats = aircraft.get(schedules[fid]["tail_number"], {}).get("seats")
        if seats is not None and (ebd + bbd) > seats:
            issues.append(f"BOARDED_EXCEEDS_SEATS ({ebd + bbd}>{seats})")
        if issues:
            flag("manifests", m["manifest_id"], ";".join(issues), "KEPT, flagged")
        row = {
            "manifest_id": m["manifest_id"], "flight_id": fid,
            "economy_booked": eb, "economy_boarded": ebd,
            "business_booked": bb, "business_boarded": bbd,
            "booked_total": eb + bb, "boarded_total": ebd + bbd,
            "revenue_amount": amount, "revenue_currency": currency,
            "revenue_inr": round(amount * rate, 2) if rate is not None else "",
            "dcs_system": m.get("dcs_system", ""), "closed_at": m.get("closed_at", ""),
            "quality_flag": ";".join(issues),
        }
        manifest_rows.append(row)
        manifest_by_flight[fid] = row

    write_csv(silver / "airports.csv", airport_master,
              ["iata", "airport_name", "city", "country", "latitude", "longitude", "utc_offset_hours"])
    write_csv(silver / "airlines.csv", airline_rows, ["carrier_code", "airline_name", "alliance"])
    write_csv(silver / "aircraft.csv", aircraft_rows,
              ["tail_number", "aircraft_type", "seats", "carrier_code", "delivered"])
    write_csv(silver / "schedules.csv", strip(schedule_rows),
              ["flight_id", "carrier", "flight_no", "tail_number", "origin", "dest",
               "sched_dep_local", "sched_arr_local", "sched_dep_utc", "sched_arr_utc",
               "dep_local_hour", "origin_offset", "dest_offset", "quality_flag"])
    write_csv(silver / "flight_events.csv", long_rows,
              ["flight_id", "event_type", "event_time_utc", "source"])
    write_csv(silver / "manifests.csv", manifest_rows,
              ["manifest_id", "flight_id", "economy_booked", "economy_boarded", "business_booked",
               "business_boarded", "booked_total", "boarded_total", "revenue_amount",
               "revenue_currency", "revenue_inr", "dcs_system", "closed_at", "quality_flag"])

    # ============================================================ GOLD
    # ---------- OOOI long -> wide pivot (GOLD responsibility) ----------
    print("GOLD    OOOI pivot (long -> wide) + sequence invariant")
    wide = defaultdict(dict)
    for r in long_rows:
        t = parse_ts(r["event_time_utc"])
        k = r["event_type"]
        if k not in wide[r["flight_id"]] or t < wide[r["flight_id"]][k]:
            wide[r["flight_id"]][k] = t

    wide_rows = []
    for fid in sorted(schedules):
        w = wide.get(fid, {})
        seq_flag = ""
        if all(k in w for k in ("OUT", "OFF", "ON", "IN")):
            if not (w["OUT"] < w["OFF"] < w["ON"] < w["IN"]):
                seq_flag = "INVALID_SEQUENCE"
                flag("flight_events", fid, "OOOI out of order (not OUT<OFF<ON<IN)", "KEPT, flagged")
        wide_rows.append({
            "flight_id": fid,
            "out_time_utc": fmt(w.get("OUT")), "off_time_utc": fmt(w.get("OFF")),
            "on_time_utc": fmt(w.get("ON")), "in_time_utc": fmt(w.get("IN")),
            "quality_flag": seq_flag,
        })
    write_csv(gold / "_oooi_wide.csv", wide_rows,
              ["flight_id", "out_time_utc", "off_time_utc", "on_time_utc", "in_time_utc", "quality_flag"])

    # ---------- GOLD: flight legs / performance ----------
    print("GOLD    flight_performance")
    leg_rows = []
    for fid, s in schedules.items():
        w = wide.get(fid, {})
        complete = all(k in w for k in ("OUT", "OFF", "ON", "IN"))
        seq_flag = ""
        if complete and not (w["OUT"] < w["OFF"] < w["ON"] < w["IN"]):
            seq_flag = "INVALID_SEQUENCE"
        man = manifest_by_flight.get(fid, {})
        ac = aircraft.get(s["tail_number"], {})
        leg = {
            "flight_id": fid, "carrier": s["carrier"], "flight_no": s["flight_no"],
            "tail_number": s["tail_number"], "aircraft_type": ac.get("aircraft_type", ""),
            "seats": ac.get("seats", ""), "origin": s["origin"], "dest": s["dest"],
            "sched_dep_utc": fmt(s["_dep_utc"]), "sched_arr_utc": fmt(s["_arr_utc"]),
            "dep_local_hour": s["dep_local_hour"],
            "out_time_utc": fmt(w.get("OUT")), "off_time_utc": fmt(w.get("OFF")),
            "on_time_utc": fmt(w.get("ON")), "in_time_utc": fmt(w.get("IN")),
            "dep_delay_min": mins(w.get("OUT"), s["_dep_utc"]),
            "arr_delay_min": mins(w.get("IN"), s["_arr_utc"]),
            "taxi_out_min": mins(w.get("OFF"), w.get("OUT")),
            "air_time_min": mins(w.get("ON"), w.get("OFF")),
            "taxi_in_min": mins(w.get("IN"), w.get("ON")),
            "block_time_min": mins(w.get("IN"), w.get("OUT")),
            # A cancelled flight has NO OOOI rows at all; sample data has no
            # cancelled flag, so such flights are honestly labelled
            # INCOMPLETE_DATA rather than guessed as CANCELLED.
            "status": "COMPLETED" if complete else "INCOMPLETE_DATA",
            "quality_flag": ";".join(x for x in [s["quality_flag"], seq_flag] if x),
            "boarded_total": man.get("boarded_total", ""),
            "revenue_inr": man.get("revenue_inr", ""),
            "_dep_delay": mins(w.get("OUT"), s["_dep_utc"]),
            "_arr_delay": mins(w.get("IN"), s["_arr_utc"]),
        }
        leg_rows.append(leg)
    leg_rows.sort(key=lambda r: (r["sched_dep_utc"], r["flight_id"]))
    complete_legs = [r for r in leg_rows if r["status"] == "COMPLETED"]

    # ---------- GOLD: OTP by carrier-month (same airline group) ----------
    print("GOLD    otp_by_carrier_month / airport_performance / delay_by_local_hour")
    def avg(vals):
        vals = [v for v in vals if v != "" and v is not None]
        return round(sum(vals) / len(vals), 1) if vals else ""

    otp_groups = defaultdict(list)
    for r in complete_legs:
        otp_groups[(r["carrier"], r["sched_dep_utc"][:7])].append(r)   # YYYY-MM (UTC month)
    otp_rows = []
    for (carrier, month), rs in sorted(otp_groups.items()):
        otp_rows.append({
            "carrier_code": carrier,
            "airline_name": carriers.get(carrier, {}).get("airline_name", ""),
            "month": month, "flights": len(rs),
            "dep_otp_pct": round(100 * sum(1 for r in rs if r["_dep_delay"] <= 15) / len(rs), 1),
            "arr_otp_pct": round(100 * sum(1 for r in rs if r["_arr_delay"] <= 15) / len(rs), 1),
            "avg_dep_delay_min": avg([r["_dep_delay"] for r in rs]),
            "avg_arr_delay_min": avg([r["_arr_delay"] for r in rs]),
        })

    ap_groups = defaultdict(list)
    for r in complete_legs:
        ap_groups[r["origin"]].append(r)
    # NOTE: deliberately NOT named `airport_rows` -- that name holds the Silver
    # airport master, and shadowing it made Silver airports export empty.
    airport_perf_rows = [{
        "airport_iata": code, "city": airports[code]["city"], "flights_dep": len(rs),
        "dep_otp_pct": round(100 * sum(1 for x in rs if x["_dep_delay"] <= 15) / len(rs), 1),
        "avg_dep_delay_min": avg([x["_dep_delay"] for x in rs]),
    } for code, rs in sorted(ap_groups.items())]

    hr_groups = defaultdict(list)
    for r in complete_legs:
        hr_groups[schedules[r["flight_id"]]["dep_local_hour"]].append(r)
    hour_rows = [{
        "sched_dep_local_hour": h, "flights": len(rs),
        "avg_dep_delay_min": avg([x["_dep_delay"] for x in rs]),
        "dep_otp_pct": round(100 * sum(1 for x in rs if x["_dep_delay"] <= 15) / len(rs), 1),
    } for h, rs in sorted(hr_groups.items())]

    # ---------- GOLD: route stats (haversine, load factor, RASK) ----------
    print("GOLD    route_stats")
    route_groups = defaultdict(list)
    for r in leg_rows:    # all scheduled legs count for seats offered
        route_groups[(r["origin"], r["dest"])].append(r)
    route_rows = []
    for (o, d), rs in sorted(route_groups.items()):
        dist = haversine_km(airports[o]["latitude"], airports[o]["longitude"],
                            airports[d]["latitude"], airports[d]["longitude"])
        seats_offered = sum(int(r["seats"]) for r in rs if r["seats"] != "")
        boarded = sum(int(r["boarded_total"]) for r in rs if r["boarded_total"] != "")
        revenue = sum(float(r["revenue_inr"]) for r in rs if r["revenue_inr"] != "")
        route_rows.append({
            "origin": o, "dest": d, "flights": len(rs),
            "distance_km": round(dist, 1),
            "seats_offered": seats_offered, "boarded_total": boarded,
            "load_factor_pct": round(100 * boarded / seats_offered, 1) if seats_offered else "",
            "revenue_inr": round(revenue, 2),
            "rask_inr_per_seat_km": round(revenue / (dist * seats_offered), 4) if dist and seats_offered else "",
        })

    # ---------- GOLD: delay propagation along aircraft rotation ----------
    print("GOLD    delay_propagation")
    prop_rows = []
    by_tail = defaultdict(list)
    for r in complete_legs:
        by_tail[r["tail_number"]].append(r)
    for tail, rs in sorted(by_tail.items()):
        rs.sort(key=lambda x: x["sched_dep_utc"])
        for prev, cur in zip(rs, rs[1:]):
            ps, cs = schedules[prev["flight_id"]], schedules[cur["flight_id"]]
            sched_turn = int((cs["_dep_utc"] - ps["_arr_utc"]).total_seconds() // 60)
            buffer_min = sched_turn - MIN_TURN_MIN
            propagated = max(0, int(prev["_arr_delay"]) - buffer_min) if prev["_arr_delay"] != "" else ""
            prop_rows.append({
                "tail_number": tail,
                "prev_flight_id": prev["flight_id"], "flight_id": cur["flight_id"],
                "prev_arr_delay_min": prev["_arr_delay"],
                "scheduled_turn_min": sched_turn,
                "turn_buffer_min": buffer_min,
                "propagated_delay_min": propagated,
                "actual_dep_delay_min": cur["_dep_delay"],
                "own_delay_min": (cur["_dep_delay"] - propagated) if propagated != "" and cur["_dep_delay"] != "" else "",
            })

    # ---------- write GOLD outputs ----------
    print("Writing outputs to", out)
    write_csv(gold / "flight_performance.csv", strip(leg_rows),
              ["flight_id", "carrier", "flight_no", "tail_number", "aircraft_type", "seats",
               "origin", "dest", "sched_dep_utc", "sched_arr_utc", "dep_local_hour",
               "out_time_utc", "off_time_utc",
               "on_time_utc", "in_time_utc", "dep_delay_min", "arr_delay_min", "taxi_out_min",
               "air_time_min", "taxi_in_min", "block_time_min", "status", "quality_flag",
               "boarded_total", "revenue_inr"])
    write_csv(gold / "otp_by_carrier_month.csv", otp_rows,
              ["carrier_code", "airline_name", "month", "flights", "dep_otp_pct", "arr_otp_pct",
               "avg_dep_delay_min", "avg_arr_delay_min"])
    write_csv(gold / "airport_performance.csv", airport_perf_rows,
              ["airport_iata", "city", "flights_dep", "dep_otp_pct", "avg_dep_delay_min"])
    write_csv(gold / "delay_by_local_hour.csv", hour_rows,
              ["sched_dep_local_hour", "flights", "avg_dep_delay_min", "dep_otp_pct"])
    write_csv(gold / "route_stats.csv", route_rows,
              ["origin", "dest", "flights", "distance_km", "seats_offered", "boarded_total",
               "load_factor_pct", "revenue_inr", "rask_inr_per_seat_km"])
    write_csv(gold / "delay_propagation.csv", prop_rows,
              ["tail_number", "prev_flight_id", "flight_id", "prev_arr_delay_min",
               "scheduled_turn_min", "turn_buffer_min", "propagated_delay_min",
               "actual_dep_delay_min", "own_delay_min"])
    write_csv(out / "data_quality_report.csv", dq, ["layer", "record_key", "issue", "action"])

    n_completed = len(complete_legs)
    print(f"\nBRONZE files        = {len(ingest)}")
    print(f"SILVER schedules    = {len(schedule_rows)}  events={len(long_rows)}  manifests={len(manifest_rows)}")
    print(f"GOLD   legs         = {len(leg_rows)}  (COMPLETED={n_completed}, "
          f"INCOMPLETE_DATA={len(leg_rows) - n_completed})")
    print(f"DQ findings         = {len(dq)}  -> output/data_quality_report.csv")


if __name__ == "__main__":
    main()
