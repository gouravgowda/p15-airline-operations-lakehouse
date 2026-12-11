"""Test suite for P15 pipeline -- proves every planted defect is handled
and that the three medallion layers behave exactly as the architecture claims.

Run:  python test_pipeline.py            (no pytest needed)
      python -m pytest test_pipeline.py -v
"""
import csv
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def read(rel):
    with open(HERE / "output" / rel, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ============================================================ BRONZE layer
def test_bronze_ingests_every_source_verbatim():
    """Bronze must hold the raw files untouched + an ingest manifest."""
    manifest = read("bronze/_ingest_manifest.csv")
    files = {r["file"] for r in manifest}
    for expected in ("airports/airports.json", "airlines/airlines.csv",
                     "aircraft/aircraft.xml", "schedules/schedules.csv",
                     "flight_events/flight_events.csv", "manifests/manifests.jsonl"):
        assert expected in files, f"Bronze missing {expected}"
    # raw files must still contain the defects -- proving no cleaning happened
    raw_ev = (HERE / "output" / "bronze" / "flight_events" / "flight_events.csv").read_text(encoding="utf-8")
    assert "TAXI" in raw_ev and "1970-01-01 00:00:00" in raw_ev
    raw_ap = (HERE / "output" / "bronze" / "airports" / "airports.json").read_text(encoding="utf-8")
    assert "20" in raw_ap


# ============================================================ SILVER layer
def test_pipeline_runs():
    r = subprocess.run([sys.executable, str(HERE / "run_pipeline.py"), "--sample"],
                       capture_output=True, text=True, cwd=HERE)
    assert r.returncode == 0, r.stdout + r.stderr


def test_bad_offset_airport_rejected():
    ports = read("silver/airports.csv")
    assert [p["iata"] for p in ports] == ["DEL", "BOM", "DXB"]
    dq = read("data_quality_report.csv")
    assert any(d["layer"] == "airports" and d["record_key"] == "XYZ"
               and d["action"] == "REJECTED" for d in dq)


def test_local_to_utc_conversion():
    sched = {r["flight_id"]: r for r in read("silver/schedules.csv")}
    # DEL is UTC+5:30 -> 08:00 local becomes 02:30 UTC
    assert sched["AI101-20240301"]["sched_dep_utc"] == "2024-03-01 02:30:00"
    # DXB is UTC+4 -> 14:00 local becomes 10:00 UTC
    assert sched["AI103-20240301"]["sched_dep_utc"] == "2024-03-01 10:00:00"
    # arrival uses the DESTINATION offset: BOM 10:00 local -> 04:30 UTC
    assert sched["AI101-20240301"]["sched_arr_utc"] == "2024-03-01 04:30:00"


def test_origin_equals_dest_rejected():
    sched = read("silver/schedules.csv")
    assert not any(r["flight_id"] == "AI501-20240301" for r in sched)
    dq = read("data_quality_report.csv")
    assert any(d["record_key"] == "AI501-20240301" and d["action"] == "REJECTED" for d in dq)


def test_unknown_tail_flagged_not_dropped():
    sched = {r["flight_id"]: r for r in read("silver/schedules.csv")}
    assert sched["AI401-20240301"]["quality_flag"] == "UNKNOWN_TAIL"


def test_event_variants_normalised():
    rows = read("silver/flight_events.csv")
    assert {r["event_type"] for r in rows} <= {"OUT", "OFF", "ON", "IN"}
    # 'Gate Out', 'Wheels Off', 'in' must be mapped, not dropped
    ai102 = {r["event_type"] for r in rows if r["flight_id"] == "AI102-20240301"}
    assert {"OUT", "OFF", "ON", "IN"} <= ai102


def test_taxi_and_epoch_junk_rejected():
    dq = read("data_quality_report.csv")
    assert any("TAXI" in d["issue"] and d["action"] == "REJECTED" for d in dq)
    assert any("1970-01-01" in d["issue"] and d["action"] == "REJECTED" for d in dq)
    assert not any(r["event_time_utc"].startswith("1970")
                   for r in read("silver/flight_events.csv"))


def test_duplicate_event_deduplicated():
    dq = read("data_quality_report.csv")
    assert any("duplicate OUT" in d["issue"] and d["action"] == "DEDUPLICATED" for d in dq)
    outs = [r for r in read("silver/flight_events.csv")
            if r["flight_id"] == "AI103-20240301" and r["event_type"] == "OUT"]
    assert len(outs) == 1


def test_unknown_flight_rejected():
    dq = read("data_quality_report.csv")
    assert any(d["record_key"] == "XX999-20240301" and d["action"] == "REJECTED"
               and d["layer"] == "flight_events" for d in dq)


def test_silver_keeps_events_long_format():
    """Silver must NOT pivot -- turning OOOI long into wide is a GOLD job."""
    cols = list(read("silver/flight_events.csv")[0].keys())
    assert cols == ["flight_id", "event_type", "event_time_utc", "source"]


def test_manifest_flatten_and_fx():
    man = {r["manifest_id"]: r for r in read("silver/manifests.csv")}
    assert float(man["MF000000002"]["revenue_inr"]) == 166000.0    # 2000 USD * 83
    assert float(man["MF000000003"]["revenue_inr"]) == 203400.0    # 9000 AED * 22.6
    assert float(man["MF000000001"]["revenue_inr"]) == 725000.0    # INR untouched
    assert man["MF000000002"]["revenue_currency"] == "USD"         # lowercase 'usd' fixed


def test_manifest_boarding_violation_flagged():
    man = {r["manifest_id"]: r for r in read("silver/manifests.csv")}
    assert "BOARDED_EXCEEDS_SEATS" in man["MF000000003"]["quality_flag"]
    assert "MF000000004" not in man                                # unknown flight dropped


# ============================================================== GOLD layer
def test_gold_oooi_pivot():
    wide = {r["flight_id"]: r for r in read("gold/_oooi_wide.csv")}
    assert wide["AI101-20240301"]["out_time_utc"] == "2024-03-01 03:10:00"
    assert wide["AI101-20240301"]["in_time_utc"] == "2024-03-01 05:10:00"
    assert wide["AI301-20240301"]["quality_flag"] == "INVALID_SEQUENCE"   # ON before OFF
    assert wide["AI101-20240301"]["quality_flag"] == ""                   # healthy leg clean


def test_flight_performance_status_and_metrics():
    perf = {r["flight_id"]: r for r in read("gold/flight_performance.csv")}
    assert perf["AI101-20240301"]["status"] == "COMPLETED"
    # no OOOI events at all -> honestly INCOMPLETE_DATA, not a guessed CANCELLED
    assert perf["AI201-20240301"]["status"] == "INCOMPLETE_DATA"
    assert perf["AI101-20240301"]["dep_delay_min"] == "40"    # OUT 03:10 vs sched 02:30
    assert perf["AI101-20240301"]["taxi_out_min"] == "15"
    assert perf["AI101-20240301"]["air_time_min"] == "95"
    assert perf["AI101-20240301"]["taxi_in_min"] == "10"
    assert perf["AI101-20240301"]["block_time_min"] == "120"


def test_route_stats_distance_and_rask():
    routes = {(r["origin"], r["dest"]): r for r in read("gold/route_stats.csv")}
    del_bom = routes[("DEL", "BOM")]
    assert 1100 < float(del_bom["distance_km"]) < 1180     # real great-circle ~1138 km
    assert float(del_bom["rask_inr_per_seat_km"]) > 0


def test_otp_and_hour_aggregates():
    otp = read("gold/otp_by_carrier_month.csv")
    assert otp and otp[0]["carrier_code"] == "AI"
    assert float(otp[0]["dep_otp_pct"]) >= 0
    hours = read("gold/delay_by_local_hour.csv")
    assert hours and all(0 <= int(h["sched_dep_local_hour"]) <= 23 for h in hours)


def test_airport_performance_uses_silver_master():
    """Regression test: the Gold airport table once shadowed the Silver master
    variable, which silently emptied silver/airports.csv."""
    perf = {r["airport_iata"]: r for r in read("gold/airport_performance.csv")}
    assert set(perf) == {"DEL", "BOM", "DXB"}
    assert perf["DEL"]["city"] == "Delhi"
    assert int(perf["DEL"]["flights_dep"]) > 0
    assert len(read("silver/airports.csv")) == 3            # Silver still intact


def test_delay_propagation_computed():
    props = read("gold/delay_propagation.csv")
    assert props, "expected at least one rotation pair"
    p = props[0]
    for col in ("tail_number", "prev_flight_id", "flight_id", "scheduled_turn_min",
                "turn_buffer_min", "propagated_delay_min"):
        assert col in p
    assert int(p["turn_buffer_min"]) == int(p["scheduled_turn_min"]) - 35


if __name__ == "__main__":
    passed = failed = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"PASS  {name}")
                passed += 1
            except AssertionError as e:
                print(f"FAIL  {name}: {e}")
                failed += 1
            except Exception as e:
                print(f"ERROR {name}: {type(e).__name__}: {e}")
                failed += 1
    print(f"\n{passed} passed, {failed} failed")
    sys.exit(1 if failed else 0)
