# P15 — Airline Operations Lakehouse (Aviation)

**Problem.** The airline publishes its schedule in **local airport time**. Aircraft send ACARS **OOOI** events
(Gate **O**ut, Wheels **O**ff, Wheels **O**n, Gate **I**n) in **UTC**, one row per event (long format).
The departure-control system sends nested passenger manifests. Operations needs on-time performance (OTP),
cancellation rates, taxi times, **delay propagation** along each aircraft's rotation, and route economics.

## Architecture

```
 airports.json (UTC offsets) ─┐        SILVER                                                    GOLD
 airlines.xlsx ───────────────┤        schedules: local → UTC via origin/dest offsets             flight_performance (COMPLETED /
 aircraft.xml ────────────────┤                   (DEL +5:30, DXB +4, KTM +5:45 …)                  CANCELLED / INCOMPLETE_DATA)
 schedules.parquet (local) ───┼─▶ B ─▶ flight_events (long): event std, ±window check  ──┐        otp_by_carrier_month (≤15 min)
 flight_events.csv  70% ──────┤   R                                                       ├─pivot─▶ flight_legs (wide): OUT<OFF<ON<IN,
 manifests.jsonl    30% ──────┘   O    manifests: boarded ≤ booked ≤ seats, FX → INR      │          delays, taxi-out/in, air, block
                                  N                                                       │        delay_propagation (prev leg arrival
                                  Z                                                       │          delay vs scheduled turn buffer)
                                  E                                                       └──────▶ airport_performance · delay_by_local_hour
                                                                                                    route_stats (haversine km, load factor, RASK)
```

## Input files

| Source | Format | Share | Injected issues |
|---|---|---|---|
| airports | JSON | tiny | (sample: UTC offset +20) |
| airlines | XLSX | tiny | — |
| aircraft | XML | small | — |
| schedules | Parquet | ~5% | **local times**, unknown tail, duplicates (sample: origin = destination) |
| flight_events | CSV, one row per OOOI event | ~70% | `Gate Out`/`Wheels Off`/`in` variants, `TAXI`, epoch-zero timestamps, unknown flight, ON before OFF |
| manifests | JSONL, nested `cabin`, `revenue` | ~25% | boarded more than seats, negative revenue, mixed INR/USD/AED/`usd` |

## Key lessons
- **Time zones.** Delays are only correct after converting schedule times to UTC.
- **Long → wide pivot.** One OOOI row per event becomes one leg row with four timestamps. A sequence check catches out-of-order events.
- **Delay propagation.** A late inbound aircraft causes the late departure when its arrival delay is larger than the scheduled turn time minus the minimum turnaround.

## Run
```bash
python p15_airline_operations/run_pipeline.py --sample && pytest p15_airline_operations -v
```

## Extensions
Real IANA time zones with DST (`zoneinfo`), crew-duty legality checks, and a delay-cause breakdown (weather / ATC / technical).
