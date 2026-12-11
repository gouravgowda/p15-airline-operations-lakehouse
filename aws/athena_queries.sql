-- ============================================================================
-- P15 Airline Operations Lakehouse -- Amazon Athena query pack
-- Region: ap-southeast-2  |  Workgroup output: s3://p15-airline-lakehouse-gourav/athena-results/
-- Replace p15-airline-lakehouse-gourav everywhere before running.
--
-- RUN ORDER: Step 1 -> Step 2 -> Step 3 (catalog/raw)
--            -> Step 4 (SILVER CTAS: clean/conform only)
--            -> Step 5 (GOLD CTAS: pivot + metrics)
--            -> Step 6 (showcase queries for the viva)
--
-- LAYER RULE (matches the architecture diagram):
--   BRONZE = s3://p15-airline-lakehouse-gourav/raw/            raw files, ingested as-is
--   SILVER = s3://p15-airline-lakehouse-gourav/processed/silver/  cleaned, UTC-corrected, deduped
--   GOLD   = s3://p15-airline-lakehouse-gourav/processed/gold/    OOOI pivot + business metrics
-- The long->wide OOOI pivot is a GOLD transform, so flight_events_wide lives
-- under processed/gold/ even though it is built in the same SQL run.
-- ============================================================================

-- ---------------------------------------------------------------- STEP 1
-- Create the logical database (Topic 3: Glue Data Catalog)
CREATE DATABASE IF NOT EXISTS airline_db
COMMENT 'P15 Airline Operations Lakehouse';

-- Athena query results location must be set before any query runs:
--   Athena > Settings > Manage > Query result location:
--   s3://p15-airline-lakehouse-gourav/athena-results/
-- Without this every query fails with "No output location provided".


-- ---------------------------------------------------------------- STEP 2
-- RAW / BRONZE TABLES over S3 (external tables -- data stays in S3)
-- These are the tables the crawler was NOT able to infer cleanly, so we
-- declare them explicitly. Total control = reproducible for the viva.

-- 2a. Airports (JSONL -- use airports.jsonl produced by convert_reference_files.py)
--    IMPORTANT: JsonSerDe cannot read the pretty-printed JSON *array* that
--    sir's airports.json is. Keep the .json (Bronze truth) OUT of this
--    LOCATION, or the query fails with "JSON parse error".
--    Run upload_to_s3.py --split-airports, which lands:
--        s3://p15-airline-lakehouse-gourav/raw/airports/airports.json     (Bronze, untouched)
--        s3://p15-airline-lakehouse-gourav/raw/airports_jsonl/airports.jsonl  (queryable copy)
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.airports_raw (
  iata              string,
  airport_name      string,
  city              string,
  country           string,
  latitude          double,
  longitude         double,
  utc_offset_hours  double
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://p15-airline-lakehouse-gourav/raw/airports_jsonl/'
TBLPROPERTIES ('has_encrypted_data'='false');

-- 2b. Airlines (CSV)
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.airlines_raw (
  carrier_code  string,
  airline_name  string,
  alliance      string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'skip.header.line.count'='1')
LOCATION 's3://p15-airline-lakehouse-gourav/raw/airlines/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2c. Aircraft (CSV converted from XML)
--    The .xml original stays in s3://p15-airline-lakehouse-gourav/raw/aircraft/ as Bronze truth.
--    This table points at the converted copy, which upload_to_s3.py lands in
--    raw/aircraft_csv/. Nothing crawls XML; that limitation is stated openly.
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.aircraft_raw (
  tail_number    string,
  aircraft_type  string,
  seats          int,
  carrier_code   string,
  delivered      string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'skip.header.line.count'='1')
LOCATION 's3://p15-airline-lakehouse-gourav/raw/aircraft_csv/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2d. Schedules -- LOCAL times, exactly as published (do NOT relabel this UTC)
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.schedules_raw (
  flight_id        string,
  carrier          string,
  flight_no        string,
  tail_number      string,
  origin           string,
  dest             string,
  sched_dep_local  string,
  sched_arr_local  string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'skip.header.line.count'='1')
LOCATION 's3://p15-airline-lakehouse-gourav/raw/schedules/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2e. Flight events -- ACARS OOOI, LONG format, UTC
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.flight_events_raw (
  flight_id        string,
  event_type       string,
  event_time_utc   string,
  source           string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'skip.header.line.count'='1')
LOCATION 's3://p15-airline-lakehouse-gourav/raw/flight_events/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2f. Manifests -- nested JSONL (cabin{} / revenue{})
CREATE EXTERNAL TABLE IF NOT EXISTS airline_db.manifests_raw (
  manifest_id  string,
  flight_id    string,
  cabin        struct<
                 economy_booked:int,
                 economy_boarded:int,
                 business_booked:int,
                 business_boarded:int>,
  revenue      struct<amount:double, currency:string>,
  dcs_system   string,
  closed_at    string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://p15-airline-lakehouse-gourav/raw/manifests/'
TBLPROPERTIES ('has_encrypted_data'='false');


-- ---------------------------------------------------------------- STEP 2.5
-- SCHEMA INSPECTION -- screenshots for the report (Topic 4)
DESCRIBE airline_db.schedules_raw;
SHOW CREATE TABLE airline_db.manifests_raw;
DESCRIBE airline_db.flight_events_raw;

-- Row counts per source (proves crawler/table wiring works)
SELECT 'airports' AS src, COUNT(*) AS rows FROM airline_db.airports_raw
UNION ALL SELECT 'airlines', COUNT(*) FROM airline_db.airlines_raw
UNION ALL SELECT 'aircraft', COUNT(*) FROM airline_db.aircraft_raw
UNION ALL SELECT 'schedules', COUNT(*) FROM airline_db.schedules_raw
UNION ALL SELECT 'flight_events', COUNT(*) FROM airline_db.flight_events_raw
UNION ALL SELECT 'manifests', COUNT(*) FROM airline_db.manifests_raw;


-- ---------------------------------------------------------------- STEP 3
-- DATA-QUALITY PROOF QUERIES (these are the "we understood the mess" slides)

-- 3a. The bogus airport with utc_offset_hours = 20 must be visible here
--     (and must NOT appear in any clean/UTC-corrected output)
SELECT iata, city, utc_offset_hours
FROM airline_db.airports_raw
WHERE utc_offset_hours NOT BETWEEN -12 AND 14;      -- expect: XYZ, 20.0

-- 3b. Schedules that are physically impossible: origin == dest
SELECT flight_id, origin, dest FROM airline_db.schedules_raw WHERE origin = dest;

-- 3c. Unknown tails (tail in schedules but not in the fleet register)
SELECT s.flight_id, s.tail_number
FROM airline_db.schedules_raw s
LEFT JOIN airline_db.aircraft_raw a ON s.tail_number = a.tail_number
WHERE a.tail_number IS NULL;                        -- expect: AI401 / VT-ZZZ

-- 3d. Junk event rows: TAXI, epoch-zero, unknown flights
SELECT event_type, COUNT(*) FROM airline_db.flight_events_raw
WHERE upper(trim(event_type)) NOT IN ('OUT','OFF','ON','IN','GATE OUT','WHEELS OFF','WHEELS ON','GATE IN')
   OR event_time_utc = '1970-01-01 00:00:00'
GROUP BY event_type;                                -- expect: TAXI 1

SELECT DISTINCT flight_id FROM airline_db.flight_events_raw WHERE event_time_utc = '1970-01-01 00:00:00';

-- 3e. Duplicate OOOI events (same flight, same event, same timestamp)
SELECT flight_id, event_type, event_time_utc, COUNT(*) AS n
FROM airline_db.flight_events_raw
GROUP BY 1,2,3 HAVING COUNT(*) > 1;                 -- expect: AI103 OUT 10:10 x2

-- 3f. OOOI sequence violations (the AI301 case: ON before OFF)
--     Pivot on the fly, then test the ordering invariant.
WITH p AS (
  SELECT flight_id,
    max(CASE WHEN upper(trim(event_type)) IN ('OUT','GATE OUT') THEN event_time_utc END) AS t_out,
    max(CASE WHEN upper(trim(event_type)) IN ('OFF','WHEELS OFF') THEN event_time_utc END) AS t_off,
    max(CASE WHEN upper(trim(event_type)) IN ('ON','WHEELS ON') THEN event_time_utc END) AS t_on,
    max(CASE WHEN upper(trim(event_type)) IN ('IN','GATE IN') THEN event_time_utc END) AS t_in
  FROM airline_db.flight_events_raw
  GROUP BY flight_id
)
SELECT flight_id, t_out, t_off, t_on, t_in
FROM p
WHERE t_out IS NOT NULL
  AND NOT (t_out < t_off AND t_off < t_on AND t_on < t_in);   -- expect: AI301

-- 3g. Manifest anomalies: boarded > seats, negatives, mixed currencies
SELECT m.manifest_id, m.flight_id, m.revenue.currency AS currency,
       m.cabin.economy_boarded + m.cabin.business_boarded AS boarded,
       a.seats,
       m.revenue.amount
FROM airline_db.manifests_raw m
JOIN airline_db.schedules_raw s ON m.flight_id = s.flight_id
LEFT JOIN airline_db.aircraft_raw a ON s.tail_number = a.tail_number
WHERE (m.cabin.economy_boarded + m.cabin.business_boarded) > a.seats
   OR m.revenue.amount < 0
   OR upper(trim(m.revenue.currency)) NOT IN ('INR','USD','AED');

SELECT upper(trim(revenue.currency)) AS ccy_norm, COUNT(*) n
FROM airline_db.manifests_raw GROUP BY 1;           -- proves 'usd' needs upper()


-- ---------------------------------------------------------------- STEP 4
-- CTAS: CSV -> PARQUET SILVER layer (Topic 4's CTAS requirement)
-- Columnar + compressed = far cheaper scans for every query after this.
-- SILVER = cleaned & conformed only: LOCAL->UTC, FLATTEN, FX->INR, DEDUPE, QA.
-- No pivots or business metrics here -- those are Step 5 (GOLD).

-- 4a. Schedules: LOCAL -> UTC. This single expression IS the core lesson.
CREATE TABLE IF NOT EXISTS airline_db.schedules_silver
WITH (
  format = 'PARQUET',
  parquet_compression = 'SNAPPY',
  external_location = 's3://p15-airline-lakehouse-gourav/processed/silver/schedules_ctas/'
) AS
SELECT
  s.flight_id, s.carrier, s.flight_no, s.tail_number, s.origin, s.dest,
  date_parse(s.sched_dep_local, '%Y-%m-%d %H:%i')                                AS sched_dep_local_ts,
  date_parse(s.sched_arr_local, '%Y-%m-%d %H:%i')                                AS sched_arr_local_ts,
  date_parse(s.sched_dep_local, '%Y-%m-%d %H:%i')
    - CAST(round(o.utc_offset_hours * 60) AS bigint) * INTERVAL '1' MINUTE        AS sched_dep_utc,
  date_parse(s.sched_arr_local, '%Y-%m-%d %H:%i')
    - CAST(round(d.utc_offset_hours * 60) AS bigint) * INTERVAL '1' MINUTE        AS sched_arr_utc,
  hour(date_parse(s.sched_dep_local, '%Y-%m-%d %H:%i'))                          AS dep_local_hour,
  CASE WHEN a.tail_number IS NULL THEN 'UNKNOWN_TAIL' ELSE '' END                AS quality_flag
FROM airline_db.schedules_raw s
JOIN airline_db.airports_raw o ON s.origin = o.iata
JOIN airline_db.airports_raw d ON s.dest   = d.iata
LEFT JOIN airline_db.aircraft_raw a ON s.tail_number = a.tail_number
WHERE s.origin <> s.dest
  AND o.utc_offset_hours BETWEEN -12 AND 14      -- drops the XYZ bad-offset row
  AND d.utc_offset_hours BETWEEN -12 AND 14;

-- 4b. Flight events: normalise variants, drop junk, long -> wide pivot
--     NOTE: this pivot belongs to GOLD per the architecture diagram, so it
--     writes to processed/gold/ -- not processed/silver/.
CREATE TABLE IF NOT EXISTS airline_db.flight_events_wide
WITH (
  format = 'PARQUET',
  parquet_compression = 'SNAPPY',
  external_location = 's3://p15-airline-lakehouse-gourav/processed/gold/flight_events_wide/'
) AS
WITH norm AS (
  SELECT flight_id,
    CASE upper(trim(event_type))
      WHEN 'OUT' THEN 'OUT' WHEN 'GATE OUT' THEN 'OUT'
      WHEN 'OFF' THEN 'OFF' WHEN 'WHEELS OFF' THEN 'OFF'
      WHEN 'ON'  THEN 'ON'  WHEN 'WHEELS ON'  THEN 'ON'
      WHEN 'IN'  THEN 'IN'  WHEN 'GATE IN'    THEN 'IN'
    END AS ev,
    date_parse(event_time_utc, '%Y-%m-%d %H:%i:%s') AS ts
  FROM airline_db.flight_events_raw
)
SELECT
  n.flight_id,
  max(CASE WHEN ev='OUT' THEN ts END) AS out_time_utc,
  max(CASE WHEN ev='OFF' THEN ts END) AS off_time_utc,
  max(CASE WHEN ev='ON'  THEN ts END) AS on_time_utc,
  max(CASE WHEN ev='IN'  THEN ts END) AS in_time_utc
FROM norm n
JOIN airline_db.schedules_silver s ON n.flight_id = s.flight_id   -- known flights only
WHERE ev IS NOT NULL
  AND ts > TIMESTAMP '1970-01-02 00:00:00'
GROUP BY n.flight_id;

-- 4c. Manifests: flatten nested structs, normalise currency, FX -> INR
CREATE TABLE IF NOT EXISTS airline_db.manifests_silver
WITH (
  format = 'PARQUET',
  parquet_compression = 'SNAPPY',
  external_location = 's3://p15-airline-lakehouse-gourav/processed/silver/manifests_ctas/'
) AS
SELECT
  m.manifest_id, m.flight_id,
  m.cabin.economy_booked, m.cabin.economy_boarded,
  m.cabin.business_booked, m.cabin.business_boarded,
  (m.cabin.economy_booked + m.cabin.business_booked)   AS booked_total,
  (m.cabin.economy_boarded + m.cabin.business_boarded) AS boarded_total,
  m.revenue.amount                                     AS revenue_amount,
  upper(trim(m.revenue.currency))                      AS revenue_currency,
  m.revenue.amount * CASE upper(trim(m.revenue.currency))
                       WHEN 'INR' THEN 1.0
                       WHEN 'USD' THEN 83.0
                       WHEN 'AED' THEN 22.6
                     END                               AS revenue_inr,
  m.dcs_system, m.closed_at,
  CASE WHEN m.revenue.amount < 0 THEN 'NEGATIVE_REVENUE'
       WHEN m.cabin.economy_boarded > m.cabin.economy_booked THEN 'BOARDED_EXCEEDS_BOOKED'
       ELSE '' END                                     AS quality_flag
FROM airline_db.manifests_raw m
JOIN airline_db.schedules_silver s ON m.flight_id = s.flight_id;


-- ---------------------------------------------------------------- STEP 5
-- GOLD LAYER (all reading the Silver Parquet, all cheap)

-- 5a. flight_legs / performance: one wide row per flight with all four
--     timestamps, delays, taxi/air/block time, status.
CREATE TABLE IF NOT EXISTS airline_db.flight_performance
WITH (
  format = 'PARQUET', parquet_compression = 'SNAPPY',
  external_location = 's3://p15-airline-lakehouse-gourav/processed/gold/flight_performance/'
) AS
SELECT
  s.flight_id, s.carrier, s.flight_no, s.tail_number,
  a.aircraft_type, a.seats, s.origin, s.dest,
  s.sched_dep_utc, s.sched_arr_utc, s.dep_local_hour,
  w.out_time_utc, w.off_time_utc, w.on_time_utc, w.in_time_utc,
  date_diff('minute', s.sched_dep_utc, w.out_time_utc)  AS dep_delay_min,
  date_diff('minute', s.sched_arr_utc, w.in_time_utc)   AS arr_delay_min,
  date_diff('minute', w.out_time_utc, w.off_time_utc)   AS taxi_out_min,
  date_diff('minute', w.off_time_utc, w.on_time_utc)    AS air_time_min,
  date_diff('minute', w.on_time_utc, w.in_time_utc)     AS taxi_in_min,
  date_diff('minute', w.out_time_utc, w.in_time_utc)    AS block_time_min,
  CASE WHEN w.in_time_utc IS NULL THEN 'INCOMPLETE_DATA' ELSE 'COMPLETED' END AS status,
  CASE
    WHEN w.out_time_utc IS NOT NULL AND w.off_time_utc IS NOT NULL
     AND w.on_time_utc IS NOT NULL AND w.in_time_utc IS NOT NULL
     AND NOT (w.out_time_utc < w.off_time_utc AND w.off_time_utc < w.on_time_utc
              AND w.on_time_utc < w.in_time_utc)
    THEN concat_ws(';', nullif(s.quality_flag,''), 'INVALID_SEQUENCE')
    ELSE s.quality_flag
  END AS quality_flag,
  m.boarded_total, m.revenue_inr
FROM airline_db.schedules_silver s
LEFT JOIN airline_db.flight_events_wide w ON s.flight_id = w.flight_id
LEFT JOIN airline_db.aircraft_raw       a ON s.tail_number = a.tail_number
LEFT JOIN airline_db.manifests_silver   m ON s.flight_id = m.flight_id;

-- 5b. OTP by carrier-month (<=15 min = on time, the industry definition)
CREATE TABLE IF NOT EXISTS airline_db.otp_by_carrier_month
WITH (
  format='PARQUET', parquet_compression='SNAPPY',
  external_location='s3://p15-airline-lakehouse-gourav/processed/gold/otp_by_carrier_month/'
) AS
SELECT
  f.carrier AS carrier_code, c.airline_name,
  date_format(f.sched_dep_utc, '%Y-%m') AS month,
  count(*) AS flights,
  round(100.0 * sum(CASE WHEN f.dep_delay_min <= 15 THEN 1 ELSE 0 END) / count(*), 1) AS dep_otp_pct,
  round(100.0 * sum(CASE WHEN f.arr_delay_min <= 15 THEN 1 ELSE 0 END) / count(*), 1) AS arr_otp_pct,
  round(avg(f.dep_delay_min), 1) AS avg_dep_delay_min,
  round(avg(f.arr_delay_min), 1) AS avg_arr_delay_min
FROM airline_db.flight_performance f
LEFT JOIN airline_db.airlines_raw c ON f.carrier = c.carrier_code
WHERE f.status = 'COMPLETED'
GROUP BY 1,2,3;

-- 5c. Airport performance (departures)
CREATE TABLE IF NOT EXISTS airline_db.airport_performance
WITH (
  format='PARQUET', parquet_compression='SNAPPY',
  external_location='s3://p15-airline-lakehouse-gourav/processed/gold/airport_performance/'
) AS
SELECT f.origin AS airport_iata, p.city,
       count(*) AS flights_dep,
       round(100.0 * sum(CASE WHEN f.dep_delay_min <= 15 THEN 1 ELSE 0 END)/count(*),1) AS dep_otp_pct,
       round(avg(f.dep_delay_min),1) AS avg_dep_delay_min
FROM airline_db.flight_performance f
JOIN airline_db.airports_raw p ON f.origin = p.iata
WHERE f.status='COMPLETED' GROUP BY 1,2;

-- 5d. Delay by scheduled LOCAL departure hour (the "peak hours are worse" slide)
CREATE TABLE IF NOT EXISTS airline_db.delay_by_local_hour
WITH (
  format='PARQUET', parquet_compression='SNAPPY',
  external_location='s3://p15-airline-lakehouse-gourav/processed/gold/delay_by_local_hour/'
) AS
SELECT f.dep_local_hour AS sched_dep_local_hour,
       count(*) AS flights,
       round(avg(f.dep_delay_min),1) AS avg_dep_delay_min,
       round(100.0 * sum(CASE WHEN f.dep_delay_min <= 15 THEN 1 ELSE 0 END)/count(*),1) AS dep_otp_pct
FROM airline_db.flight_performance f
WHERE f.status='COMPLETED' GROUP BY 1;

-- 5e. Route stats: haversine distance, load factor, RASK
CREATE TABLE IF NOT EXISTS airline_db.route_stats
WITH (
  format='PARQUET', parquet_compression='SNAPPY',
  external_location='s3://p15-airline-lakehouse-gourav/processed/gold/route_stats/'
) AS
SELECT
  f.origin, f.dest, count(*) AS flights,
  round(2*6371.0*asin(sqrt(
      power(sin(radians(p2.latitude  - p1.latitude)/2),2) +
      cos(radians(p1.latitude))*cos(radians(p2.latitude)) *
      power(sin(radians(p2.longitude - p1.longitude)/2),2))),1) AS distance_km,
  sum(f.seats)                AS seats_offered,
  sum(f.boarded_total)        AS boarded_total,
  round(100.0*sum(f.boarded_total)/sum(f.seats),1)  AS load_factor_pct,
  round(sum(f.revenue_inr),2) AS revenue_inr,
  round(sum(f.revenue_inr) /
        nullif(2*6371.0*asin(sqrt(
          power(sin(radians(p2.latitude  - p1.latitude)/2),2) +
          cos(radians(p1.latitude))*cos(radians(p2.latitude)) *
          power(sin(radians(p2.longitude - p1.longitude)/2),2))) * sum(f.seats), 0), 4)
      AS rask_inr_per_seat_km
FROM airline_db.flight_performance f
JOIN airline_db.airports_raw p1 ON f.origin = p1.iata
JOIN airline_db.airports_raw p2 ON f.dest   = p2.iata
WHERE f.seats IS NOT NULL
GROUP BY 1,2,p1.latitude,p1.longitude,p2.latitude,p2.longitude;

-- 5f. Delay propagation along the aircraft rotation
--     A late inbound leg eats the turn buffer; whatever is left spills
--     onto the next departure. MIN_TURN = 35 min (from sir's generator).
CREATE TABLE IF NOT EXISTS airline_db.delay_propagation
WITH (
  format='PARQUET', parquet_compression='SNAPPY',
  external_location='s3://p15-airline-lakehouse-gourav/processed/gold/delay_propagation/'
) AS
WITH seq AS (
  SELECT f.*,
         lag(f.flight_id)    OVER (PARTITION BY f.tail_number ORDER BY f.sched_dep_utc) AS prev_flight_id,
         lag(f.arr_delay_min)OVER (PARTITION BY f.tail_number ORDER BY f.sched_dep_utc) AS prev_arr_delay_min,
         lag(f.sched_arr_utc)OVER (PARTITION BY f.tail_number ORDER BY f.sched_dep_utc) AS prev_sched_arr_utc
  FROM airline_db.flight_performance f
  WHERE f.status='COMPLETED' AND f.tail_number IS NOT NULL
)
SELECT tail_number, prev_flight_id, flight_id, prev_arr_delay_min,
       date_diff('minute', prev_sched_arr_utc, sched_dep_utc)        AS scheduled_turn_min,
       date_diff('minute', prev_sched_arr_utc, sched_dep_utc) - 35   AS turn_buffer_min,
       greatest(0, prev_arr_delay_min - (date_diff('minute', prev_sched_arr_utc, sched_dep_utc) - 35))
                                                                     AS propagated_delay_min,
       dep_delay_min                                                 AS actual_dep_delay_min,
       dep_delay_min - greatest(0, prev_arr_delay_min - (date_diff('minute', prev_sched_arr_utc, sched_dep_utc) - 35))
                                                                     AS own_delay_min
FROM seq
WHERE prev_flight_id IS NOT NULL;


-- ---------------------------------------------------------------- STEP 6
-- DEMO / VIVA SHOWCASE QUERIES (run these live in front of sir)

-- 6.1 The one screenshot that proves the timezone work is correct
SELECT flight_id, origin, dest, sched_dep_local_ts, sched_dep_utc
FROM airline_db.schedules_silver
ORDER BY flight_id;
-- AI101 DEL 08:00 local -> 02:30 UTC  (DEL = UTC+5:30)
-- AI103 DXB 14:00 local -> 10:00 UTC  (DXB = UTC+4)

-- 6.2 Full leg view with delays and status
SELECT flight_id, origin, dest, sched_dep_utc, out_time_utc, dep_delay_min,
       taxi_out_min, air_time_min, taxi_in_min, block_time_min, status, quality_flag
FROM airline_db.flight_performance ORDER BY sched_dep_utc;

-- 6.3 OTP leaderboard
SELECT * FROM airline_db.otp_by_carrier_month ORDER BY month, carrier_code;

-- 6.4 Worst routes by average departure delay
SELECT origin, dest, count(*) AS flights, round(avg(dep_delay_min),1) AS avg_delay,
       round(100.0*sum(CASE WHEN dep_delay_min<=15 THEN 1 ELSE 0 END)/count(*),1) AS otp_pct
FROM airline_db.flight_performance
WHERE status='COMPLETED' GROUP BY 1,2 ORDER BY avg_delay DESC;

-- 6.5 Peak-hour delay curve
SELECT * FROM airline_db.delay_by_local_hour ORDER BY sched_dep_local_hour;

-- 6.6 Route economics: distance vs load factor vs RASK
SELECT origin, dest, distance_km, seats_offered, load_factor_pct, revenue_inr, rask_inr_per_seat_km
FROM airline_db.route_stats ORDER BY revenue_inr DESC;

-- 6.7 Propagation chain for one aircraft (the "one late plane ruins the day" slide)
SELECT tail_number, prev_flight_id, flight_id, prev_arr_delay_min, scheduled_turn_min,
       turn_buffer_min, propagated_delay_min, actual_dep_delay_min, own_delay_min
FROM airline_db.delay_propagation ORDER BY tail_number, flight_id;

-- 6.8 Data-quality summary for the report
SELECT 'bad_airport_offsets' AS check_name, count(*) AS findings
  FROM airline_db.airports_raw WHERE utc_offset_hours NOT BETWEEN -12 AND 14
UNION ALL SELECT 'origin_equals_dest', count(*) FROM airline_db.schedules_raw WHERE origin=dest
UNION ALL SELECT 'unknown_tails', count(*)
  FROM airline_db.schedules_raw s LEFT JOIN airline_db.aircraft_raw a USING(tail_number) WHERE a.tail_number IS NULL
UNION ALL SELECT 'junk_events', count(*) FROM airline_db.flight_events_raw
  WHERE upper(trim(event_type)) NOT IN ('OUT','OFF','ON','IN','GATE OUT','WHEELS OFF','WHEELS ON','GATE IN')
     OR event_time_utc='1970-01-01 00:00:00'
UNION ALL SELECT 'duplicate_events', count(*) FROM (
  SELECT flight_id,event_type,event_time_utc FROM airline_db.flight_events_raw GROUP BY 1,2,3 HAVING count(*)>1)
UNION ALL SELECT 'incomplete_legs', count(*) FROM airline_db.flight_performance WHERE status<>'COMPLETED';

-- 6.9 Parquet vs CSV cost proof (run before and after CTAS, compare "Data scanned")
--     In Athena history: schedules_raw is CSV text; schedules_silver is SNAPPY
--     Parquet. Scanned bytes drop dramatically and the query gets faster.
SELECT count(*) FROM airline_db.schedules_raw;
SELECT count(*) FROM airline_db.schedules_silver;
