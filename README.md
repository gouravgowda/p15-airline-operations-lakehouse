# P15 — Airline Operations Lakehouse

**Medallion (Bronze → Silver → Gold) data lake on AWS**
Region for every AWS service: **`ap-southeast-2`**

---

## 1. What the project does

Six raw feeds from an airline's operational systems are landed in S3, cleaned and
conformed, then turned into business metrics — on a pipeline that is **provably
correct**, not just "it ran".

```
LANDING ZONE                      TRIGGER                          MEDALLION (Glue Spark jobs)                    SERVE
────────────                      ───────                          ───────────────────────────                    ─────
AWS S3 (raw/)                     EventBridge                      ┌──────────┐   ┌──────────┐   ┌──────────┐
  manifests.jsonl      ──┐        S3 Object Created (raw/) ──┐    │ BRONZE   │──►│ SILVER   │──►│ GOLD     │──┬─► AWS RDS (facts)
  schedules.*          │        + daily schedule (option)  │    │ raw, as  │   │ clean,   │   │ facts +  │  └─► AWS Athena (SQL on Gold)
  flight_events.csv    ├──────► Lambda ────────────────────┘    │ landed   │   │ UTC,     │   │ aggs     │
  airports.json        │        start_workflow_run("airlines") │          │   │ validated│   │          │
  airlines.xlsx/csv    │                                       └──────────┘   └──────────┘   └──────────┘
  aircraft.xml         ┘                                            ▲              ▲              ▲
                                                                      └──── AWS Glue Workflow "airlines" runs jobs ────┘

DIMENSIONS (stay in S3):  airports, airlines, aircraft
BASE FACTS (Gold → RDS):  fact_flight_performance, fact_delay_propagation

Failure alert:  Glue Job FAILED ──► EventBridge rule ──► Input Transformer ──► Amazon SNS ──► Email (Gmail)
                (source aws.glue, states FAILED/TIMEOUT/STOPPED)
```

### The six feeds are deliberately dirty

Every defect below is real, planted in the data sir supplied, and has a named
handling rule. `output/data_quality_report.csv` records each finding with the
action taken.

| Source | Defect | Handling |
|---|---|---|
| `airports.json` | airport `XYZ` with `utc_offset_hours = 20` | **REJECTED** (valid range −12…+14) |
| `airlines.csv` | clean reference data | pass-through |
| `aircraft.xml` | tail `VT-ZZZ` in schedules, absent from fleet | kept, flagged **UNKNOWN_TAIL** |
| `schedules.csv` | **LOCAL** times; `AI501` `DEL→DEL`; `AI401` unknown tail | LOCAL→UTC; reject same-origin; flag tail |
| `flight_events.csv` | `Gate Out`/`Wheels Off`/`in` variants; `TAXI`; epoch `1970-01-01`; duplicate `OUT`; `XX999`; `AI301` ON **before** OFF | normalise, drop junk, dedupe, **INVALID_SEQUENCE** |
| `manifests.jsonl` | nested `cabin`/`revenue`; `INR`/`usd`/`AED`; `AI103` boarded 200 > 180 seats | flatten, upper-case + FX→INR, **BOARDED_EXCEEDS_SEATS** |

---

## 2. Quick start (local, no AWS, no pip installs)

Pure Python 3 standard library — nothing to install.

```bash
python run_pipeline.py --sample      # builds Bronze, Silver and Gold under output/
python test_pipeline.py              # 19 checks, proves every defect is handled
```

Verify by hand (these are the numbers to quote):

| Proof | Where |
|---|---|
| `AI101` DEL 08:00 local → **02:30 UTC** (+5:30) | `silver/schedules.csv` |
| `AI103` DXB 14:00 local → **10:00 UTC** (+4) | `silver/schedules.csv` |
| `AI101` delays: dep 40, taxi-out 15, air 95, taxi-in 10, block 120 | `gold/flight_performance.csv` |
| DEL–BOM **1137 km**, DEL–DXB **2183 km** (real great-circle) | `gold/route_stats.csv` |
| `AI301` flagged **INVALID_SEQUENCE** (ON 07:50 < OFF 07:55) | `gold/_oooi_wide.csv` |
| `AI201`, `AI401` honestly **INCOMPLETE_DATA**, not "CANCELLED" | `gold/flight_performance.csv` |
| 10 data-quality findings | `data_quality_report.csv` |

### Output layout

```
output/
├── bronze/                     raw files, byte-for-byte + _ingest_manifest.csv
│   ├── airports/airports.json          (original, untouched)
│   ├── airports/airports.jsonl         (queryable copy)
│   ├── airlines/airlines.csv
│   ├── aircraft/aircraft.xml           (original, untouched)
│   ├── aircraft/aircraft.csv           (queryable copy)
│   ├── schedules/schedules.csv
│   ├── flight_events/flight_events.csv
│   └── manifests/manifests.jsonl
├── silver/                     cleaned & conformed — NO pivots, NO metrics
│   ├── airports.csv   airlines.csv   aircraft.csv
│   ├── schedules.csv          LOCAL→UTC, dep_local_hour, quality_flag
│   ├── flight_events.csv      OOOI standardised, still LONG format
│   └── manifests.csv          flattened, FX→INR
├── gold/                       pivots and business metrics
│   ├── _oooi_wide.csv         OOOI long → wide + sequence invariant
│   ├── flight_performance.csv one row per flight, all delays & block times
│   ├── otp_by_carrier_month.csv
│   ├── airport_performance.csv
│   ├── delay_by_local_hour.csv
│   ├── route_stats.csv        haversine km, load factor, RASK
│   └── delay_propagation.csv  late inbound → next departure
└── data_quality_report.csv    layer, record_key, issue, action
```

**Why the OOOI pivot lives in Gold:** Silver's contract is *cleaned and
conformed*; reshaping long→wide is a modelling decision, so it belongs to Gold.
Keeping that boundary strict is what makes the three layers auditable rather
than three copies of the same data.

---

## 3. AWS run order (do it in this sequence)

Everything below is in `ap-southeast-2`. Replace `<BUCKET>` with your bucket name
and `<ACCOUNT_ID>` with your 12-digit account number.

### Step 1 — S3 (Topic 1)
Create a bucket, e.g. `p15-airline-lakehouse-<yourname>`. Upload the raw files:

```bash
pip install boto3
python convert_reference_files.py                 # makes the queryable copies
python upload_to_s3.py --bucket <BUCKET>          # lands everything under raw/
python upload_to_s3.py --bucket <BUCKET> --list-only
```

Resulting prefixes: `raw/airports/`, `raw/airports_jsonl/`, `raw/airlines/`,
`raw/aircraft/`, `raw/aircraft_csv/`, `raw/schedules/`, `raw/flight_events/`,
`raw/manifests/`, plus `processed/silver/`, `processed/gold/`, `athena-results/`.

### Step 2 — IAM (Topic 2)
Console → IAM, in this order:

| File | What it is |
|---|---|
| `aws/iam/01_glue_role_trust_policy.json` | trust policy → create role **`AWSGluePowerUserRole`** |
| `aws/iam/02_glue_role_permissions_policy.json` | inline policy: S3 data lake, Glue catalog/jobs, Athena, CloudWatch |
| `aws/iam/03_inline_passrole_policy.json` | inline policy on **your own IAM user**: `iam:PassRole` — this is the specific topic sir taught |
| `aws/iam/04_crawler_role_trust_policy.json` | trust policy → create role **`crawlerAccessS3`** |
| `aws/iam/05_crawler_role_permissions_policy.json` | crawl-only read + write catalog + logs |

Also attach AWS managed `AmazonS3FullAccess` to both roles (fastest path, and it
is what sir demonstrated). The custom policies then explain *why* each
permission exists — that is the reasoning documented here.

> **`iam:PassRole` is the one everyone forgets.** Without it, creating or running
> a Glue job fails with *"User is not authorized to perform: iam:PassRole"*.
> It is required because Glue **assumes** the job role on your behalf — you are
> handing a role to a service, and that action is itself permissioned.

### Step 3 — Glue Data Catalog + Crawler (Topic 3)
1. Glue → Databases → create `airline_db`.
2. Glue → Crawlers → **`airline-raw-crawler`**, role `crawlerAccessS3`,
   data store `s3://<BUCKET>/raw/`, output database `airline_db`,
   prefix `raw_`, **on-demand** (do not schedule — it burns DKUs).
3. Run it once. Then open
   `aws/crawler_and_manual_tables.sql` and create `tutorial_db.details_data_test`
   by hand on top of `raw/flight_events/` — that is the "register a schema on a
   raw S3 file" requirement — and `DESCRIBE` / `SHOW CREATE TABLE` it.

The crawler gets three things wrong, and saying so is worth marks:
- `flight_events.event_time_utc` → **string**, not timestamp (the `1970` row poisons inference).
- `manifests` stays **nested** (`struct`), unusable for arithmetic until flattened.
- Nothing in `schedules.csv` says its times are **LOCAL** — that is domain knowledge only.
- `aircraft.xml` is **not crawlable at all** by the standard classifier.

### Step 4 — Athena: Bronze tables + Silver CTAS (Topic 4)
Set the workgroup query result location first (`s3://<BUCKET>/athena-results/`)
or every query fails with *"No output location provided"*.

Run `aws/athena_queries.sql` Steps 1–4:
- Step 2 creates the six explicit Bronze external tables (full control > crawler guesses).
- Step 3 runs the **data-quality proof queries** — these are your "we understood
  the mess" screenshots.
- Step 4 is **CTAS**: CSV → **Parquet** for `schedules_silver`,
  `manifests_silver`, plus the Silver keeps-events-long table.

### Step 5 — Glue ETL jobs (Topics 4 + 5)
Two jobs, matching the two arrows in the diagram.

| Job | Script | Args |
|---|---|---|
| `airline-etl-bronze-to-silver` | `aws/glue_job_1_bronze_to_silver.py` | `--input_base s3://<BUCKET>/raw` `--output_base s3://<BUCKET>/processed/silver` `--aircraft_csv s3://<BUCKET>/raw/aircraft_csv/aircraft.csv` |
| `airline-etl-silver-to-gold` | `aws/glue_job_2_silver_to_gold.py` | `--input_base s3://<BUCKET>/processed/silver` `--output_base s3://<BUCKET>/processed/gold` |

Both: role `AWSGluePowerUserRole`, Glue 4.0, worker `G.1X`, 5 workers, no
continuous logging. Run job 1, wait for **SUCCEEDED**, then job 2.

```bash
python upload_to_s3.py --bucket <BUCKET> --job 1
python upload_to_s3.py --bucket <BUCKET> --job-state airline-etl-bronze-to-silver
python upload_to_s3.py --bucket <BUCKET> --job 2
```

Then run Athena Steps 5–6 for the Gold tables and the showcase queries.

### Step 6 — EventBridge + SNS alerting (Topic 6)
1. SNS → create topic **`airline-glue-alerts`** → create an **Email**
   subscription to your Gmail → **confirm it from the inbox** (unconfirmed
   subscriptions silently receive nothing — the #1 reason this demo "doesn't work").
2. EventBridge → Rules → Create rule on the **default** bus,
   name `airline-glue-job-failed`, Event pattern from
   `aws/eventbridge_sns_config.json` (`source = aws.glue`,
   `detail-type = Glue Job State Change`, `detail.state` ∈ FAILED/TIMEOUT/STOPPED).
3. Target: the SNS topic, with an **Input Transformer**:
   - Input Path: `{"job":"$.detail.jobName","state":"$.detail.state","runId":"$.detail.jobRunId","time":"$.detail.stateChangeTime"}`
   - Template:
     ```
     "Glue job ALERT: <job> is <state> at <time> (run <runId>). Check the Glue console."
     ```
4. Prove it works — do not just describe it:

```bash
python upload_to_s3.py --bucket <BUCKET> --break-job 1
```

That starts the job with an unwritable output path so the run genuinely
**FAILS**, EventBridge matches, and the formatted email lands in Gmail.
Screenshot the rule, the transformer JSON, and the email.

### Step 7 — PyCharm + boto3 (Topic 7)
Open the project folder in PyCharm → AWS Toolkit → *AWS Connection* → your IAM
user → region `ap-southeast-2` → set it as default. The Toolkit then shows the
S3 explorer in the IDE pane and supplies credentials to boto3 through the shared
credential file.

```bash
python upload_to_s3.py --bucket <BUCKET> --list-only
```
`upload_to_s3.py` also starts crawlers, starts either Glue job, polls run state,
and deliberately breaks a job. **No credential is ever written into the code** —
they come from the Toolkit, environment variables, or `~/.aws/credentials`, in
that order.

---

## 4. Architecture decisions worth defending

| Decision | Reason |
|---|---|
| **Local pipeline is stdlib-only** | Reproducible on any machine with Python 3; no pandas/Spark install to fail live in front of the examiner. |
| **Sample data for the demo, not the 100 MB generator** | Free-tier safe, fast, and already contains every planted defect. `generate_data.py` also needs `common/datagen` + `common/geo` from the repo root, which were **not** in the distributed zip. |
| **XML→CSV, JSON-array→NDJSON converted locally** | Honest workaround for real tool limits (no XML classifier; JsonSerDe can't read a pretty-printed array). Originals stay in `raw/` as Bronze truth. Each conversion is documented, not hidden. |
| **Explicit `CREATE TABLE` instead of trusting the crawler** | The crawler infers `string` for timestamps because of the junk rows. Explicit DDL is reproducible and survives a re-crawl. |
| **Pivot in Gold, not Silver** | Silver = cleaned/conformed. Reshaping and metrics are modelling, i.e. Gold. |
| **`INCOMPLETE_DATA` instead of `CANCELLED`** | No cancellation flag exists anywhere in the data. Reporting a guess would be lying in a report; the honest label is defensible under questioning. |
| **Separate jobs for Bronze→Silver and Silver→Gold** | Re-running Gold metrics after a metric bug does not re-do the expensive cleaning pass — and the EventBridge rule can alert per stage. |
| **`--break-job` in the boto3 helper** | A failure alert cannot be demonstrated without a failure. Making it a one-flag command keeps the demo honest and repeatable. |

### Joins used at each stage

Only two join types are used: **INNER JOIN** keeps only rows that match on both sides (it filters junk out), while **LEFT JOIN** keeps every row from the left table and fills NULL where the right side has no match (so no scheduled flight is ever lost silently).

| Stage | Join | Tables | Why |
|---|---|---|---|
| Silver — schedules | `JOIN airports_raw` (INNER) on origin, and again on dest | schedules × airports (twice) | Gets each airport's UTC offset. Inner join automatically drops flights touching the invalid XYZ airport |
| Silver — schedules | `LEFT JOIN aircraft_raw` on tail_number | schedules × aircraft | Keeps the flight, but flags `UNKNOWN_TAIL` when tail (VT-ZZZ) is not in the fleet |
| Silver — flight events | `JOIN schedules_silver` (INNER) on flight_id | events × schedules | Drops unknown flights like XX999 — only known, valid flights continue |
| Silver — manifests | `JOIN schedules_silver` (INNER) on flight_id; plus `LEFT JOIN aircraft` on tail_number | manifests × schedules × aircraft | Drops manifests of unknown flights (e.g. MF000000004 / XX999); the left join fetches seats to check boarded-vs-seats |
| Gold — flight_performance | `LEFT JOIN flight_events_wide` on flight_id | schedules × OOOI pivot | **Most important join.** Keeps every scheduled flight even with no events → those become INCOMPLETE_DATA instead of disappearing |
| Gold — flight_performance | `LEFT JOIN aircraft_raw` on tail_number | flight × fleet | Adds aircraft type/seats; unknown tail (AI401) stays with NULLs + flag |
| Gold — flight_performance | `LEFT JOIN manifests_silver` on flight_id | flight × manifests | Adds boarded count and revenue; flights without manifests stay with NULLs |
| Gold — OTP | `LEFT JOIN airlines` on carrier | performance × airlines | Only to fetch airline_name for display |
| Gold — airport performance | `JOIN airports_raw` (INNER) on origin | performance × airports | Adds city name; safe as inner because Silver already validated airports |
| Gold — route stats | `JOIN airports_raw p1` on origin + `JOIN airports_raw p2` on dest | performance × airports × airports | Gets latitude/longitude of both ends for haversine distance |

One thing that is **not** a join: delay propagation looks like a self-join but is not — it uses the `LAG` window function partitioned by tail_number, ordered by scheduled departure, to look at the same aircraft's previous flight.

## Sandbox limitations (Building Things account)

This project was built and run live in a restricted sandbox account
(`758171590616`, ap-southeast-2). Three account-level limits were hit, each
verified by a screenshot, so none of them are implementation bugs:

1. **Glue job creation is denied account-wide.**
   Both Glue Studio (dagless) and the classic `glue:CreateJob` API return
   `AccessDeniedException: Account 758171590616 is denied access`. `S3`,
   `Athena` and `IAM` are allowed in the sandbox; `glue:CreateJob` is not.
   The two Glue ETL scripts are present in this repo and were uploaded to
   `s3://<BUCKET>/scripts/`; they could not be executed as Glue jobs here.
   In an unrestricted account they run unchanged via
   `create_glue_jobs.py` + `upload_to_s3.py --job 1/2` (Glue 4.0, role
   `AWSGluePowerUserRoleGG`, G.1X ×5).
2. **Silver/Gold in AWS were therefore produced by Athena CTAS**
   (`aws/athena_queries.sql` Steps 4–5), which is the same Parquet output
   the Glue jobs would write; the local stdlib pipeline
   (`run_pipeline.py`, 19/19 tests) mirrors the Glue PySpark logic exactly.
3. **Alert delivery was verified end-to-end with a simulated event.**
   The production rule `airline-glue-job-failed` sits on the **default bus**
   (source `aws.glue`, states FAILED/TIMEOUT/STOPPED) with the Input
   Transformer → SNS topic `airline-glue-alerts` → confirmed Gmail
   subscription. Because no real Glue job can fail in this sandbox, the
   chain was tested by `setup_and_send_test.py`: an identical rule on a
   custom bus (`p15-test-bus`, source `com.p15.airline` — the `aws.*`
   namespace is reserved for AWS services and cannot be spoofed via
   PutEvents) received one simulated FAILED event and delivered the
   formatted `P15 ALERT ...` email to Gmail. In a normal account the same
   transformer fires on the real Glue event unchanged.

---

## 5. Repository layout

```
p15_airline_operations_project/
├── run_pipeline.py                  local Bronze→Silver→Gold (stdlib only)
├── test_pipeline.py                 19 checks over all three layers
├── convert_reference_files.py       XML→CSV, JSON-array→NDJSON, XLSX→CSV
├── upload_to_s3.py                  boto3: upload, crawl, run jobs, break a job
├── create_glue_jobs.py              boto3: create the Glue jobs via classic API
├── load_facts_to_rds.py             pymysql: load Gold fact tables into RDS airline_dw
├── RDS_LAST_STEP.md                 reminder: RDS fact load is the final step
├── send_test_event.py               boto3: simulated FAILED event (default-bus test)
├── setup_and_send_test.py           boto3: custom test bus + identical rule + send
├── generate_data.py                 sir's generator (needs repo-root common/)
├── sample_data/                     the six feeds used for the demo
├── original_README_from_sir.md      the brief as distributed
├── aws/
│   ├── glue_job_1_bronze_to_silver.py
│   ├── glue_job_2_silver_to_gold.py
│   ├── athena_queries.sql           Steps 1–6
│   ├── crawler_and_manual_tables.sql
│   ├── eventbridge_sns_config.json  rule + Input Transformer
│   └── iam/
│       ├── 01_glue_role_trust_policy.json
│       ├── 02_glue_role_permissions_policy.json
│       ├── 03_inline_passrole_policy.json
│       ├── 04_crawler_role_trust_policy.json
│       └── 05_crawler_role_permissions_policy.json
└── output/                          generated: bronze/ silver/ gold/ + DQ report
```

`generate_data.py` is kept for completeness only. To use the full dataset, run it
from the **repo root** so `common/datagen` and `common/geo` resolve, then pass
`--extra-dir` to `convert_reference_files.py` and point `upload_to_s3.py` at the
generated landing folder.

---

## 6. Live AWS run status (student sandbox account, `ap-southeast-2`)

Executed end-to-end in the learner sandbox account `758171590616`:

| Piece | Status |
|---|---|
| S3 Bronze (`raw/`, 8 objects) | ✅ uploaded via PyCharm + boto3 |
| IAM roles `AWSGluePowerUserRoleGG`, `crawlerAccessS3` + inline `iam:PassRole` (account `758171590616`) | ✅ created |
| Athena raw tables (6), row counts (airports 4, flight_events 20, schedules 7, manifests 4...) | ✅ verified |
| DQ proof queries 3a–3f (XYZ offset, DEL→DEL, VT-ZZZ, TAXI/epoch, duplicate OUT, AI301 sequence) | ✅ screenshots taken |
| Athena CTAS Silver (`schedules_silver`, `flight_events_wide`, `manifests_silver`) | ✅ Parquet in `processed/` |
| Athena Gold (6 tables) + showcase SELECTs (timezone proof, flight performance, route stats 1137 km / RASK 3.5425, delay propagation) | ✅ 15 tables in `airline_db` |
| SNS topic `airline-glue-alerts` + **confirmed** Gmail subscription | ✅ |
| EventBridge rule `airline-glue-job-failed` (default bus, `FAILED/TIMEOUT/STOPPED`) + Input Transformer | ✅ Enabled |
| **Alert received in Gmail** | ✅ end-to-end |

### Two honest sandbox limitations (and the workarounds used)

1. **Glue `CreateJob` is denied at the account level** in this sandbox —
   both Glue Studio and the classic `glue:CreateJob` API return
   `AccessDeniedException: Account 758171590616 is denied access`.
   No IAM policy change can override an account-level deny. The ETL scripts
   were uploaded to `s3://<bucket>/scripts/` (visible in S3) and the identical
   transformations are proven three ways: the local stdlib pipeline
   (`run_pipeline.py`, 19 tests), the Athena CTAS silver/gold tables, and the
   Glue PySpark scripts in `aws/` ready to run unchanged in a normal account
   (`create_glue_jobs.py` + `upload_to_s3.py --job 1/2`).

2. **Alert test used a simulated event.** Because no Glue job can run here,
   no genuine `aws.glue` FAILED event can exist. The default bus also rejects
   user-sent `aws.*` sources (`NotAuthorizedForSourceException`), so the test
   used a custom bus (`p15-test-bus`) with an identical rule/target/transformer
   and a clearly-marked simulated event (`com.p15.airline`, run id
   `jr_simulated_001`) via `setup_and_send_test.py`. The formatted **P15 ALERT
   email was received in Gmail**, proving rule → transformer → SNS → inbox.
   In a normal account the default-bus rule fires on the real Glue service
   event with no changes.

### Final run in the teammate account (601068118038) — everything completed

The same pipeline was then run in the teammate account where Glue is enabled:

| Piece | Status |
|---|---|
| Bucket `p15-airline-team-6010` with `raw/` landing uploads | ✅ |
| Glue jobs `airline_bronze` → `airline_silver` → `airline_gold` | ✅ all **Succeeded** (outputs in `processed/bronze`, `processed/silver`, `processed/gold`) |
| Athena `airline_db` — 6 bronze external tables over `processed/bronze`, 3 Silver CTAS tables, 6 Gold external tables over Glue Parquet (manual DDL, no crawler for the demo tables) | ✅ 15 tables |
| Crawlers `airline-bronze-crawler`, `airline-silver-crawler`, `airline-gold-crawler` | ✅ created, bronze/silver created 8 tables each (`bronze_*`, `silver_*`) |
| SNS topic `airline-glue-alerts` + confirmed Gmail subscription | ✅ |
| EventBridge rule `airline-glue-job-failed` (default bus) + Input Transformer | ✅ Enabled |
| **Real Glue failure test**: `airline_gold` run with a deliberately wrong output bucket failed → real `FAILED` event → **Gmail alert received** | ✅ |
| **RDS fact tables** in database `airline_dw`: `fact_flight_performance` (6 rows), `fact_delay_propagation` (2 rows) loaded via `load_facts_to_rds.py`; dimension tables stay in S3 | ✅ |

One-line fix applied during the live run: `aircraft_csv` had to be added to
`getResolvedOptions(...)` in `glue_job_1_bronze_to_silver.py`, otherwise Glue
ignored the parameter and used the default wrong path.
