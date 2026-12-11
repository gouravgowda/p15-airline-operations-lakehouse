-- Optional: if you prefer to create the catalog database/table via Athena sparingly,
-- or to fix a crawler-inferred table. Also useful for the 'tutorial_db' name sir used.
--
-- If sir's demo used `tutorial_db` / `charan_db`, either rename airline_db below,
-- or keep airline_db and note in the report that the database is project-specific.
-- Athena does NOT support renaming a database; create with the name you want.

CREATE DATABASE IF NOT EXISTS tutorial_db
COMMENT 'Airline Operations - sir demo equivalent';

-- Manually registered "crawler output" style table (Topic 3 requirement:
-- register a table schema on top of a raw S3 file).
CREATE EXTERNAL TABLE IF NOT EXISTS tutorial_db.details_data_test (
  flight_id        string,
  event_type       string,
  event_time_utc   string,
  source           string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'skip.header.line.count'='1')
LOCATION 's3://<BUCKET>/raw/flight_events/'
TBLPROPERTIES ('skip.header.line.count'='1');

DESCRIBE tutorial_db.details_data_test;
SHOW CREATE TABLE tutorial_db.details_data_test;

-- A crawler would infer this too; running the crawler and comparing its
-- inferred schema against this manual one is a great viva talking point:
-- crawler guesses event_time_utc as string (not timestamp) because of the
-- 1970 junk row -- which is exactly why explicit typing/cleaning is needed.
SELECT * FROM tutorial_db.details_data_test LIMIT 20;

-- ============================================================================
-- CRAWLER CONFIGURATION (do this in the Console, record these values)
-- ============================================================================
-- Crawler name        : airline-raw-crawler
-- IAM role            : crawlerAccessS3
-- Type                : Data stores
-- Data store          : S3 -> s3://<BUCKET>/raw/
-- Recrawl behaviour   : Crawl all folders
-- Output database     : airline_db
-- Table prefix        : raw_
-- Schedule            : On demand (do NOT schedule: it would burn quota)
--
-- Expected tables after one run:
--   raw_airports  raw_airlines  raw_aircraft  raw_schedules
--   raw_flight_events  raw_manifests
--
-- What the crawler WILL get wrong (say this in the viva):
--   1. flight_events.event_time_utc -> string, because of '1970-01-01 00:00:00'
--      plus any malformed row. Explicit CAST/date_parse is therefore required.
--   2. manifests stays nested (struct) -- fine, but flattening to columns is
--      needed before doing arithmetic, hence manifests_silver.
--   3. schedules local times are just strings; nothing in the file says they
--      are LOCAL. Only the domain knowledge/sir's README tells you that.
--   4. aircraft.xml is NOT crawlable by the standard crawler -> that is why we
--      convert it to CSV/Silver in Python and document the limitation.
--
-- Second crawler (optional, to show you can crawl processed data too):
-- Crawler name : airline-silver-crawler
-- Data store   : s3://<BUCKET>/processed/silver/
-- Database     : airline_db     Table prefix: silver_
