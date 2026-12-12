"""
GLUE JOB 1 of 2 - BRONZE -> SILVER  (Glue ETL, stage A)
=======================================================
Reads the raw/bronze files landed in S3 and produces cleaned, conformed
Silver Parquet. This is the job that does the hard correctness work:
timezone conversion, OOOI normalisation, dedupe, FX conversion.

It deliberately does NOT pivot OOOI long -> wide and does NOT compute
metrics. That is job 2's (Bronze->Silver->Gold) responsibility, exactly as
the architecture diagram shows: Silver = "cleaned & UTC", Gold = "metrics".

Job arguments:
  --JOB_NAME     (auto)
  --input_base   s3://<BUCKET>/raw
  --output_base  s3://<BUCKET>/processed/silver
  --aircraft_csv s3://<BUCKET>/raw/aircraft/aircraft.csv
                 (produced locally by convert_reference_files.py; the .xml
                  original stays in raw/ unchanged as Bronze truth)

Console setup:
  Glue > ETL jobs > Script editor > paste this file
  IAM role: AWSGluePowerUserRole      Worker type: G.1X, 5 workers
  Glue version: 4.0 (Spark 3.3, Python 3.10)

Run once to SUCCEEDED (that is the normal demo). Then, for the EventBridge
alert demo, run it again with a deliberately wrong --output_base.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "input_base", "output_base", "aircraft_csv"])
INPUT = args["input_base"].rstrip("/")
OUTPUT = args["output_base"].rstrip("/")
AIRCRAFT_CSV = args.get("aircraft_csv", f"{INPUT}/aircraft/aircraft.csv")

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Documented sample FX rates (approx. Mar-2024). Production: read a rates table.
FX = {"INR": 1.0, "USD": 83.0, "AED": 22.6}

# ---------------------------------------------------------------- 1. AIRPORTS
# Reject impossible UTC offsets (the planted XYZ row has +20).
airports = (
    spark.read.option("multiline", "true").json(f"{INPUT}/airports/airports.json")
    .filter((F.col("utc_offset_hours") >= -12) & (F.col("utc_offset_hours") <= 14))
    .cache()
)
airports.write.mode("overwrite").parquet(f"{OUTPUT}/airports")

# ------------------------------------------------------- 2. AIRLINES/AIRCRAFT
spark.read.option("header", "true").csv(f"{INPUT}/airlines/airlines.csv") \
    .write.mode("overwrite").parquet(f"{OUTPUT}/airlines")

aircraft = spark.read.option("header", "true").option("inferSchema", "true") \
    .csv(AIRCRAFT_CSV).cache()
aircraft.write.mode("overwrite").parquet(f"{OUTPUT}/aircraft")

# ---------------------------------------------------------------- 3. SCHEDULES
# LOCAL airport time -> UTC. The single most important transform in the project.
schedules_raw = spark.read.option("header", "true").csv(f"{INPUT}/schedules/schedules.csv")
off_o = airports.select(F.col("iata").alias("origin"), F.col("utc_offset_hours").alias("origin_offset"))
off_d = airports.select(F.col("iata").alias("dest"), F.col("utc_offset_hours").alias("dest_offset"))

schedules = (
    schedules_raw
    .join(off_o, "origin", "inner")          # drops flights from invalid airports
    .join(off_d, "dest", "inner")
    .filter(F.col("origin") != F.col("dest"))     # drops the DEL->DEL row
    .withColumn("dep_local_ts", F.to_timestamp("sched_dep_local", "yyyy-MM-dd HH:mm"))
    .withColumn("arr_local_ts", F.to_timestamp("sched_arr_local", "yyyy-MM-dd HH:mm"))
    # utc_epoch = local_epoch - offset*3600  (portable across Spark versions)
    .withColumn("sched_dep_utc",
                F.from_unixtime(F.unix_timestamp("dep_local_ts")
                                - F.col("origin_offset") * 3600).cast("timestamp"))
    .withColumn("sched_arr_utc",
                F.from_unixtime(F.unix_timestamp("arr_local_ts")
                                - F.col("dest_offset") * 3600).cast("timestamp"))
    .join(aircraft.select("tail_number"), "tail_number", "left")
    .withColumn("quality_flag",
                F.when(F.col("tail_number").isNull(), F.lit("UNKNOWN_TAIL")).otherwise(F.lit("")))
    .withColumn("dep_local_hour", F.hour("dep_local_ts"))
    .drop("dep_local_ts", "arr_local_ts")
    .cache()
)
schedules.write.mode("overwrite").parquet(f"{OUTPUT}/schedules")

# ------------------------------------------------------------ 4. FLIGHT EVENTS
# Normalise OOOI variants, drop TAXI/epoch junk and unknown flights, dedupe.
# Stays LONG format -- the pivot is Gold's job.
events = (
    spark.read.option("header", "true").csv(f"{INPUT}/flight_events/flight_events.csv")
    .withColumn("event_type_norm",
                F.when(F.upper(F.trim(F.col("event_type"))).isin("OUT", "GATE OUT"), F.lit("OUT"))
                 .when(F.upper(F.trim(F.col("event_type"))).isin("OFF", "WHEELS OFF"), F.lit("OFF"))
                 .when(F.upper(F.trim(F.col("event_type"))).isin("ON", "WHEELS ON"), F.lit("ON"))
                 .when(F.upper(F.trim(F.col("event_type"))).isin("IN", "GATE IN"), F.lit("IN"))
                 .otherwise(F.lit(None)))                 # TAXI etc -> null -> dropped
    .withColumn("event_time_utc", F.to_timestamp("event_time_utc", "yyyy-MM-dd HH:mm:ss"))
    .filter(F.col("event_type_norm").isNotNull())
    .filter(F.col("event_time_utc") > F.lit("1970-01-02 00:00:00").cast("timestamp"))
    .dropDuplicates(["flight_id", "event_type_norm", "event_time_utc"])
    .join(schedules.select("flight_id"), "flight_id", "inner")   # known flights only
    .select("flight_id",
            F.col("event_type_norm").alias("event_type"),
            "event_time_utc", "source")
)
events.write.mode("overwrite").parquet(f"{OUTPUT}/flight_events")

# --------------------------------------------------------------- 5. MANIFESTS
# Flatten nested cabin{}/revenue{}, normalise currency case, FX -> INR.
manifests = (
    spark.read.json(f"{INPUT}/manifests/manifests.jsonl")
    .withColumn("revenue_currency", F.upper(F.trim(F.col("revenue.currency"))))
    .withColumn("revenue_inr",
                F.col("revenue.amount") * F.when(F.col("revenue_currency") == "INR", F.lit(FX["INR"]))
                                          .when(F.col("revenue_currency") == "USD", F.lit(FX["USD"]))
                                          .when(F.col("revenue_currency") == "AED", F.lit(FX["AED"])))
    .withColumn("booked_total", F.col("cabin.economy_booked") + F.col("cabin.business_booked"))
    .withColumn("boarded_total", F.col("cabin.economy_boarded") + F.col("cabin.business_boarded"))
    .join(schedules.select("flight_id", "tail_number"), "flight_id", "inner")
    .join(aircraft.select(F.col("tail_number").alias("ac_tail"), F.col("seats")),
          F.col("tail_number") == F.col("ac_tail"), "left")
    .withColumn("quality_flag",
                F.when(F.col("revenue.amount") < 0, F.lit("NEGATIVE_REVENUE"))
                 .when(F.col("cabin.economy_boarded") > F.col("cabin.economy_booked"),
                       F.lit("BOARDED_EXCEEDS_BOOKED"))
                 .when(F.col("boarded_total") > F.col("seats"),
                       F.concat(F.lit("BOARDED_EXCEEDS_SEATS("),
                                F.col("boarded_total").cast("string"), F.lit(">"),
                                F.col("seats").cast("string"), F.lit(")")))
                 .otherwise(F.lit("")))
    .select("manifest_id", "flight_id",
            F.col("cabin.economy_booked").alias("economy_booked"),
            F.col("cabin.economy_boarded").alias("economy_boarded"),
            F.col("cabin.business_booked").alias("business_booked"),
            F.col("cabin.business_boarded").alias("business_boarded"),
            "booked_total", "boarded_total",
            F.col("revenue.amount").alias("revenue_amount"),
            "revenue_currency", "revenue_inr", "dcs_system", "closed_at", "quality_flag")
)
manifests.write.mode("overwrite").parquet(f"{OUTPUT}/manifests")

job.commit()
print("JOB 1 (Bronze->Silver) complete. Silver Parquet under:", OUTPUT)
