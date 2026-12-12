"""
GLUE JOB 2 of 2 - SILVER -> GOLD  (Glue ETL, stage B)
=====================================================
Reads the Silver Parquet produced by job 1 and computes the business metrics:
the OOOI long->wide pivot, delays, taxi/air/block times, OTP, airport and
peak-hour performance, route economics and delay propagation.

This is the job the architecture diagram labels GOLD: "OOOI Pivot,
Delay Prop.".

Job arguments:
  --JOB_NAME     (auto)
  --input_base   s3://<BUCKET>/processed/silver
  --output_base  s3://<BUCKET>/processed/gold

Console: same IAM role (AWSGluePowerUserRole), G.1X, 5 workers, Glue 4.0.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "input_base", "output_base"])
SILVER = args["input_base"].rstrip("/")
GOLD = args["output_base"].rstrip("/")

MIN_TURN_MIN = 35      # minimum turnaround used by sir's data generator

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

schedules = spark.read.parquet(f"{SILVER}/schedules")
events    = spark.read.parquet(f"{SILVER}/flight_events")
manifests = spark.read.parquet(f"{SILVER}/manifests")
aircraft  = spark.read.parquet(f"{SILVER}/aircraft")
airports  = spark.read.parquet(f"{SILVER}/airports")
airlines  = spark.read.parquet(f"{SILVER}/airlines")


def minutes_between(later, earlier):
    """Whole minutes between two timestamps, null-safe (null in -> null out)."""
    return F.floor((F.unix_timestamp(later) - F.unix_timestamp(earlier)) / 60).cast("int")


# =============================================== 1. OOOI LONG -> WIDE PIVOT
# Explicit conditional aggregation instead of .pivot() so the output column
# order is deterministic and missing event types still yield a typed column.
wide = (
    events.groupBy("flight_id").agg(
        F.min(F.when(F.col("event_type") == "OUT", F.col("event_time_utc"))).alias("out_time_utc"),
        F.min(F.when(F.col("event_type") == "OFF", F.col("event_time_utc"))).alias("off_time_utc"),
        F.min(F.when(F.col("event_type") == "ON",  F.col("event_time_utc"))).alias("on_time_utc"),
        F.min(F.when(F.col("event_type") == "IN",  F.col("event_time_utc"))).alias("in_time_utc"),
    )
    .withColumn(
        "quality_flag",
        F.when(
            F.col("out_time_utc").isNotNull() & F.col("off_time_utc").isNotNull()
            & F.col("on_time_utc").isNotNull() & F.col("in_time_utc").isNotNull()
            & (   (F.col("out_time_utc") >= F.col("off_time_utc"))
                | (F.col("off_time_utc") >= F.col("on_time_utc"))
                | (F.col("on_time_utc")  >= F.col("in_time_utc")) ),
            F.lit("INVALID_SEQUENCE"),
        ).otherwise(F.lit("")),
    )
)

# ===================================================== 2. FLIGHT PERFORMANCE
# One row per scheduled flight, left-joined to its OOOI pivot, fleet and
# manifest. Left joins are deliberate: a missing event feed must still
# appear as a row, honestly labelled INCOMPLETE_DATA.
perf = (
    schedules.alias("s")
    .join(wide.alias("w"), F.col("s.flight_id") == F.col("w.flight_id"), "left")
    .join(aircraft.alias("ac"), F.col("s.tail_number") == F.col("ac.tail_number"), "left")
    .join(manifests.alias("m"), F.col("s.flight_id") == F.col("m.flight_id"), "left")
    .select(
        F.col("s.flight_id").alias("flight_id"),
        F.col("s.carrier").alias("carrier"),
        F.col("s.flight_no").alias("flight_no"),
        F.col("s.tail_number").alias("tail_number"),
        F.col("ac.aircraft_type").alias("aircraft_type"),
        F.col("ac.seats").alias("seats"),
        F.col("s.origin").alias("origin"),
        F.col("s.dest").alias("dest"),
        F.col("s.sched_dep_utc").alias("sched_dep_utc"),
        F.col("s.sched_arr_utc").alias("sched_arr_utc"),
        F.col("s.dep_local_hour").alias("dep_local_hour"),
        F.col("w.out_time_utc").alias("out_time_utc"),
        F.col("w.off_time_utc").alias("off_time_utc"),
        F.col("w.on_time_utc").alias("on_time_utc"),
        F.col("w.in_time_utc").alias("in_time_utc"),
        F.col("m.boarded_total").alias("boarded_total"),
        F.col("m.revenue_inr").alias("revenue_inr"),
        F.col("s.quality_flag").alias("sched_quality_flag"),
        F.col("w.quality_flag").alias("oooi_quality_flag"),
    )
    .withColumn("dep_delay_min",   minutes_between("out_time_utc", "sched_dep_utc"))
    .withColumn("arr_delay_min",   minutes_between("in_time_utc",  "sched_arr_utc"))
    .withColumn("taxi_out_min",    minutes_between("off_time_utc", "out_time_utc"))
    .withColumn("air_time_min",    minutes_between("on_time_utc",  "off_time_utc"))
    .withColumn("taxi_in_min",     minutes_between("in_time_utc",  "on_time_utc"))
    .withColumn("block_time_min",  minutes_between("in_time_utc",  "out_time_utc"))
    # No cancellation flag exists anywhere in the source data. A flight with no
    # OOOI rows is therefore reported as INCOMPLETE_DATA, never guessed as
    # CANCELLED -- that distinction is a viva point.
    .withColumn("status",
                F.when(F.col("in_time_utc").isNull(), F.lit("INCOMPLETE_DATA"))
                 .otherwise(F.lit("COMPLETED")))
    .withColumn("quality_flag", F.concat_ws(";", "sched_quality_flag", "oooi_quality_flag"))
    .drop("sched_quality_flag", "oooi_quality_flag")
    .cache()
)

perf.select(
    "flight_id", "carrier", "flight_no", "tail_number", "aircraft_type", "seats",
    "origin", "dest", "sched_dep_utc", "sched_arr_utc",
    "out_time_utc", "off_time_utc", "on_time_utc", "in_time_utc",
    "dep_delay_min", "arr_delay_min", "taxi_out_min", "air_time_min", "taxi_in_min",
    "block_time_min", "status", "quality_flag", "boarded_total", "revenue_inr",
).write.mode("overwrite").parquet(f"{GOLD}/flight_performance")

wide.write.mode("overwrite").parquet(f"{GOLD}/oooi_wide")

# Metrics are only meaningful for legs that actually flew.
completed = perf.filter(F.col("status") == "COMPLETED").cache()

# ========================================================= 3. OTP BY MONTH
(
    completed
    .withColumn("month", F.date_format("sched_dep_utc", "yyyy-MM"))
    .groupBy("carrier", "month")
    .agg(
        F.count("*").alias("flights"),
        F.round(100.0 * F.sum(F.when(F.col("dep_delay_min") <= 15, 1).otherwise(0)) / F.count("*"), 1)
            .alias("dep_otp_pct"),
        F.round(100.0 * F.sum(F.when(F.col("arr_delay_min") <= 15, 1).otherwise(0)) / F.count("*"), 1)
            .alias("arr_otp_pct"),
        F.round(F.avg("dep_delay_min"), 1).alias("avg_dep_delay_min"),
        F.round(F.avg("arr_delay_min"), 1).alias("avg_arr_delay_min"),
    )
    .join(airlines.select(F.col("carrier_code").alias("al_code"),
                          F.col("airline_name").alias("airline_name")),
          F.col("carrier") == F.col("al_code"), "left")
    .select(F.col("carrier").alias("carrier_code"), "airline_name", "month",
            "flights", "dep_otp_pct", "arr_otp_pct",
            "avg_dep_delay_min", "avg_arr_delay_min")
    .write.mode("overwrite").parquet(f"{GOLD}/otp_by_carrier_month")
)

# ==================================================== 4. AIRPORT PERFORMANCE
(
    completed.groupBy("origin")
    .agg(
        F.count("*").alias("flights_dep"),
        F.round(100.0 * F.sum(F.when(F.col("dep_delay_min") <= 15, 1).otherwise(0)) / F.count("*"), 1)
            .alias("dep_otp_pct"),
        F.round(F.avg("dep_delay_min"), 1).alias("avg_dep_delay_min"),
    )
    .join(airports.select(F.col("iata").alias("ap_iata"), F.col("city").alias("city")),
          F.col("origin") == F.col("ap_iata"), "left")
    .select(F.col("origin").alias("airport_iata"), "city", "flights_dep",
            "dep_otp_pct", "avg_dep_delay_min")
    .write.mode("overwrite").parquet(f"{GOLD}/airport_performance")
)

# =================================================== 5. DELAY BY LOCAL HOUR
(
    completed.groupBy("dep_local_hour")
    .agg(
        F.count("*").alias("flights"),
        F.round(F.avg("dep_delay_min"), 1).alias("avg_dep_delay_min"),
        F.round(100.0 * F.sum(F.when(F.col("dep_delay_min") <= 15, 1).otherwise(0)) / F.count("*"), 1)
            .alias("dep_otp_pct"),
    )
    .withColumnRenamed("dep_local_hour", "sched_dep_local_hour")
    .write.mode("overwrite").parquet(f"{GOLD}/delay_by_local_hour")
)

# ========================================================= 6. ROUTE STATS
# Haversine great-circle distance, load factor and RASK (revenue per seat-km).
def haversine(lat1, lon1, lat2, lon2):
    return (2 * F.lit(6371.0) * F.asin(F.sqrt(
        F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2)
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2))
        * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2)
    )))


p_org = airports.select(F.col("iata").alias("o_iata"),
                        F.col("latitude").alias("lat1"),
                        F.col("longitude").alias("lon1"))
p_dst = airports.select(F.col("iata").alias("d_iata"),
                        F.col("latitude").alias("lat2"),
                        F.col("longitude").alias("lon2"))

(
    perf.join(p_org, F.col("origin") == F.col("o_iata"), "left")
        .join(p_dst, F.col("dest") == F.col("d_iata"), "left")
        .withColumn("distance_km",
                    F.round(haversine(F.col("lat1"), F.col("lon1"),
                                      F.col("lat2"), F.col("lon2")), 1))
        .groupBy("origin", "dest", "distance_km")
        .agg(
            F.count("*").alias("flights"),
            F.sum("seats").alias("seats_offered"),
            F.sum("boarded_total").alias("boarded_total"),
            F.round(F.sum("revenue_inr"), 2).alias("revenue_inr"),
        )
        .withColumn("load_factor_pct",
                    F.round(100.0 * F.col("boarded_total") / F.col("seats_offered"), 1))
        .withColumn("rask_inr_per_seat_km",
                    F.round(F.col("revenue_inr") / (F.col("distance_km") * F.col("seats_offered")), 4))
        .write.mode("overwrite").parquet(f"{GOLD}/route_stats")
)

# ==================================================== 7. DELAY PROPAGATION
# Inbound lateness beyond the scheduled turn buffer spills onto the same
# aircraft's next departure:
#   propagated = max(0, prev_arr_delay - (scheduled_turn - MIN_TURN))
w = Window.partitionBy("tail_number").orderBy("sched_dep_utc")

(
    completed
    .withColumn("prev_flight_id", F.lag("flight_id").over(w))
    .withColumn("prev_arr_delay_min", F.lag("arr_delay_min").over(w))
    .withColumn("prev_sched_arr_utc", F.lag("sched_arr_utc").over(w))
    .withColumn("scheduled_turn_min",
                minutes_between("sched_dep_utc", "prev_sched_arr_utc"))
    .withColumn("turn_buffer_min", F.col("scheduled_turn_min") - MIN_TURN_MIN)
    .withColumn("propagated_delay_min",
                F.greatest(F.lit(0), F.col("prev_arr_delay_min") - F.col("turn_buffer_min")))
    .withColumn("own_delay_min", F.col("dep_delay_min") - F.col("propagated_delay_min"))
    .filter(F.col("prev_flight_id").isNotNull())
    .select("tail_number", "prev_flight_id", "flight_id", "prev_arr_delay_min",
            "scheduled_turn_min", "turn_buffer_min", "propagated_delay_min",
            F.col("dep_delay_min").alias("actual_dep_delay_min"), "own_delay_min")
    .write.mode("overwrite").parquet(f"{GOLD}/delay_propagation")
)

job.commit()
print("JOB 2 (Silver->Gold) complete. Gold Parquet under:", GOLD)
