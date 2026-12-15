"""Experiment 3: spark.sql.shuffle.partitions and AQE partition coalescing on a shuffle-heavy groupBy.
Usage: python -u exp3_partitions_aqe.py [--hold SECONDS]"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, load_trips, run_noop, timed, hold

p = argparse.ArgumentParser()
p.add_argument("--hold", type=int, default=0, help="seconds to keep the UI open at the end")
args = p.parse_args()

spark = get_spark("exp3-partitions-aqe")
trips = load_trips(spark)

heavy = (trips.groupBy("PULocationID", "DOLocationID",
                       F.date_trunc("hour", "tpep_pickup_datetime").alias("hour"))
         .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue")))
print("[exp3] number of groups:", heavy.count())

# Part A: AQE off, so the partition count we set is exactly the number of reduce tasks
spark.conf.set("spark.sql.adaptive.enabled", "false")
for n in (4, 12, 50, 200, 1000, 4000):
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    run_noop(heavy)                                          # warm-up, not timed
    timed("exp3", f"AQE off, {n} shuffle partitions", lambda: run_noop(heavy), repeat=3)

# Part B: AQE on, it merges small shuffle partitions after seeing the real sizes
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
for n in (200, 4000):
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    run_noop(heavy)
    timed("exp3", f"AQE on (coalescing), {n} initial partitions", lambda: run_noop(heavy), repeat=3)

hold(args.hold)