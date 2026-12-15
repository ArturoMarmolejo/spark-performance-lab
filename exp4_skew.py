"""Experiment 4: a deliberately skewed join key, fixed with AQE skew-join handling and with salting.
Usage: python -u exp4_skew.py [--hold SECONDS]"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, load_trips, load_zones, run_noop, timed, hold

p = argparse.ArgumentParser()
p.add_argument("--hold", type=int, default=0, help="seconds to keep the UI open at the end")
args = p.parse_args()

spark = get_spark("exp4-skew")
SALTS = 16

zones = load_zones(spark).withColumnRenamed("LocationID", "key")
# 80 percent of the trips get key 1 on purpose: one hot key
trips = (load_trips(spark)
         .withColumn("key", F.when(F.rand(42) < 0.8, F.lit(1)).otherwise(F.col("PULocationID")))
         .select("key", "total_amount"))

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # force a sort-merge join (skew handling is for it)
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.adaptive.enabled", "false")

# proof of the skew: how many rows land in each shuffle partition
sizes = trips.repartition(200, "key").groupBy(F.spark_partition_id().alias("p")).count()
st = sizes.agg(F.count("*").alias("non_empty"), F.max("count").alias("largest"),
               F.expr("percentile_approx(count, 0.5)").alias("median")).first()
print(f"[exp4] shuffle partitions holding data: {st['non_empty']} of 200, "
      f"largest: {st['largest']:,} rows, median: {st['median']:,} rows")


def aggregate(joined):
    return (joined.groupBy("Borough", "Zone")
            .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 0).alias("revenue")))


def check(label, df):
    r = df.agg(F.sum("trips"), F.sum("revenue")).first()
    print(f"[exp4] check {label}: trips={r[0]:,} revenue={r[1]:,.0f}")
    return (r[0], r[1])


def measure(label, df):
    print(f"\n===== {label} =====")
    run_noop(df)                                        # warm-up, not timed
    timed("exp4", label, lambda: run_noop(df), repeat=3)
    return check(label, df)


# A: skewed key, AQE off
a = measure("skewed key, AQE off", aggregate(trips.join(zones, "key")))

# B: AQE on with skew-join handling (thresholds lowered because this data is small)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")     # isolate the skew handling
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "10m")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "4m")
b = measure("skewed key, AQE skew-join handling", aggregate(trips.join(zones, "key")))

# C: salting, AQE off. Left side gets a random salt; right side is copied once per salt value.
spark.conf.set("spark.sql.adaptive.enabled", "false")
salted_trips = trips.withColumn("salt", (F.rand(7) * SALTS).cast("int"))
salted_zones = zones.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(SALTS)])))
c = measure(f"skewed key, salting ({SALTS} salts)", aggregate(salted_trips.join(salted_zones, ["key", "salt"])))

assert a[0] == b[0] == c[0], "trip counts must be identical"
assert max(a[1], b[1], c[1]) - min(a[1], b[1], c[1]) <= 1, "revenue may differ only by float rounding"
print("\n[exp4] all three variants return identical totals")
hold(args.hold)