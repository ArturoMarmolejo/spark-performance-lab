"""Experiment 2: sort-merge join vs broadcast hash join. Same query, explain() plans and timings.
Usage: python exp2_join_strategies.py [--hold SECONDS]"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, load_trips, load_zones, run_noop, timed, hold

p = argparse.ArgumentParser()
p.add_argument("--hold", type=int, default=0, help="seconds to keep the UI open at the end")
args = p.parse_args()

spark = get_spark("exp2-join-strategies")
trips, zones = load_trips(spark), load_zones(spark)


def query(zones_side):
    return (trips.join(zones_side, trips.PULocationID == zones_side.LocationID)
            .groupBy("Borough", "Zone")
            .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 0).alias("revenue")))


# the same settings for both variants, so only the join strategy differs
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")      # no automatic broadcast

variants = [("sort-merge join", query(zones)),
            ("broadcast hash join (hint)", query(F.broadcast(zones)))]

for label, df in variants:
    print(f"\n===== {label} =====")
    df.explain()
    run_noop(df)                                   # warm-up run, not timed
    timed("exp2", label, lambda: run_noop(df), repeat=3)

hold(args.hold)