"""Experiment 1: join + groupBy on NYC taxi trips with default Spark settings. Then read the Spark UI.
Usage: python exp1_ui_baseline.py [--hold SECONDS]"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, load_trips, load_zones, run_noop, timed, hold

p = argparse.ArgumentParser()
p.add_argument("--hold", type=int, default=0, help="seconds to keep the UI open at the end")
args = p.parse_args()

spark = get_spark("exp1-baseline")
trips, zones = load_trips(spark), load_zones(spark)
print("[exp1] trips read:", trips.count())

job = (trips.join(zones, trips.PULocationID == zones.LocationID)
       .groupBy("Borough", "Zone")
       .agg(F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.sum("total_amount"), 0).alias("revenue"))
       .orderBy(F.desc("trips")))

job.explain()
timed("exp1", "default settings (AQE on, 200 shuffle partitions)", lambda: run_noop(job))
job.show(10, False)
hold(args.hold)