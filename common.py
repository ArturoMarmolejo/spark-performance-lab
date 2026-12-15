"""Shared helpers: Spark session, data loading, timing, and a text version of the Spark UI numbers.
Results go to results/timings.csv and results/ui_report.txt."""
import csv
import json
import statistics
import time
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
RESULTS = ROOT / "results"
_state = {"spark": None, "last_stage": -1}


def get_spark(name, conf=None):
    """Local Spark on all cores. Spark defaults apply unless an experiment overrides them in `conf`."""
    b = (SparkSession.builder.master("local[*]").appName(name)
         .config("spark.driver.memory", "6g")
         .config("spark.ui.port", "4040")
         .config("spark.sql.session.timeZone", "UTC"))
    for k, v in (conf or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    _state["spark"] = spark
    return spark


def load_trips(spark):
    cols = ["tpep_pickup_datetime", "PULocationID", "DOLocationID", "passenger_count",
            "trip_distance", "fare_amount", "total_amount"]
    return (spark.read.parquet(str(DATA / "yellow_2024-*.parquet"))
            .select(*cols).where(F.col("PULocationID").isNotNull()))


def load_zones(spark):
    return (spark.read.option("header", True).option("inferSchema", True)
            .csv(str(DATA / "taxi_zone_lookup.csv")))


def run_noop(df):
    """Run the whole query but write nothing: measures the query, not the output."""
    df.write.format("noop").mode("overwrite").save()


def _get(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)


def ui_report(label, top=5):
    """Append the Spark UI numbers (from its REST API) for the stages run since the last call."""
    spark = _state["spark"]
    if spark is None:
        return
    time.sleep(1.5)                                    # let the UI catch up with the last events
    sc = spark.sparkContext
    base = f"http://localhost:{sc.uiWebUrl.rsplit(':', 1)[1]}/api/v1/applications/{sc.applicationId}"
    stages = [s for s in _get(f"{base}/stages?status=complete") if s["stageId"] > _state["last_stage"]]
    if not stages:
        return
    _state["last_stage"] = max(s["stageId"] for s in stages)
    stages.sort(key=lambda s: s["executorRunTime"], reverse=True)
    mib = lambda b: f"{b / 1048576:.1f}"
    lines = [f"== {label}: {len(stages)} stages, top {top} by executor time ==",
             f"{'stage':>5} {'tasks':>6} {'run_s':>6} {'in_MiB':>7} {'shufR_MiB':>9} {'shufW_MiB':>9}"
             f"   task ms min/med/max   max/med"]
    for s in stages[:top]:
        try:
            q = _get(f"{base}/stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0,0.5,1")["duration"]
            spread = f"{q[0]:>5.0f}/{q[1]:>5.0f}/{q[2]:>6.0f}   {q[2] / q[1] if q[1] else 0:>6.1f}"
        except Exception:
            spread = "n/a"
        lines.append(f"{s['stageId']:>5} {s['numTasks']:>6} {s['executorRunTime'] / 1000:>6.1f} "
                     f"{mib(s['inputBytes']):>7} {mib(s['shuffleReadBytes']):>9} {mib(s['shuffleWriteBytes']):>9}   {spread}")
    text = "\n".join(lines)
    print(text)
    RESULTS.mkdir(exist_ok=True)
    with (RESULTS / "ui_report.txt").open("a") as f:
        f.write(text + "\n\n")


def timed(experiment, label, action, repeat=1):
    """Run `action` `repeat` times, store the median seconds in results/timings.csv, add the UI numbers."""
    secs = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        action()
        secs.append(time.perf_counter() - t0)
    median = round(statistics.median(secs), 2)
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / "timings.csv"
    is_new = not path.exists()
    with path.open("a", newline="") as f:
        w = csv.writer(f)
        if is_new:
            w.writerow(["experiment", "label", "seconds"])
        w.writerow([experiment, label, median])
    print(f"[timing] {experiment} | {label}: {median}s (median of {repeat})")
    ui_report(f"{experiment}: {label}")
    return median


def hold(seconds):
    """Keep the session alive so the Spark UI can be opened and screenshotted."""
    if seconds:
        print(f"[ui] open http://localhost:4040 now; closing in {seconds} s (Ctrl+C to stop earlier)")
        time.sleep(seconds)