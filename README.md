# Spark performance lab (NYC taxi)

Why is a Spark job slow, and how do we make it faster? Four small experiments on NYC Yellow Taxi trips,
read through the Spark UI (screenshots and its REST API) and timed before and after each change.

- **Data:** Yellow Taxi trips Jan to Mar 2024 (9,554,778 rows with a pickup zone) and the 265-row taxi zone lookup.
- **Environment:** Spark 3.5.10 in local mode on 12 cores, 6 GB driver. Timings are the median of 3 runs after one warm-up run.
- **Reproduce:** create a venv with `pip install "pyspark>=3.5,<3.6"`, download the data, then run `bash run_all.sh` (about 6 minutes).
  It rewrites `results/timings.csv`, `results/ui_report.txt` and one output file per experiment.

```bash
mkdir -p data
for m in 01 02 03; do curl -fL -o data/yellow_2024-$m.parquet https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-$m.parquet; done
curl -fL -o data/taxi_zone_lookup.csv https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
```

## Results at a glance

| Experiment | Variant | Seconds | Compared with |
|---|---|---|---|
| 1. Baseline | join + groupBy, Spark defaults | 3.12 | (first run, includes JVM warm-up) |
| 2. Join | sort-merge join | 3.27 | |
| 2. Join | broadcast hash join (hint) | 0.94 | 3.5 times faster |
| 3. Partitions (AQE off) | 4 | 2.79 | |
| 3. Partitions (AQE off) | **12** | **1.74** | best |
| 3. Partitions (AQE off) | 50 | 1.90 | |
| 3. Partitions (AQE off) | 200 (default) | 1.90 | |
| 3. Partitions (AQE off) | 1000 | 2.69 | |
| 3. Partitions (AQE off) | 4000 | 5.63 | 3.2 times slower than best |
| 3. AQE on | 200 initial partitions | 1.87 | |
| 3. AQE on | 4000 initial partitions | 1.94 | 2.9 times faster than 4000 with AQE off |
| 4. Skew | skewed key, AQE off | 3.82 | |
| 4. Skew | AQE skew-join handling | 2.04 | 1.9 times faster |
| 4. Skew | salting (16 salts) | 2.13 | 1.8 times faster |

Differences below about 0.3 s are noise (the same experiment gave 3.01 to 4.09 s for the sort-merge join across three runs).
The ratios, not the absolute seconds, are what carries over to a real cluster.

## 1. Reading the Spark UI (`exp1_ui_baseline.py`)

The job joins trips with zones, then groups by borough and zone. What the UI shows (`results/screenshots/`, `results/ui_report.txt`):

- **Scan stage:** 12 tasks, 31.8 MiB read. The files total 153 MiB, but only the 3 needed columns are read (column pruning, visible in
  `ReadSchema` in the plan), and the null filter is pushed into the Parquet scan.
- **Shuffle:** the map side writes only 0.2 MiB, because each task pre-aggregates (`partial_count`) before shuffling.
- **Partitions:** 200 shuffle partitions were requested, but AQE coalesced the tiny shuffle into 1 task (the final stages show 1 task).
- **Skipped stages** in the Jobs tab are shuffle outputs that Spark reused instead of recomputing.
- **Join:** Spark chose a broadcast hash join by itself, because the zones table is far below the 10 MB threshold.
- Task times are even (258 / 1783 / 1868 ms min / median / max): no skew in this query.

## 2. Sort-merge join against broadcast join (`exp2_join_strategies.py`)

Same query, automatic broadcast switched off, AQE off, so only the join strategy differs (full plans in `results/exp2_output.txt`):

| | Sort-merge | Broadcast hash |
|---|---|---|
| Plan | `SortMergeJoin`, with `Exchange hashpartitioning(PULocationID, 200)` and a `Sort` on **both** sides | `BroadcastHashJoin ... BuildRight`, with a `BroadcastExchange` on the 265-row side only |
| Shuffle of the 9.5M-row side | 63.6 MiB written, 200 tasks read it (task time 27 / 79 / 1005 ms) | none (0.2 MiB, the aggregation only) |
| Time | 3.27 s | 0.94 s |

The broadcast join wins because the small table is copied to every task, so the big table never moves and is never sorted.
Across three runs the speed-up was 3.5 to 4.9 times. With two big tables the sort-merge join is the right choice.

## 3. Shuffle partitions and AQE (`exp3_partitions_aqe.py`)

A heavier groupBy (pickup zone, dropoff zone, hour: 3,476,529 groups). With AQE off, the partition count is the number of reduce tasks:

| Partitions | Time | What the UI shows |
|---|---|---|
| 4 | 2.79 s | only 4 of the 12 cores work in the reduce stage |
| 12 | 1.74 s | one task per core: best |
| 50 to 200 | 1.90 s | still fine; tasks are small but cheap |
| 1000 | 2.69 s | tasks of about 14 ms each: overhead starts to show |
| 4000 | 5.63 s | 4000 tasks of 11 to 15 ms; executor time 13 to 18 s against 3.5 to 4.5 s for 12 to 200 partitions; shuffle write grows from 61.5 to 81.9 MiB |

With **AQE on**, the reduce stage runs as 13 tasks (from 200) or 12 tasks (from 4000): AQE reads the real shuffle sizes and merges small
partitions. Starting from 4000 it takes 1.94 s, against 5.63 s with AQE off, so there is no need to tune the number by hand.

## 4. Skew (`exp4_skew.py`)

80 percent of the trips get join key 1 on purpose. With 200 shuffle partitions, 144 hold data; the largest holds **7,643,813 rows**,
the median 534 rows.

| Variant | Time | Join stage tasks (min / median / max ms) | Max / median |
|---|---|---|---|
| A. skewed, AQE off | 3.82 s | 24 / 54 / **4264** | 79 |
| B. AQE skew-join handling | 2.04 s | 12 / 36 / 1267 (208 tasks: the hot partition was split) | 35 |
| C. salting, 16 salts | 2.13 s | 18 / 49 / 926 | 19 |

All three return identical totals (9,554,778 trips; revenue differs by 1 from float rounding). In A, one task does the work of the whole stage
while the other cores wait. AQE splits the hot partition at run time without any code change. Salting spreads the hot key by hand: a random
salt on the big side, the small side copied once per salt. It works on any Spark version but costs code, a bigger small table and care.
The default AQE skew thresholds (256 MB) are far above this data size, so they were lowered to 10 MB for the experiment.

## Conclusions

1. Look at stages, tasks, shuffle size and the max/median task time before changing anything.
2. Broadcast the small side of a join; sort-merge only when both sides are large.
3. Keep partitions near the number of cores times a small factor, or let AQE coalesce them; thousands of tiny tasks cost more than they save.
4. A skewed key shows up as one very long task. Fix it with AQE skew handling first, and with salting when AQE cannot help.

## Limits

Local mode on one machine (no network between nodes), a few million rows, three timed runs per variant. Shuffle costs would be larger on a cluster.
No cluster-level tuning (executor sizing, memory, file sizes) was tested.

## Files

`common.py` (session, loading, timing, UI report), `exp1_*.py` to `exp4_*.py`, `run_all.sh`, `results/` (timings, UI numbers, outputs, screenshots).