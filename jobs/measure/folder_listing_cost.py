#!/usr/bin/env python3
"""
folder_listing_cost.py - how long does listing the landing folder take as it grows?

Spark's file source lists the whole source folder (Hadoop FileSystem
listStatus + glob filter) on every trigger, then filters out files it has seen.
This times that exact call on the bind-mounted folder, at growing file counts,
inside the spark container. Run with spark-submit (needs the JVM):

    spark-submit /opt/kloudkart/jobs/measure/folder_listing_cost.py /opt/kloudkart/landing/_listtest 100 1000 5000 20000
"""

import os
import statistics
import sys
import time

from pyspark.sql import SparkSession

folder = sys.argv[1]
sizes = [int(x) for x in sys.argv[2:]]
spark = SparkSession.builder.master("local[2]").appName("listing_cost").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()
path = jvm.org.apache.hadoop.fs.Path("file://" + folder)
fs = path.getFileSystem(conf)

os.makedirs(folder, exist_ok=True)
body = "event_id,event_time\n" + "x,y\n" * 80
made = 0
print("files,hadoop_list_ms_median,hadoop_list_ms_max,python_scandir_ms_median")
for n in sizes:
    while made < n:
        with open(os.path.join(folder, f"events_{made:06d}_20260101T000000.csv"), "w") as fh:
            fh.write(body)
        made += 1
    h, p = [], []
    for _ in range(5):
        t = time.perf_counter()
        st = fs.globStatus(jvm.org.apache.hadoop.fs.Path("file://" + folder + "/events_*.csv"))
        _ = [s.getModificationTime() for s in st]
        h.append((time.perf_counter() - t) * 1000)
        t = time.perf_counter()
        _ = [e.stat().st_mtime for e in os.scandir(folder) if e.name.startswith("events_")]
        p.append((time.perf_counter() - t) * 1000)
    print(f"{n},{statistics.median(h):.0f},{max(h):.0f},{statistics.median(p):.0f}", flush=True)
spark.stop()
