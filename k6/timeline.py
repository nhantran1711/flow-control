"""Per-window time series of a k6 run (step 46): python k6/timeline.py target/k6/run.json.gz [seconds per window, default 5].

Reads k6's JSON output (one data point per line, gzipped or not) and keeps the measured scenario's own metrics
(charges.js adds them only in `main`), so a fault shows up as a curve instead of vanishing into one average.
"""
import gzip
import json
import os
import sys
from collections import defaultdict
from datetime import datetime

OUTCOMES = ["approved", "declined", "failed", "unknown", "throttled", "rejected", "no_answer"]


def points(path):
    opener = gzip.open if path.endswith(".gz") else open

    with opener(path, "rt", encoding="utf-8") as lines:
        # Read the JSON lines and yield only the "Point" metrics, with their metric name, timestamp, and value
        for line in lines:
            point = json.loads(line)

            if point.get("type") == "Point":
                yield point["metric"], datetime.fromisoformat(point["data"]["time"]).timestamp(), point["data"]["value"]


def main(path, every):
    windows = defaultdict(lambda: {"outcomes": defaultdict(int), "checkout": [], "latency": []})
    start = None

    # Read the points from the k6 output and bucket them into windows of size `every` seconds, keeping track of outcomes, checkout rejections, and latencies
    for metric, t, value in points(path):
        if metric not in OUTCOMES and metric not in ("checkout_rejected", "answered_ms", "attempts"):
            continue

        start = t if start is None else min(start, t)
        w = windows[int(t)]  # bucketed by whole second first; start isn't known until the first measured point
        
        # Add the value to the appropriate list or counter in the window, depending on the metric type
        if metric in OUTCOMES or metric == "attempts":  # attempts: HTTP requests, retries included (step 49)
            w["outcomes"][metric] += int(value)
        elif metric == "checkout_rejected":
            w["checkout"].append(value)
        else:
            w["latency"].append(value)

    merged = defaultdict(lambda: {"outcomes": defaultdict(int), "checkout": [], "latency": []})

    # Merge the per-second windows into larger windows of size `every` seconds, summing the outcomes and concatenating the checkout and latency lists
    for second, w in windows.items():
        m = merged[int((second - int(start)) // every) * every]
        
        # Add the counts of each outcome to the merged window's outcomes
        for outcome, n in w["outcomes"].items():
            m["outcomes"][outcome] += n

        m["checkout"] += w["checkout"]
        m["latency"] += w["latency"]

    # Read any events from a corresponding .events file (if it exists) and store them in a dictionary keyed by the start time of each window
    events = defaultdict(list)
    log = path.split(".json")[0] + ".events"
    
    if os.path.exists(log):
        for e in json.load(open(log)):
            events[int((e["time"] - int(start)) // every) * every].append(f"{e['event']} @{e['time'] - start:.0f}s")

    # Print the header for the output table, then iterate over the merged windows in order and print the statistics for each window, including the number of requests sent, the percentage of rejected and unknown outcomes, the number of no-answer outcomes, the percentage of checkout rejections, and the 99th percentile latency
    print(f"{'from s':>6} {'sent/s':>7} {'tries/s':>7} {'rejected':>9} {'UNKNOWN':>8} {'no answer':>9} {'checkout rej':>12} {'P99 ms':>7}")
    
    # Iterate over the merged windows in order and print the statistics for each window
    for at in sorted(merged):
        m = merged[at]
        
        sent = sum(m["outcomes"][o] for o in OUTCOMES)

        answered = sent - m["outcomes"]["no_answer"]

        pct = lambda n: f"{100 * n / max(1, answered):.1f}%"

        latency = sorted(m["latency"])

        p99 = latency[min(len(latency) - 1, int(0.99 * len(latency)))] if latency else 0
        
        checkout = 100 * sum(m["checkout"]) / max(1, len(m["checkout"]))
        
        print(f"{at:>6} {sent / every:>7.0f} {m['outcomes']['attempts'] / every:>7.0f} {pct(m['outcomes']['rejected'] + m['outcomes']['throttled']):>9} "
              f"{pct(m['outcomes']['unknown']):>8} {m['outcomes']['no_answer']:>9} {checkout:>11.1f}% {p99:>7.0f}"
              + ("  <- " + ", ".join(events[at]) if events[at] else ""))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 5)
