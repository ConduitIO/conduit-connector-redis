#!/usr/bin/env python3
"""Summarize runs.csv: per condition the median, mean, standard deviation (and
coefficient of variation) and range of the ground-truth rate, and the A/A
delta. The rate is (XLEN at 50 s - XLEN at 10 s) / 40 s read from Redis."""
import csv
import statistics
import sys
from collections import defaultdict

rows = list(csv.DictReader(open(sys.argv[1])))
by = defaultdict(list)
order = []
for r in rows:
    if r["round"] == "0" or r["rate_per_s"] == "NA":  # round 0 is the discarded warm-up
        continue
    if r["label"] not in by:
        order.append(r["label"])
    by[r["label"]].append((int(r["xlen_b"]) - int(r["xlen_a"])) / 40)  # records per second, not truncated

print("| condition | n | median rec/s | mean | sd | cv | min | max |")
print("|---|---|---|---|---|---|---|---|")
for lab in order:
    v = by[lab]
    mean = statistics.mean(v)
    sd = statistics.stdev(v) if len(v) > 1 else 0.0
    print(f"| {lab} | {len(v)} | {statistics.median(v):.1f} | {mean:.1f} | {sd:.1f} | {100 * sd / mean if mean else 0:.1f}% | {min(v):.1f} | {max(v):.1f} |")

if "always-10000" in by and "always-10000-aa" in by:
    a, b = statistics.median(by["always-10000"]), statistics.median(by["always-10000-aa"])
    print(f"\nA/A control (always-10000 vs the same condition again): median delta {100 * (b - a) / a:+.1f}%")
    print("A delta between two conditions smaller than this, or than their cv, is not resolved.")

print(f"\nruns with no result: {sum(1 for r in rows if r['rate_per_s'] == 'NA')} of {len(rows)}")
