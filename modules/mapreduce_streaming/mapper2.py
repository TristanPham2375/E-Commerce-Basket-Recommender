#!/usr/bin/env python3
# Stage 2 mapper: keep only frequent items (from Stage 1), emit each item pair
import sys
from itertools import combinations
freq = set()
with open("item_counts.tsv") as f:
    for l in f:
        k, v = l.rstrip("\n").split("\t")
        if k != "__BASKETS__":
            freq.add(k)
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) < 2 or not parts[1]:
        continue
    items = sorted(set(parts[1].split(",")) & freq)
    for a, b in combinations(items, 2):
        print(a + "," + b + "\t1")
