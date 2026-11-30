#!/usr/bin/env python3
# Sums values per key. argv[1] = min count (0 = no filtering, used as combiner).
# The special key __BASKETS__ is always kept.
import sys
min_count = int(sys.argv[1]) if len(sys.argv) > 1 else 0
cur, total = None, 0
def flush():
    if cur is not None and (cur == "__BASKETS__" or total >= min_count):
        print(cur + "\t" + str(total))
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k != cur:
        flush()
        cur, total = k, 0
    total += int(v)
flush()
