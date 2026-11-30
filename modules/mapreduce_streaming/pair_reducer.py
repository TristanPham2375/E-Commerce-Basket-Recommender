#!/usr/bin/env python3
# Stage 2 reducer: sum pair counts, keep >= min count, compute rule metrics.
# argv[1] = min pair count. Output: a b count support conf(a->b) conf(b->a) lift
import sys
min_count = int(sys.argv[1])
counts, N = {}, 0
with open("item_counts.tsv") as f:
    for l in f:
        k, v = l.rstrip("\n").split("\t")
        if k == "__BASKETS__":
            N = int(v)
        else:
            counts[k] = int(v)
def emit(key, total):
    if key is None or total < min_count:
        return
    a, b = key.split(",")
    support = total / N
    print("\t".join([a, b, str(total), "%.6f" % support,
                     "%.6f" % (total / counts[a]), "%.6f" % (total / counts[b]),
                     "%.6f" % (total * N / (counts[a] * counts[b]))]))
cur, total = None, 0
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k != cur:
        emit(cur, total)
        cur, total = k, 0
    total += int(v)
emit(cur, total)
