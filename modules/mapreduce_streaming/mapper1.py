#!/usr/bin/env python3
# Stage 1 mapper: input line = order_id <TAB> item,item,item
# emits (item, 1) for each distinct item, plus (__BASKETS__, 1) per basket
import sys
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) < 2 or not parts[1]:
        continue
    print("__BASKETS__\t1")
    for item in set(parts[1].split(",")):
        print(item + "\t1")
