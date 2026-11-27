#!/usr/bin/env python3
"""Reduce: Hadoop entrega las claves ordenadas; acumular cada grupo."""
import sys
from itertools import groupby
for key, rows in groupby((line.rstrip('\n').split('\t',1) for line in sys.stdin),key=lambda r:r[0]):
    print(f'{key}\t{sum(int(r[1]) for r in rows)}')
