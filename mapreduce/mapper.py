#!/usr/bin/env python3
"""Map: por cada fila RAW, emitir departamento y 1 (incluye duplicados)."""
import json
import sys
for line in sys.stdin:
    row=json.loads(line)
    dep=row['payload'].get('departamento') or 'SIN_INFORMACION'
    # JSON escapa tabulaciones/saltos; reduce trabaja sobre clave estable.
    print(json.dumps(dep,ensure_ascii=False)+'\t1')
