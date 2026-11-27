"""Comparación de la consulta real Hive con la tabla precalculada PostgreSQL."""
import csv
from decimal import Decimal
from comun import *

def main():
    with (EVID/'09_hive.txt').open() as f:
        rows=list(csv.DictReader(f,delimiter='\t'))
    hive={r['departamento']:(int(r['contratos']),Decimal(r['valor_total'])) for r in rows}
    with pg() as conn,conn.cursor() as cur:
        cur.execute('SELECT departamento,contratos,valor_total FROM kpi_departamento ORDER BY valor_total DESC LIMIT 15')
        postgres={r[0]:(r[1],r[2]) for r in cur.fetchall()}
    ddl=(EVID/'09_hive_ddl.txt').read_text()
    checks={'consulta_15_filas':len(hive)==15,'coincide_postgres':hive==postgres,
        'tabla_externa':'CREATE EXTERNAL TABLE' in ddl,
        'sobre_curada':HDFS+CURATED in ddl,'parquet':'Parquet' in ddl or 'parquet' in ddl}
    result={'validaciones':checks,'filas':len(hive),'pass':all(checks.values())}
    write_json(EVID/'09_hive_validacion.json',result)
    print(canonical(result))
    if not result['pass']: raise RuntimeError('Hive no coincide con servicio')
if __name__=='__main__': main()
