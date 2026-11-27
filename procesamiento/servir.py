"""Indicadores precalculados por Spark; publicación transaccional en PostgreSQL."""
from pyspark.sql import functions as F
from psycopg2.extras import execute_values
from procesamiento.curar import spark_session
from comun import *


def replace(cur,table,columns,rows):
    cur.execute(f'DELETE FROM {table}')
    if rows: execute_values(cur,f'INSERT INTO {table} ({columns}) VALUES %s',rows,page_size=1000)


def main():
    m=read_json(DATA/'pending.json'); run=m['run_id']
    spark=spark_session('SECOP - Indicadores')
    df=spark.read.parquet(HDFS+CURATED).cache()
    general=df.agg(F.count('*').alias('contratos'),F.sum('valor_contrato').alias('valor_total'),F.avg('valor_contrato').alias('valor_promedio'),F.countDistinct('departamento').alias('departamentos')).first()
    tables={}
    dimensions=[('kpi_departamento','departamento'),('kpi_entidad','entidad'),('kpi_modalidad','modalidad'),('kpi_mensual','mes')]
    if VARIANT=='semaforo': dimensions.append(('kpi_diario','dia'))
    for table,col in dimensions:
        target=df.withColumn('mes',F.trunc('fecha_firma','month')) if col=='mes' else df.withColumn('dia',F.col('fecha_firma')) if col=='dia' else df
        tables[table]=(col,[tuple(row) for row in target.groupBy(col).agg(F.count('*'),F.sum('valor_contrato')).collect()])
    for table,(_,rows) in tables.items():
        if sum(r[1] for r in rows)!=general.contratos or sum(r[2] for r in rows)!=general.valor_total: raise RuntimeError(f'Indicador no concilia: {table}')
    with pg() as conn, conn.cursor() as cur:
        replace(cur,'kpi_general','id,contratos,valor_total,valor_promedio,departamentos,fecha_corte,inicio_cohorte,run_id',[(1,*tuple(general),m['watermark_nuevo'],m['start_date'],run)])
        for table,(col,rows) in tables.items(): replace(cur,table,f'{col},contratos,valor_total',rows)
        # También consolida ejecuciones recuperadas tras un fallo, presentes en el lago.
        observed=[r.run_id for r in df.select('run_id').distinct().collect() if r.run_id]
        for rid in set(observed+[run]):
            cur.execute('INSERT INTO batch_runs(run_id,corte,contratos) VALUES (%s,%s,%s) ON CONFLICT(run_id) DO NOTHING',(rid,m['watermark_nuevo'],general.contratos))
    write_json(EVID/f'08_servicio_{run}.json',{'general':general.asDict(),'tablas':{k:len(v[1]) for k,v in tables.items()},'fecha_corte_exclusiva':m['watermark_nuevo']})
    # Exportación real, sin payload personal, para la entrega académica.
    import csv
    folder=DATA/'servicio'; folder.mkdir(exist_ok=True)
    with pg() as conn, conn.cursor() as cur:
        for table in ['kpi_general',*tables,'streaming_windows','batch_runs','stream_batches']:
            cur.execute(f'SELECT * FROM {table} ORDER BY 1')
            with (folder/f'{table}.csv').open('w',encoding='utf-8',newline='') as f:
                writer=csv.writer(f); writer.writerow([x.name for x in cur.description]); writer.writerows(cur.fetchall())
    spark.stop()

if __name__=='__main__': main()
