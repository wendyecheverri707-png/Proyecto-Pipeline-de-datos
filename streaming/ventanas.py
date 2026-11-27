"""Structured Streaming real. Dos consultas para no encadenar operadores de estado.
Kafka -> eventos únicos (Parquet) -> ventanas, con checkpoints independientes.
"""
from pyspark.sql import functions as F, types as T
from psycopg2.extras import execute_values
from procesamiento.curar import ENVELOPE, normalize, spark_session
from comun import *

SCHEMA=T.StructType([T.StructField('event_id',T.StringType()),T.StructField('run_id',T.StringType()),
                     T.StructField('event_time',T.TimestampType()),T.StructField('departamento',T.StringType())])


def stats():
    with pg() as conn, conn.cursor() as cur:
        cur.execute('SELECT count(*),coalesce(sum(eventos),0) FROM streaming_windows')
        n,total=cur.fetchone()
        cur.execute('SELECT count(*) FROM stream_batches'); batches=cur.fetchone()[0]
        return {'ventanas':n,'eventos':int(total),'micro_lotes':batches}


def save_batch(df,batch_id):
    rows=[(r.inicio,r.fin,r.run_id,r.departamento,r.eventos) for r in df.collect()]
    # UTC explícito para timestamps naive devueltos por PySpark.
    with pg() as conn, conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        if rows:
            execute_values(cur,'''INSERT INTO streaming_windows (inicio,fin,run_id,departamento,eventos) VALUES %s
               ON CONFLICT (inicio,fin,run_id,departamento) DO UPDATE SET eventos=EXCLUDED.eventos''',rows,page_size=1000)
        cur.execute('INSERT INTO stream_batches(batch_id) VALUES (%s) ON CONFLICT DO NOTHING',(batch_id,))


def progress(q):
    q.awaitTermination()
    p=q.recentProgress
    return {'input_rows':sum(x.get('numInputRows',0) for x in p),'progreso':p}


def main():
    spark=spark_session('SECOP - Structured Streaming')
    before=stats()
    kafka=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',BOOTSTRAP)
           .option('subscribe',TOPIC).option('startingOffsets','earliest').option('failOnDataLoss','true').load())
    events=(kafka.select(F.from_json(F.col('value').cast('string'),ENVELOPE).alias('e'))
            .select('e.event_id','e.run_id',F.try_to_timestamp('e.fecha_ingesta').alias('event_time'),
                    normalize(F.col('e.payload.departamento')).alias('departamento'))
            .filter('event_id IS NOT NULL AND run_id IS NOT NULL AND event_time IS NOT NULL')
            .withWatermark('event_time','10 minutes').dropDuplicatesWithinWatermark(['event_id']))
    first=events.writeStream.format('parquet').outputMode('append').option('checkpointLocation',HDFS+CHECKPOINT+'/dedup').trigger(availableNow=True).start(HDFS+EVENTS)
    first_stats=progress(first)
    source=spark.readStream.schema(SCHEMA).parquet(HDFS+EVENTS)
    aggregate=(source.withWatermark('event_time','10 minutes').groupBy(F.window('event_time','5 minutes'),'run_id','departamento').count()
               .select(F.col('window.start').alias('inicio'),F.col('window.end').alias('fin'),'run_id','departamento',F.col('count').alias('eventos')))
    second=aggregate.writeStream.outputMode('update').foreachBatch(save_batch).option('checkpointLocation',HDFS+CHECKPOINT+'/windows').trigger(availableNow=True).start()
    second_stats=progress(second)
    after=stats()
    run=read_json(DATA/'pending.json')['run_id'] if (DATA/'pending.json').exists() else now().strftime('%Y%m%dT%H%M%S')
    filename=EVID/f'07_streaming_{run}_{now().strftime("%H%M%S%f")}.json'
    write_json(filename,{'antes':before,'despues':after,'kafka_dedup':first_stats,'ventanas':second_stats,'checkpoint':CHECKPOINT,'modo':'availableNow'})
    print('Streaming:',filename, before,after)
    spark.stop()

if __name__=='__main__': main()
