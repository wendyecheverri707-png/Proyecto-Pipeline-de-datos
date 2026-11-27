"""Pasos 4 y 6 de la rúbrica: equivalencia MR, curado, calidad y Parquet."""
from pyspark.sql import SparkSession, functions as F, types as T, Window
from comun import *

PAYLOAD_FIELDS = ['id_contrato','departamento','ciudad','nombre_entidad','fecha_de_firma',
                  'ultima_actualizacion','valor_del_contrato','modalidad_de_contratacion','estado_contrato']
PAYLOAD = T.StructType([T.StructField(name,T.StringType()) for name in PAYLOAD_FIELDS])
ENVELOPE = T.StructType([T.StructField(name,T.StringType()) for name in
                        ['id_registro','event_id','fecha_ingesta','run_id']]+[T.StructField('payload',PAYLOAD)])


def spark_session(name):
    return (SparkSession.builder.appName(name)
            .config('spark.sql.session.timeZone','UTC')
            .config('spark.sql.shuffle.partitions','8')
            .config('spark.hadoop.dfs.replication','1').getOrCreate())


def raw_department(col):
    return F.when(col.isNull() | (col==''),F.lit('SIN_INFORMACION')).otherwise(col)


def normalize(col):
    val=F.upper(F.trim(F.regexp_replace(col,r'\s+',' ')))
    return F.when(val.isNull() | (val==''),F.lit('SIN_INFORMACION')).otherwise(val)


def transform(raw):
    """Devuelve latest, válidos, cuarentena; conserva versión más recientemente observada."""
    parsed=raw.select(F.from_json('value',ENVELOPE).alias('e'),'value')
    base=parsed.select('e.*','value').select(
        F.trim('id_registro').alias('id_registro'),'event_id','run_id',
        F.try_to_timestamp('fecha_ingesta').alias('fecha_ingesta'),
        F.expr('try_cast(substring(payload.fecha_de_firma,1,10) as date)').alias('fecha_firma'),
        F.try_to_timestamp('payload.ultima_actualizacion').alias('ultima_actualizacion'),
        F.expr('try_cast(payload.valor_del_contrato as decimal(24,2))').alias('valor_contrato'),
        normalize(F.col('payload.departamento')).alias('departamento'),
        normalize(F.col('payload.ciudad')).alias('ciudad'),
        normalize(F.col('payload.nombre_entidad')).alias('entidad'),
        normalize(F.col('payload.modalidad_de_contratacion')).alias('modalidad'),
        normalize(F.col('payload.estado_contrato')).alias('estado'),'value')
    invalid_id=F.col('id_registro').isNull() | (F.col('id_registro')=='')
    noid=base.filter(invalid_id).withColumn('motivo',F.lit('ID_INVALIDO'))
    known=base.filter(~invalid_id)
    known=known.withColumn('ultima_actualizacion',F.to_utc_timestamp('ultima_actualizacion','America/Bogota'))
    known=known.withColumn('ultima_actualizacion',F.when(F.col('ultima_actualizacion')<=F.col('fecha_ingesta'),F.col('ultima_actualizacion')))
    source_valid=F.when(F.col('ultima_actualizacion')<=F.col('fecha_ingesta'),F.col('ultima_actualizacion'))
    w=Window.partitionBy('id_registro').orderBy(source_valid.desc_nulls_last(),F.col('fecha_ingesta').desc_nulls_last(),F.col('event_id').desc_nulls_last())
    latest=known.withColumn('rn',F.row_number().over(w)).filter('rn=1').drop('rn')
    invalid=(F.col('fecha_firma').isNull() | F.col('fecha_ingesta').isNull() |
             (F.col('fecha_firma')>F.to_date(F.from_utc_timestamp('fecha_ingesta','America/Bogota'))) |
             F.col('valor_contrato').isNull() | (F.col('valor_contrato')<0) | F.col('event_id').isNull())
    bad=latest.filter(invalid).withColumn('motivo',F.lit('FECHA_VALOR_EVENTO_INVALIDO'))
    valid=latest.filter(~invalid).drop('value').withColumn('year',F.year('fecha_firma')).withColumn('month',F.month('fecha_firma'))
    return known,latest,valid,noid.unionByName(bad)


def main():
    spark=spark_session('SECOP - Curado y calidad')
    client=hdfs_client()
    m=read_json(DATA/'pending.json'); run=m['run_id']
    raw=spark.read.option('recursiveFileLookup','true').option('pathGlobFilter','*.jsonl').text(HDFS+RAW).cache()
    total=raw.count()
    spark_counts={r['departamento']:r['count'] for r in raw.select(raw_department(F.get_json_object('value','$.payload.departamento')).alias('departamento')).groupBy('departamento').count().collect()}
    mr_counts={json.loads(k):int(v) for k,v in (line.rstrip('\n').split('\t',1) for line in (DATA/'mapreduce.tsv').read_text().splitlines() if line)}
    equal=mr_counts==spark_counts and sum(mr_counts.values())==total
    write_json(EVID/f'04_equivalencia_{run}.json',{'mapreduce':mr_counts,'spark':spark_counts,'total_raw':total,'coinciden':equal})
    if not equal:
        write_json(EVID/f'06_calidad_{run}.json',{'run_id':run,'estado':'FAIL','raw':total,
            'curada':None,'descartados':None,'validaciones':{'mapreduce_spark':False},
            'motivo':'Detenido antes de transformar: MapReduce y Spark no coinciden'})
        raise RuntimeError('MapReduce y Spark no coinciden')
    known,latest,valid,rejected=transform(raw)
    valid=valid.cache(); rejected=rejected.cache()
    n_known=known.count(); n_latest=latest.count(); n_valid=valid.count(); n_bad=rejected.count()
    duplicates=n_known-n_latest
    nulls=valid.filter('id_registro IS NULL OR fecha_firma IS NULL OR fecha_ingesta IS NULL OR valor_contrato IS NULL').count()
    neg=valid.filter('valor_contrato < 0').count()
    unknown=valid.filter("departamento IN ('SIN_INFORMACION','NO DEFINIDO')").count()
    distinct=valid.select('id_registro').distinct().count()
    tests={'raw_no_vacio':total>0,'curada_no_vacia':n_valid>0,'sin_nulos_clave':nulls==0,
           'sin_duplicados':distinct==n_valid,'valor_no_negativo':neg==0,
           'reconciliacion':total==n_valid+n_bad+duplicates,'mapreduce_spark':equal}
    report={'run_id':run,'raw':total,'con_id':n_known,'versiones_unicas':n_latest,'duplicados_o_versiones_anteriores':duplicates,
            'descartados':n_bad,'curada':n_valid,'departamento_desconocido':unknown,'validaciones':tests,
            'motivos':{r['motivo']:r['count'] for r in rejected.groupBy('motivo').count().collect()},'estado':'PASS' if all(tests.values()) else 'FAIL'}
    report['transformaciones']={'antes_parseo':total,'despues_id_valido':n_known,
        'despues_dedup':n_latest,'despues_validacion':n_valid,
        'actualizacion_fuente_presente':latest.filter('ultima_actualizacion IS NOT NULL').count(),
        'categorias_sin_informacion':{c:valid.filter(F.col(c)=='SIN_INFORMACION').count() for c in ['departamento','ciudad','entidad','modalidad','estado']}}
    report['rangos_temporales']=valid.agg(F.min('fecha_firma').alias('firma_min'),F.max('fecha_firma').alias('firma_max'),
        F.min('fecha_ingesta').alias('ingesta_min_utc'),F.max('fecha_ingesta').alias('ingesta_max_utc'),
        F.max('ultima_actualizacion').alias('actualizacion_max_utc')).first().asDict()
    write_json(EVID/f'06_calidad_{run}.json',report)
    if not all(tests.values()): raise RuntimeError('Falló calidad; no se publicará ni avanzará watermark')
    rejected.select('id_registro','motivo','value').write.mode('overwrite').json(HDFS+LAKE+'/quality/'+run)
    # Escribir staging separado para no destruir la zona publicada si la escritura falla.
    stage=LAKE+'/staging/'+run+'-'+now().strftime('%H%M%S%f'); backup=CURATED+'-backup-'+run+'-'+now().strftime('%H%M%S%f')
    valid.write.mode('overwrite').partitionBy('year','month').parquet(HDFS+stage)
    client.makedirs(LAKE+'/curated')
    if client.status(CURATED,strict=False): client.rename(CURATED,backup)
    try: client.rename(stage,CURATED)
    except Exception:
        if client.status(backup,strict=False): client.rename(backup,CURATED)
        raise
    raw_bytes=client.content(RAW)['length']; pq_bytes=client.content(CURATED)['length']
    write_json(EVID/f'05_parquet_{run}.json',{'raw_jsonl_bytes':raw_bytes,'parquet_bytes':pq_bytes,'ratio_raw_parquet':raw_bytes/pq_bytes if pq_bytes else None,'filas_curadas':n_valid,'particiones':['year','month'],'nota':'Comparación de almacenamiento; incluye diferencias de columnas y deduplicación, no solo compresión.'})
    spark.stop()

if __name__=='__main__': main()
