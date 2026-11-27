#!/usr/bin/env bash
set -euo pipefail
cd /proyecto
case "${SECOP_VARIANT:-}" in
  '') LAKE=/datalake; LOCAL_DATA=data; LOCAL_EVID=evidencias ;;
  semaforo) LAKE=/datalake/variantes/semaforo; LOCAL_DATA=data/variantes/semaforo; LOCAL_EVID=evidencias/variantes/semaforo ;;
  *) echo 'Variante no soportada'; exit 1 ;;
esac
RAW=$LAKE/raw/datos.gov.co/jbjy-vk9h
OUT=$LAKE/mapreduce/departamentos-$(date -u +%Y%m%dT%H%M%S)-$$
hdfs dfs -mkdir -p "$LAKE/mapreduce"
mkdir -p "$LOCAL_DATA" "$LOCAL_EVID"
JAR=$(find "${HADOOP_HOME:-/opt/hadoop}" -name 'hadoop-streaming-*.jar' ! -name '*sources*' ! -name '*tests*' | head -n 1)
[[ -n "$JAR" ]]
hadoop jar "$JAR" \
  -D mapreduce.framework.name=local -D mapreduce.job.reduces=1 \
  -files /proyecto/mapreduce/mapper.py,/proyecto/mapreduce/reducer.py \
  -cmdenv PYTHONIOENCODING=utf-8 \
  -input "$RAW/fecha_ingesta=*/*.jsonl" -output "$OUT" \
  -mapper 'python3 mapper.py' -reducer 'python3 reducer.py'
hdfs dfs -cat "$OUT/part-*" > "$LOCAL_DATA/mapreduce.tsv"
hdfs dfs -ls -R "$LAKE" > "$LOCAL_EVID/04_hdfs_ls.txt"
