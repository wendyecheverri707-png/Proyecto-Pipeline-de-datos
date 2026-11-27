#!/usr/bin/env bash
# Orquestación secuencial: no publicar si MR/calidad fallan. No ejecutar en paralelo.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data evidencias
# Bloqueo para impedir dos ejecuciones simultáneas, se libera incluso al fallar.
if [[ "${SECOP_LOCKED:-}" != 1 ]]; then exec python3 -m orquestacion.bloqueo "$0" "$@"; fi
run() { docker compose run --rm -T spark "$@"; }
spark() { run /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 2g "$@"; }
stream() { spark --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 --conf spark.jars.ivy=/root/.ivy2.5.2 streaming/ventanas.py; }
docker compose up -d --wait kafka namenode datanode postgres
# Esperar un DataNode vivo; NameNode puede estar saludable antes de su registro.
for i in $(seq 1 60); do
  if docker compose exec -T namenode hdfs dfsadmin -report > evidencias/01_hdfs_report.txt 2>evidencias/01_hdfs_report.err && grep -F 'Live datanodes (1)' evidencias/01_hdfs_report.txt; then break; fi
  if [[ "$i" == 60 ]]; then echo 'DataNode no disponible'; exit 1; fi
  sleep 2
done
echo 'Infraestructura verificada; iniciando ingesta'
run python3 -m ingesta.extraer
run python3 -m tests.verificar_raw
run python3 -m streaming.kafka_io crear
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic secop.contracts.raw > evidencias/03_topico.txt
run python3 -m streaming.kafka_io publicar
run python3 -m streaming.kafka_io consumir
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group secop-hdfs-consumer > evidencias/03_grupo.txt
docker compose exec -T namenode bash /proyecto/mapreduce/ejecutar.sh 2>&1 | tee evidencias/04_mapreduce.log
spark procesamiento/curar.py
# Primero procesa speed; si falla, no se publica la versión final ni watermark.
stream
spark procesamiento/servir.py
run python3 -m visualizacion.exportar
run python3 -m ingesta.extraer commit
echo 'Pipeline finalizado; consulte evidencias/ y visualizacion/dashboard.html'
