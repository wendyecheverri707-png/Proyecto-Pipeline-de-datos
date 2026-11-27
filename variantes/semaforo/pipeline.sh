#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
export SECOP_VARIANT=semaforo
EVID=evidencias/variantes/semaforo
mkdir -p "$EVID" data/variantes/semaforo
if [[ "${SECOP_LOCKED:-}" != 1 ]]; then exec python3 -m orquestacion.bloqueo "$0" "$@"; fi
run() { docker compose run --rm -T -e SECOP_VARIANT=semaforo spark "$@"; }
spark() { run /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g "$@"; }
docker compose up -d --wait kafka namenode datanode postgres
run python3 -m variantes.semaforo.servicio preparar
run python3 -m variantes.semaforo.snapshot
run python3 -m tests.verificar_raw
run python3 -m streaming.kafka_io crear
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic secop.semaforo.contracts.raw > "$EVID/03_topico.txt"
run python3 -m streaming.kafka_io publicar
run python3 -m streaming.kafka_io consumir
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group secop-semaforo-hdfs > "$EVID/03_grupo.txt"
# Solo se evita trabajo batch si el consumidor demuestra cero mensajes nuevos y existe calidad previa.
batch_needed=$(run python3 -c "from comun import *; m=read_json(DATA/'pending.json'); c=read_json(EVID/f\"03_consumidor_{m['run_id']}.json\"); print('SI' if c['mensajes'] or not list(EVID.glob('06_calidad_*.json')) else 'NO')")
if [[ "$batch_needed" != SI && "$batch_needed" != NO ]]; then echo 'Decisión batch inválida'; exit 1; fi
if [[ "$batch_needed" == SI ]]; then
  docker compose exec -T -e SECOP_VARIANT=semaforo namenode bash /proyecto/mapreduce/ejecutar.sh 2>&1 | tee "$EVID/04_mapreduce.log"
  spark procesamiento/curar.py
else
  run python3 -m variantes.semaforo.sin_cambios
fi
spark --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 --conf spark.jars.ivy=/root/.ivy2.5.2 streaming/ventanas.py
spark procesamiento/servir.py
run python3 -m variantes.semaforo.servicio publicar
run python3 -m variantes.semaforo.exportar
run python3 -m ingesta.extraer commit
