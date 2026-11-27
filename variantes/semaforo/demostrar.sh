#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
run() { docker compose run --rm -T -e SECOP_VARIANT=semaforo spark "$@"; }
bash variantes/semaforo/pipeline.sh
cp data/variantes/semaforo/servicio/kpi_general.csv data/variantes/semaforo/antes.csv
bash variantes/semaforo/pipeline.sh
cp data/variantes/semaforo/servicio/kpi_general.csv data/variantes/semaforo/despues.csv
run python3 -m tests.verificar_evidencias
run python3 -m orquestacion.replay
run python3 -m streaming.kafka_io publicar data/variantes/semaforo/replay_manifest.json
bash variantes/semaforo/pipeline.sh
cp data/variantes/semaforo/servicio/kpi_general.csv data/variantes/semaforo/tras_replay.csv
run python3 -m tests.verificar_replay
run python3 -m tests.verificar_servicio
run python3 -m variantes.semaforo.verificar
