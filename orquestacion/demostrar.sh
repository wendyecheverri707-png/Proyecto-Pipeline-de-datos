#!/usr/bin/env bash
# Tres experimentos: nueva consulta, reinicio con checkpoint y replay explícito.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p evidencias
export CUTOFF_DATE=${CUTOFF_DATE:-2026-11-24}
bash orquestacion/pipeline.sh
cp data/servicio/kpi_general.csv data/antes.csv
bash orquestacion/pipeline.sh
cp data/servicio/kpi_general.csv data/despues.csv
docker compose run --rm -T spark python3 -m tests.verificar_evidencias
docker compose run --rm -T spark python3 -m orquestacion.replay
docker compose run --rm -T spark python3 -m streaming.kafka_io publicar data/replay_manifest.json
bash orquestacion/pipeline.sh
cp data/servicio/kpi_general.csv data/tras_replay.csv
docker compose run --rm -T spark python3 -m tests.verificar_replay
