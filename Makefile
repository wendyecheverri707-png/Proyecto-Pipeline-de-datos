.PHONY: up build pipeline demo dashboard logs down test hive airflow radar radar-pipeline radar-demo
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
build:
	docker compose build namenode spark
up:
	docker compose up -d --wait kafka namenode datanode postgres
pipeline:
	bash orquestacion/pipeline.sh
demo:
	bash orquestacion/demostrar.sh
dashboard:
	docker compose --profile dashboard up -d dashboard
logs:
	docker compose logs -f kafka namenode datanode postgres
down:
	docker compose --profile dashboard --profile hive --profile semaforo down
test:
	$(PYTHON) -m unittest discover -s tests -v
hive:
	docker compose --profile hive up -d --build hiveserver2
	@echo 'Cuando HiveServer2 esté listo: docker compose exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000 -n hive -f /proyecto/hive/01_tablas.sql | tee evidencias/09_hive.txt'
airflow:
	docker compose --profile airflow build airflow
	docker compose --profile airflow run --rm -T airflow
radar:
	docker compose --profile semaforo up -d dashboard_semaforo
radar-pipeline:
	bash variantes/semaforo/pipeline.sh
radar-demo:
	bash variantes/semaforo/demostrar.sh
