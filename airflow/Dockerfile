# Versión del ejemplo docente; CLI Docker solo dentro de esta imagen opcional.
FROM docker:28-cli AS dockercli
FROM apache/airflow:3.3.2-python3.12
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
COPY --chown=airflow:root crear_bd.py ejecutar.sh /opt/airflow/
