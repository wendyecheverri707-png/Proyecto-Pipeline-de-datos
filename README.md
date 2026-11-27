# Radar SECOP II: Observatorio de Contratación Pública de Colombia

Proyecto final de Gestión de Datos Masivos G002, Institución Universitaria Pascual Bravo, 2026-2.

## Participantes
Santiago Vargas,
Samuel Rendon,
Wendy Echeverri

## Pregunta y fuente

¿Dónde se concentra el valor contractual de esta cohorte y qué tan completa es la ubicación de las entidades? Usuarios: ciudadanía y analistas. API oficial: https://www.datos.gov.co/resource/jbjy-vk9h.json . Metadatos: https://www.datos.gov.co/api/views/jbjy-vk9h.json . Referencia metodológica: https://github.com/aleixopirez/indicadores-colombia .

Cohorte de firmas [2026-11-01, 2026-11-24): 45.597 contratos únicos en la extracción auditada. Total 6.327.184.193.899,17 COP y promedio 138.763.168,50 COP. Bogotá concentra 38,98% del valor. Cobertura geográfica 97,86%; 977 contratos sin ubicación permanecen incluidos. El departamento corresponde a la entidad, no necesariamente a la ejecución. Montos nominales contractuales, no pagos. Un mes no permite inferir tendencia histórica, causas ni corrupción.

## Arquitectura Lambda

```mermaid
flowchart TD
 A[API SECOP II] --> B[Python: paginación y reintentos]
 B --> C[RAW: sobre JSONL, payload intacto y manifiesto]
 C --> D[Kafka: tres particiones y key contractual]
 D --> E[Consumidor con grupo: lotes HDFS RAW]
 E --> F[MapReduce Python y cálculo equivalente en Spark]
 F --> G[PySpark: tipos, versiones, calidad y cuarentena]
 G --> H[Curada: Parquet por año y mes]
 H --> I[Servicio: PostgreSQL con KPI precalculados]
 D --> J[Structured Streaming: dedup, watermark y checkpoint]
 J --> K[Eventos únicos y ventanas de cinco minutos]
 K --> I
 I --> L[Streamlit y Plotly HTML]
```

Batch consolida contratos y valores; streaming describe versiones observadas durante la ingesta. batch_runs relaciona lotes consolidados. Nunca se suman eventos streaming a contratos batch. id_registro=id_contrato; event_id=SHA-256 del payload canónico. La key Kafka no evita reenvíos entre sesiones. Se elige la actualización válida de fuente, después ingesta y huella; solo 1.064 contratos informan actualización. El watermark de streaming es diez minutos y los checkpoints conservan estado y offsets. availableNow procesa lo disponible y termina, sin monitor continuo de API.

## Abrir los resultados entregados

Sin Docker ni Internet: abrir `visualizacion/semaforo/dashboard.html`. Es el radar actualizado con cuatro gráficos interactivos, fuente, período y reglas. Los CSV de servicio están en `data/variantes/semaforo/servicio/`. Se conserva también la versión original en `visualizacion/dashboard.html`.

Para abrir la app con PostgreSQL desde esta copia:

```bash
cp .env.example .env
make build
make radar
```

Radar: http://localhost:8502 . PostgreSQL inicializa una base nueva con el esquema y los indicadores reales incluidos en `postgres/02_servicio_snapshot.sql`. Esa carga de agregados permite consultar el tablero y no representa una nueva ejecución de Kafka/HDFS/Spark. Compose utiliza el nombre independiente `observatorio-secop-entrega`; no conectar los volúmenes del proyecto de trabajo. Se necesitan puertos locales libres (8502, 5433 y los de cada servicio iniciado).

## Ejecutar el procesamiento completo desde la API

Requisitos: Docker Desktop, Docker Compose, acceso a Internet y recursos suficientes para Hadoop y Spark (aproximadamente 8 GB disponibles para Docker). Versiones: Kafka 4.1.2, Hadoop 3.4.1, Spark 4.0.2, PostgreSQL 17, Hive 4.0.1 y Airflow 3.3.2. Dependencias Python en requirements.txt.

```bash
# Entorno de procesamiento nuevo, independiente del modo de consulta de resultados.
export COMPOSE_PROJECT_NAME=observatorio-secop-procesamiento
export SERVICIO_SNAPSHOT_SQL=./postgres/02_servicio_vacio.sql
make build
make up
make pipeline
make radar-pipeline
make radar
```

El modo de procesamiento omite la precarga histórica y usa otros volúmenes. Así no mezcla agregados entregados con mensajes nuevos ni requiere borrar estados existentes. Mantener esas variables durante toda esa ejecución; no cambiar la precarga en un volumen ya inicializado.

La primera ejecución consulta la API y produce RAW completo local; después el radar reutiliza ese snapshot con tópico/grupo, rutas HDFS, SQLite, checkpoints y esquema SQL separados. La muestra de diez registros no sustituye ese RAW. La API es mutable: una consulta nueva puede producir cifras diferentes de las evidencias históricas. CUTOFF_DATE fija el corte exclusivo, no congela retrospectivamente la fuente. El corte incremental confirmado usa solapamiento de dos días y huellas; no captura borrados ni cambios anteriores al solapamiento. La confirmación ocurre al finalizar las fases obligatorias. No se promete transacción distribuida entre todos los sistemas.

Para experimentos deliberados: `make demo` (API original) o `make radar-demo` (snapshot del radar). Distinguen segunda ejecución, replay y reinicio; añaden mensajes RAW durante el replay. No borrar volúmenes, checkpoints o SQLite para obtener los conteos. `make down` detiene sin eliminar volúmenes.

## Calidad, decisiones y evidencias

JSONL conserva el payload completo local. Curada normaliza espacios y mayúsculas, tipa fechas y dinero, mantiene una versión por contrato y envía inválidos a cuarentena con motivo. Parquet se particiona por año/mes de firma para consultas temporales. Su menor tamaño incluye proyección, deduplicación y compresión.

Siete controles: RAW y curada no vacíos, claves no nulas, IDs únicos, valores no negativos, reconciliación de procesados/descartados/versiones y equivalencia MapReduce/Spark. Ante fallo crítico se detiene el pipeline antes de publicar y confirmar watermark. La prueba de replay produjo 91.194 mensajes RAW, 45.597 contratos curados, 45.597 duplicados reconocidos por streaming y cero descartes por tardanza. El reinicio leyó cero filas nuevas. Las 34 filas de streaming son agrupaciones de ventana/lote/departamento, no 34 intervalos distintos.

| Etapa | Evidencias en evidencias/ y evidencias/variantes/semaforo/ |
|---|---|
| Fuente e ingesta | 01_fuente.json, 02_ingesta_*.json y 02_integridad_*.json |
| Kafka | 03_topico.txt, 03_grupo.txt, productor y consumidor por lote |
| HDFS / MapReduce | 04_hdfs_ls.txt, 04_mapreduce.log, 04_equivalencia_*.json |
| Curada y calidad | 05_parquet_*.json, 06_calidad_*.json |
| Idempotencia y replay | 06_07_idempotencia_reinicio.json, 06_07_republicacion.json |
| Streaming | 07_streaming_*.json |
| Servicio y tablero | 08_postgres_validacion.json, 08_radar_validacion.json, 08_rediseno_validacion.log |
| Opcionales | 09_hive_validacion.json, 09_airflow_validacion.json |

La consulta MapReduce/Spark compara todos los grupos antes de deduplicar y falla ante diferencias. La key del productor no se presenta como garantía de deduplicación. La relectura del snapshot del radar no se confunde con nueva consulta API. Las evidencias conservan también incidencias corregidas. Pruebas locales: `make test`; integración Spark: `docker compose run --rm -T spark /opt/spark/bin/spark-submit --master 'local[2]' tests/test_spark_transform.py`. Pruebas unitarias usan fixtures; las evidencias académicas provienen de datos reales.

## Opcionales y presentación de cifras

Hive: `make hive`; luego ejecutar `hive/semaforo.sql` con beeline. Tabla externa sobre Parquet; quince resultados contrastados con PostgreSQL. Airflow: construir con `docker compose --profile airflow build airflow` y ejecutar `docker compose --profile airflow run --rm -T airflow bash -c 'python /opt/airflow/crear_bd.py && airflow db migrate && airflow dags test secop_semaforo'`. Tres tareas reales, dependencias y dos reintentos configurados; no se acredita scheduler diario.

Semáforos: participación del valor alta desde 10%, media desde 5% y baja por debajo; gris sin ubicación o total cero. Cobertura alta desde 99%, media desde 95% y baja por debajo. Reglas editoriales precalculadas, no criterios oficiales de fraude o desempeño. Se incluyen todos los estados contractuales. La foto histórica de Bogotá es contexto de 2009; atribución y licencia en el tablero y `variantes/semaforo/assets/ATTRIBUTION.txt`. La validación visual en navegador quedó pendiente por indisponibilidad del host; AppTest e interacción sí fueron comprobados.

## Contenido de la entrega

Código, Compose, Dockerfiles, requisitos, SQL, pruebas, evidencias reales, agregados CSV y tablero HTML autónomo. `datos/muestra_minimizada.jsonl` contiene diez contratos con campos contractuales mínimos, identificado como proyección, no payload RAW íntegro; `datos/manifiesto_original.json` conserva procedencia. No contiene RAW completo, datos personales innecesarios, secretos, entornos virtuales, .git, checkpoints, estados SQLite ni material de exposición.
