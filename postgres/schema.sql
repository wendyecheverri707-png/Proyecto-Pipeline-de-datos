CREATE TABLE IF NOT EXISTS kpi_general (
  id integer PRIMARY KEY CHECK (id=1), contratos bigint NOT NULL, valor_total numeric(38,2) NOT NULL,
  valor_promedio numeric(38,2), departamentos bigint, fecha_corte date NOT NULL, inicio_cohorte date NOT NULL, run_id text NOT NULL
);
CREATE TABLE IF NOT EXISTS kpi_departamento (departamento text PRIMARY KEY, contratos bigint NOT NULL, valor_total numeric(38,2) NOT NULL);
CREATE TABLE IF NOT EXISTS kpi_mensual (mes date PRIMARY KEY, contratos bigint NOT NULL, valor_total numeric(38,2) NOT NULL);
CREATE TABLE IF NOT EXISTS kpi_entidad (entidad text PRIMARY KEY, contratos bigint NOT NULL, valor_total numeric(38,2) NOT NULL);
CREATE TABLE IF NOT EXISTS kpi_modalidad (modalidad text PRIMARY KEY, contratos bigint NOT NULL, valor_total numeric(38,2) NOT NULL);
CREATE TABLE IF NOT EXISTS batch_runs (run_id text PRIMARY KEY, consolidado_en timestamptz NOT NULL DEFAULT now(), corte date NOT NULL, contratos bigint NOT NULL);
CREATE TABLE IF NOT EXISTS streaming_windows (
  inicio timestamptz NOT NULL, fin timestamptz NOT NULL, run_id text NOT NULL, departamento text NOT NULL,
  eventos bigint NOT NULL, PRIMARY KEY (inicio,fin,run_id,departamento)
);
CREATE TABLE IF NOT EXISTS stream_batches (batch_id bigint PRIMARY KEY, escrito_en timestamptz NOT NULL DEFAULT now());
