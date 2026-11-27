"""Publicación transaccional de semáforos descriptivos ya calculados en PostgreSQL."""
from psycopg2 import sql
from comun import *

def preparar():
    if VARIANT!='semaforo': raise RuntimeError('Esquema aislado obligatorio')
    with pg() as conn,conn.cursor() as cur:
        cur.execute(sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(sql.Identifier(PG_SCHEMA)))
        cur.execute(Path('postgres/schema.sql').read_text())
        cur.execute('''CREATE TABLE IF NOT EXISTS kpi_diario(dia date PRIMARY KEY,contratos bigint NOT NULL,valor_total numeric(38,2) NOT NULL);
          CREATE TABLE IF NOT EXISTS semaforo_dimension(dimension text NOT NULL,etiqueta text NOT NULL,contratos bigint NOT NULL,
             valor_total numeric(38,2) NOT NULL,participacion_pct numeric(12,2),nivel text NOT NULL,PRIMARY KEY(dimension,etiqueta));
          CREATE TABLE IF NOT EXISTS semaforo_resumen(id integer PRIMARY KEY CHECK(id=1),contratos_sin_ubicacion bigint NOT NULL,
             cobertura_geografica_pct numeric(12,2) NOT NULL,nivel_cobertura text NOT NULL,con_actualizacion bigint NOT NULL,
             cobertura_actualizacion_pct numeric(12,2) NOT NULL,calidad_critica text NOT NULL,run_id text NOT NULL);''')
        cur.execute('''CREATE OR REPLACE FUNCTION nivel_concentracion(pct numeric,sin_dato boolean) RETURNS text
          LANGUAGE SQL IMMUTABLE AS $$ SELECT CASE WHEN sin_dato OR pct IS NULL OR pct<0 OR pct>100 THEN 'SIN DATO'
            WHEN pct>=10 THEN 'ALTA' WHEN pct>=5 THEN 'MEDIA' ELSE 'BAJA' END $$;
          CREATE OR REPLACE FUNCTION nivel_cobertura(pct numeric) RETURNS text LANGUAGE SQL IMMUTABLE AS $$
            SELECT CASE WHEN pct IS NULL OR pct<0 OR pct>100 THEN 'SIN DATO'
              WHEN pct>=99 THEN 'ALTA' WHEN pct>=95 THEN 'MEDIA' ELSE 'BAJA' END $$;''')

def publicar():
    preparar()
    m=read_json(DATA/'pending.json'); q=read_json(EVID/f"06_calidad_{m['run_id']}.json")
    if q['estado']!='PASS': raise RuntimeError('No publicar semáforos si falla calidad')
    with pg() as conn,conn.cursor() as cur:
        cur.execute('DELETE FROM semaforo_dimension')
        for dimension,table,column in [('departamento','kpi_departamento','departamento'),('modalidad','kpi_modalidad','modalidad'),('entidad','kpi_entidad','entidad')]:
            cur.execute(sql.SQL('''INSERT INTO semaforo_dimension
              SELECT %s,etiqueta,contratos,valor_total,pct,
               nivel_concentracion(pct,%s='departamento' AND etiqueta IN ('NO DEFINIDO','SIN_INFORMACION'))
              FROM (SELECT {column} AS etiqueta,contratos,valor_total,
                round(100*valor_total/NULLIF((SELECT valor_total FROM kpi_general WHERE id=1),0),2) AS pct FROM {table}) s''')
              .format(column=sql.Identifier(column),table=sql.Identifier(table)),(dimension,dimension))
        cur.execute('''INSERT INTO semaforo_resumen
          SELECT 1,%s,coverage,nivel_cobertura(coverage),
            %s,round(100.0*%s/contratos,2),'PASS',%s
          FROM (SELECT contratos,round(100.0*(contratos-%s)/contratos,2) coverage FROM kpi_general WHERE id=1) g
          ON CONFLICT(id) DO UPDATE SET contratos_sin_ubicacion=EXCLUDED.contratos_sin_ubicacion,
            cobertura_geografica_pct=EXCLUDED.cobertura_geografica_pct,nivel_cobertura=EXCLUDED.nivel_cobertura,
            con_actualizacion=EXCLUDED.con_actualizacion,cobertura_actualizacion_pct=EXCLUDED.cobertura_actualizacion_pct,
            calidad_critica=EXCLUDED.calidad_critica,run_id=EXCLUDED.run_id''',
            (q['departamento_desconocido'],q['transformaciones']['actualizacion_fuente_presente'],
             q['transformaciones']['actualizacion_fuente_presente'],m['run_id'],q['departamento_desconocido']))
    import csv
    with pg() as conn,conn.cursor() as cur:
        for table in ['semaforo_dimension','semaforo_resumen']:
            cur.execute(sql.SQL('SELECT * FROM {} ORDER BY 1,2').format(sql.Identifier(table)))
            with (DATA/'servicio'/f'{table}.csv').open('w',newline='',encoding='utf-8') as f:
                w=csv.writer(f);w.writerow([c.name for c in cur.description]);w.writerows(cur.fetchall())
    write_json(EVID/f"08_semaforos_{m['run_id']}.json",{'reglas_concentracion_pct':{'ALTA':'>=10','MEDIA':'>=5 y <10','BAJA':'<5','SIN DATO':'ubicacion desconocida o total cero'},'reglas_cobertura_pct':{'ALTA':'>=99','MEDIA':'>=95 y <99','BAJA':'<95'},'caracter':'Bandas editoriales descriptivas; no umbrales oficiales ni juicio de corrupción','estado':'PUBLICADO'})

if __name__=='__main__':
    import sys
    {'preparar':preparar,'publicar':publicar}[sys.argv[1]]()
