"""Acreditar el DagRun real mediante su base de metadatos y los indicadores finales."""
import csv
import psycopg2
from comun import *

def main():
    dag_id='secop_semaforo' if VARIANT else 'secop_pipeline'
    with psycopg2.connect(dbname='airflow_secop') as conn, conn.cursor() as cur:
        cur.execute("SELECT run_id,state,start_date,end_date FROM dag_run WHERE dag_id=%s ORDER BY start_date DESC LIMIT 1",(dag_id,))
        rid,state,start,end=cur.fetchone()
        cur.execute("SELECT task_id,state,try_number,max_tries,start_date,end_date FROM task_instance WHERE dag_id=%s AND run_id=%s ORDER BY start_date",(dag_id,rid))
        tasks=[dict(zip(['task_id','estado','intento','reintentos_max','inicio','fin'],r)) for r in cur.fetchall()]
        cur.execute("SELECT state,count(*) FROM dag_run WHERE dag_id=%s GROUP BY state",(dag_id,))
        history=dict(cur.fetchall())
    with pg() as conn,conn.cursor() as cur:
        cur.execute('SELECT contratos,valor_total,valor_promedio,departamentos,fecha_corte,inicio_cohorte,run_id FROM kpi_general WHERE id=1')
        current=dict(zip(['contratos','valor_total','valor_promedio','departamentos','fecha_corte','inicio_cohorte','run_id'],cur.fetchone()))
    with (DATA/'tras_replay.csv').open() as f: before=next(csv.DictReader(f))
    stream=read_json(sorted(EVID.glob(f"07_streaming_{current['run_id']}_*.json"))[-1])
    by_name={t['task_id']:t for t in tasks}
    names=['pipeline_completo','validar_servicio','validar_tablero']
    order=all(by_name[a]['fin'] and by_name[b]['inicio'] and by_name[a]['fin']<=by_name[b]['inicio'] for a,b in zip(names,names[1:])) if set(names)<=by_name.keys() else False
    checks={'dag_success':state=='success','tres_tareas_success':len(tasks)==3 and all(t['estado']=='success' for t in tasks),
        'dependencias_en_orden':bool(order),'reintentos_configurados':all(t['reintentos_max']>=2 for t in tasks),
        'indicadores_persisten':all(str(current[k])==before[k] for k in before if k not in ['id','run_id']),
        'checkpoint_sin_reprocesar':stream['kafka_dedup']['input_rows']==0 and stream['ventanas']['input_rows']==0,
        'speed_estable':stream['antes']['eventos']==stream['despues']['eventos']}
    result={'modo':'airflow dags test: tareas reales Docker, sin scheduler de producción',
        'dag_run_id':rid,'estado':state,'inicio':start,'fin':end,'tareas':tasks,
        'historial_conservado':history,'core_run_id':current['run_id'],'validaciones':checks,'pass':all(checks.values())}
    write_json(EVID/'09_airflow_validacion.json',result)
    print(json.dumps(result,ensure_ascii=False,default=str))
    if not result['pass']: raise RuntimeError('Airflow o persistencia no validados')
if __name__=='__main__': main()
