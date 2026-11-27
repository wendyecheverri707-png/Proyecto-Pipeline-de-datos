"""Conciliación independiente de las tablas PostgreSQL ya publicadas."""
from decimal import Decimal
from comun import *

def main():
    checks={}; dims={}
    with pg() as conn, conn.cursor() as cur:
        cur.execute('SELECT contratos,valor_total,valor_promedio,inicio_cohorte,fecha_corte,run_id FROM kpi_general WHERE id=1')
        n,value,avg,start,cut,run=cur.fetchone()
        checks['general_positivo']=n>0 and value>=0
        checks['promedio_correcto']=abs(avg-value/Decimal(n))<=Decimal('0.01')
        checks['cohorte_coherente']=start<cut
        for table in ['kpi_departamento','kpi_entidad','kpi_modalidad','kpi_mensual']:
            cur.execute(f'SELECT count(*),sum(contratos),sum(valor_total) FROM {table}')
            rows,count,total=cur.fetchone()
            dims[table]={'filas':rows,'contratos':int(count),'valor_total':str(total)}
            checks[table]=count==n and total==value and rows>0
        cur.execute("SELECT count(*),coalesce(sum(eventos),0),count(*) FILTER(WHERE fin-inicio <> interval '5 minutes' OR eventos<0) FROM streaming_windows")
        windows,events,bad=cur.fetchone()
        checks['stream_ventanas_validas']=windows>0 and bad==0
        cur.execute('SELECT count(*) FROM streaming_windows s LEFT JOIN batch_runs b USING(run_id) WHERE b.run_id IS NULL')
        provisional=cur.fetchone()[0]
        checks['stream_consolidado']=provisional==0
        cur.execute('SELECT departamento,contratos,valor_total FROM kpi_departamento ORDER BY valor_total DESC LIMIT 1')
        leader=cur.fetchone()
    result={'run_id':run,'contratos':n,'valor_total':str(value),'valor_promedio':str(avg),
        'inicio':str(start),'corte_exclusivo':str(cut),'dimensiones':dims,
        'streaming':{'filas':windows,'eventos':int(events),'provisionales':provisional},
        'departamento_lider':{'departamento':leader[0],'contratos':leader[1],'valor_total':str(leader[2])},
        'validaciones':checks,'pass':all(checks.values())}
    write_json(EVID/'08_postgres_validacion.json',result)
    print(canonical(result))
    if not result['pass']: raise RuntimeError('Servicio no concilia')
if __name__=='__main__': main()
