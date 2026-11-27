"""Validación independiente de namespace, reglas SQL, conciliación y dashboard real."""
from decimal import Decimal
from collections import Counter
import csv
from streamlit.testing.v1 import AppTest
from comun import *
from variantes.semaforo.presentacion import cargar,figuras,COLORES

def main():
    if VARIANT!='semaforo': raise RuntimeError('Exige variante aislada')
    data=cargar();g=data['general'].iloc[0];q=data['resumen'].iloc[0];d=data['dimensiones']
    checks={'contratos_originales':int(g.contratos)==45597,'valor_original':g.valor_total==Decimal('6327184193899.17'),
       'diario_concilia':int(data['diario'].contratos.sum())==int(g.contratos) and sum(data['diario'].valor_total)==g.valor_total,
       'cohorte_diaria':all(g.inicio_cohorte<=day<g.fecha_corte for day in data['diario'].dia),
       'cobertura_concilia':q.cobertura_geografica_pct==round(Decimal(100)*(int(g.contratos)-int(q.contratos_sin_ubicacion))/int(g.contratos),2)}
    for dimension in ['departamento','modalidad','entidad']:
        subset=d[d.dimension==dimension]
        checks['conciliacion_'+dimension]=int(subset.contratos.sum())==int(g.contratos) and sum(subset.valor_total)==g.valor_total
        for row in subset.itertuples():
            expected_pct=round(Decimal(100)*row.valor_total/g.valor_total,2) if g.valor_total else None
            expected='SIN DATO' if expected_pct is None or (dimension=='departamento' and row.etiqueta in ['NO DEFINIDO','SIN_INFORMACION']) else 'ALTA' if expected_pct>=10 else 'MEDIA' if expected_pct>=5 else 'BAJA'
            if row.participacion_pct!=expected_pct or row.nivel!=expected: raise RuntimeError('Semáforo no corresponde al valor publicado')
    checks['reglas_semaforo']=True
    app=AppTest.from_file('variantes/semaforo/app.py').run(timeout=60)
    checks.update(sin_excepciones=len(app.exception)==0,sin_errores=len(app.error)==0,tarjetas=len(app.metric)>=4,graficos=len(app.get('plotly_chart'))>=4,streaming_visible=len(app.dataframe)>=2)
    app.radio[0].set_value('Valor contractual (COP)').run(timeout=60)
    checks['interaccion_diaria']=not app.exception and not app.error and len(app.get('plotly_chart'))==4
    markup=Path('visualizacion/semaforo/dashboard.html').read_text()
    checks.update(html_autonomo='<script src=' not in markup,html_cuatro_graficos=markup.count('class="plotly-graph-div"')==4,leyenda_explicita='no umbrales oficiales' in markup and '≥10%' in markup)
    traces=[trace for f in figuras(data) for trace in f.data if trace.type=='bar']
    checks['colores_corresponden']=all(trace.marker.color==COLORES[trace.name] for trace in traces)
    with pg() as conn,conn.cursor() as cur:
        cases=[(Decimal('4.99'),False,'BAJA'),(Decimal('5'),False,'MEDIA'),(Decimal('9.99'),False,'MEDIA'),
               (Decimal('10'),False,'ALTA'),(Decimal('100'),False,'ALTA'),(None,False,'SIN DATO'),(Decimal('99'),True,'SIN DATO')]
        for pct,missing,expected in cases:
            cur.execute('SELECT nivel_concentracion(%s,%s)',(pct,missing))
            if cur.fetchone()[0]!=expected: raise RuntimeError('Límite SQL de concentración incorrecto')
        for pct,expected in [(Decimal('94.99'),'BAJA'),(Decimal('95'),'MEDIA'),(Decimal('98.99'),'MEDIA'),(Decimal('99'),'ALTA')]:
            cur.execute('SELECT nivel_cobertura(%s)',(pct,))
            if cur.fetchone()[0]!=expected: raise RuntimeError('Límite SQL de cobertura incorrecto')
        checks['limites_sql']=True
        cur.execute('SELECT contratos,valor_total FROM public.kpi_general WHERE id=1');base=cur.fetchone()
        checks['original_intacto']=base==(int(g.contratos),g.valor_total)
        cur.execute('SELECT id,contratos,valor_total,valor_promedio,departamentos,fecha_corte,inicio_cohorte FROM kpi_general');variant_general=cur.fetchone()
        cur.execute('SELECT id,contratos,valor_total,valor_promedio,departamentos,fecha_corte,inicio_cohorte FROM public.kpi_general')
        checks['general_identico_sin_metadato_lote']=variant_general==cur.fetchone()
        from psycopg2 import sql
        for table in ['kpi_general','kpi_departamento','kpi_mensual','kpi_entidad','kpi_modalidad','batch_runs','streaming_windows','stream_batches']:
            with Path('data/servicio',table+'.csv').open() as f:
                reader=csv.reader(f);next(reader);saved=Counter(tuple(row) for row in reader)
            cur.execute(sql.SQL('SELECT * FROM public.{}').format(sql.Identifier(table)))
            current=Counter(tuple('' if v is None else str(v) for v in row) for row in cur.fetchall())
            checks['original_preservado_'+table]=current==saved
            if table in ['kpi_departamento','kpi_mensual','kpi_entidad','kpi_modalidad']:
                cur.execute(sql.SQL('SELECT * FROM {}').format(sql.Identifier(table)))
                variant_rows=Counter(tuple('' if v is None else str(v) for v in row) for row in cur.fetchall())
                checks['variante_identica_'+table]=variant_rows==saved
    result={'namespace':VARIANT,'run_id':g.run_id,'schema':PG_SCHEMA,'topic':TOPIC,'raw':RAW,'checkpoint':CHECKPOINT,
        'contratos':int(g.contratos),'valor_total':str(g.valor_total),'cobertura_geografica_pct':str(q.cobertura_geografica_pct),
        'puntos_diarios':len(data['diario']),'graficos':len(app.get('plotly_chart')),'validaciones':checks,'pass':all(checks.values())}
    write_json(EVID/'08_radar_validacion.json',result);print(canonical(result))
    if not result['pass']: raise RuntimeError('Radar no validado')
if __name__=='__main__': main()
