"""HTML autónomo construido desde PostgreSQL, sin depender de Streamlit al abrirlo."""
import html
import pandas as pd
import plotly.express as px
from comun import *

def load(cur,sql):
    cur.execute(sql); return pd.DataFrame(cur.fetchall(),columns=[x.name for x in cur.description])

def main():
    with pg() as conn, conn.cursor() as cur:
        g=load(cur,'SELECT * FROM kpi_general').iloc[0]
        leader=html.escape(str(load(cur,'SELECT departamento FROM kpi_departamento ORDER BY valor_total DESC LIMIT 1').iloc[0,0]))
        fast=load(cur,'''SELECT s.inicio,s.fin,s.departamento,s.eventos,
            CASE WHEN b.run_id IS NULL THEN 'PROVISIONAL' ELSE 'CONSOLIDADO' END estado
            FROM streaming_windows s LEFT JOIN batch_runs b USING(run_id)
            ORDER BY s.inicio DESC,s.departamento LIMIT 100''')
        specs=[('kpi_departamento','departamento','valor_total','Valor por departamento','bar','ORDER BY valor_total DESC LIMIT 15'),
               ('kpi_mensual','mes','contratos','Evolución mensual','line','ORDER BY mes'),
               ('kpi_modalidad','modalidad','contratos','Contratos por modalidad','pie','ORDER BY contratos DESC'),
               ('kpi_entidad','entidad','valor_total','Valor por entidad','bar','ORDER BY valor_total DESC LIMIT 10')]
        charts=[]
        for i,(table,x,y,title,kind,order) in enumerate(specs):
            df=load(cur,f'SELECT * FROM {table} {order}'); df[y]=pd.to_numeric(df[y])
            fig=px.pie(df,names=x,values=y,title=title,hole=.45) if kind=='pie' else getattr(px,kind)(df,x=x,y=y,title=title)
            charts.append(fig.to_html(full_html=False,include_plotlyjs=True if i==0 else False))
    path=Path('visualizacion/dashboard.html')
    path.write_text(f'''<!doctype html><html lang="es"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Observatorio SECOP II</title><style>body{{font-family:system-ui;margin:2rem auto;max-width:1200px;padding:0 1rem;background:#f3f6fa;color:#16344a}}main{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,490px),1fr));gap:1rem}}main>div{{background:white;border-radius:12px;padding:6px}}h1{{line-height:1.1}}.kpi{{font-size:1.3rem;background:white;padding:1rem;border-radius:12px}}</style><h1>¿Cómo se distribuye la contratación pública en Colombia?</h1><h2>{leader} lidera el valor contractual de la cohorte</h2><p>SECOP II · Firma desde {g.inicio_cohorte} · corte exclusivo {g.fecha_corte} · <a href="{API}">Fuente oficial</a></p><p class="kpi">{g.contratos:,} contratos · Valor contractual: $ {g.valor_total:,.2f} COP · Promedio: $ {g.valor_promedio:,.2f} COP · {g.departamentos} categorías geográficas</p><p>Cohorte seleccionada; valores nominales de contratos, no pagos. La categoría NO DEFINIDO no es un departamento. Un solo mes no permite inferir tendencia histórica. Actualización de fuente incompleta; deduplicación según reglas documentadas. Extracción sin snapshot transaccional.</p><main>{''.join(charts)}</main><h2>Actividad de ingesta por ventana de 5 minutos</h2><p>Ventanas en UTC (Colombia UTC−5), por tiempo de ingesta. Eventos de versiones de contratos, no se suman a los contratos únicos. Hasta 100 ventanas recientes.</p>{fast.to_html(index=False,escape=True)}</html>''',encoding='utf-8')
    print('Exportado:',path)
if __name__=='__main__': main()
