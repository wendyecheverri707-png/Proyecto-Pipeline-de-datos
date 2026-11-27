"""Tablero: solo consulta indicadores ya calculados en la zona de servicio."""
import pandas as pd
import plotly.express as px
import streamlit as st
from comun import pg

st.set_page_config(page_title='Observatorio SECOP II',page_icon='📊',layout='wide')
st.title('¿Cómo se distribuye la contratación pública en Colombia?')
st.caption('Observatorio SECOP II · Indicadores de la cohorte de contratos firmados')

def query(sql):
    with pg() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(),columns=[d.name for d in cur.description])

def cop(value): return '$ '+f'{value:,.0f}'.replace(',','.')+' COP'

def chart(df,x,y,title,kind='bar'):
    df=df.copy(); df[y]=pd.to_numeric(df[y])
    if kind=='line': fig=px.line(df,x=x,y=y,markers=True,title=title)
    elif kind=='pie': fig=px.pie(df,names=x,values=y,title=title,hole=.45)
    else: fig=px.bar(df,x=x,y=y,title=title,color_discrete_sequence=['#296b8a'])
    fig.update_layout(margin=dict(l=15,r=15,t=55,b=35),height=410)
    st.plotly_chart(fig,use_container_width=True)

try:
    general=query('SELECT * FROM kpi_general')
    if general.empty: st.info('Sin datos publicados. Ejecute bash orquestacion/pipeline.sh'); st.stop()
    g=general.iloc[0]
    leader=query('SELECT departamento FROM kpi_departamento ORDER BY valor_total DESC LIMIT 1').iloc[0,0]
    st.subheader(f'{leader} lidera el valor contractual de la cohorte')
    st.caption(f"Fuente: Colombia Compra Eficiente · datos.gov.co / jbjy-vk9h · firma desde {g.inicio_cohorte}; corte exclusivo {g.fecha_corte}.")
    st.caption('Valor contractual nominal, no equivale a pagos ni a ejecución presupuestal. Resultados de la cohorte, no de todo el histórico.')
    st.caption('La categoría NO DEFINIDO conserva contratos cuya entidad no tiene departamento definido en la fuente.')
    st.caption('La cohorte abarca un solo mes: el gráfico mensual no permite inferir una tendencia histórica. Actualizaciones de la fuente tienen cobertura incompleta; se conserva la última versión según las reglas documentadas.')
    a,b,c,d=st.columns(4)
    a.metric('Contratos',f'{g.contratos:,}'.replace(',','.')); b.metric('Valor contractual',cop(g.valor_total)); c.metric('Valor promedio',cop(g.valor_promedio)); d.metric('Categorías geográficas',str(g.departamentos))
    left,right=st.columns(2)
    with left: chart(query('SELECT * FROM kpi_departamento ORDER BY valor_total DESC LIMIT 15'),'departamento','valor_total','Top 15 departamentos por valor (COP)')
    with right: chart(query('SELECT * FROM kpi_mensual ORDER BY mes'),'mes','contratos','Evolución mensual por fecha de firma','line')
    left,right=st.columns(2)
    with left: chart(query('SELECT * FROM kpi_modalidad ORDER BY contratos DESC'),'modalidad','contratos','Contratos por modalidad','pie')
    with right: chart(query('SELECT * FROM kpi_entidad ORDER BY valor_total DESC LIMIT 10'),'entidad','valor_total','Top 10 entidades por valor (COP)')
    st.subheader('Capa rápida · eventos de ingesta')
    st.caption('Ventanas en UTC (Colombia: UTC−5), por tiempo de ingesta. No se suman a los contratos históricos: un contrato puede cambiar y emitir varios eventos.')
    fast=query('''SELECT s.inicio,s.fin,s.run_id,s.departamento,s.eventos,
        CASE WHEN b.run_id IS NULL THEN 'PROVISIONAL' ELSE 'CONSOLIDADO' END AS estado
        FROM streaming_windows s LEFT JOIN batch_runs b USING(run_id) ORDER BY s.inicio DESC,s.departamento LIMIT 500''')
    st.dataframe(fast,width='stretch')
    st.markdown('[Fuente oficial SECOP II](https://www.datos.gov.co/Estad-sticas-Nacionales/SECOP-II-Contratos-Electr-nicos/jbjy-vk9h)')
except Exception as e: st.error(f'No se pudo consultar el servicio: {e}')
