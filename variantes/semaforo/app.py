"""Radar SECOP II: lectura editorial de indicadores PostgreSQL precalculados."""
import streamlit as st
from variantes.semaforo.presentacion import *

st.set_page_config(page_title='Radar SECOP II',layout='wide',initial_sidebar_state='collapsed')
st.markdown('<style>'+CSS+'</style>',unsafe_allow_html=True)
try:
    data=cargar();g=data['general'].iloc[0];q=data['resumen'].iloc[0]
    leader=data['dimensiones'].query("dimension=='departamento'").iloc[0]
    st.markdown(apertura(g,leader),unsafe_allow_html=True)
    with st.container(key='kpi_band'):
        a,b,c,d=st.columns(4)
        a.metric('Contratos únicos',numero(g.contratos),help='Un registro por contrato, después de elegir la versión válida más reciente.')
        b.metric('Valor contractual (COP)',cop_corto(g.valor_total),help=cop(g.valor_total))
        c.metric('Valor promedio (COP)',cop_corto(g.valor_promedio),help=cop(g.valor_promedio))
        d.metric('Departamento informado',porcentaje(q.cobertura_geografica_pct),help=f'{numero(q.contratos_sin_ubicacion)} contratos sin ubicación definida, incluidos en el total.')
    st.markdown(f'<div class="exact-values">Total {cop(g.valor_total)} / Promedio {cop(g.valor_promedio)}</div>',unsafe_allow_html=True)
    st.markdown('<section class="chapter" id="territorio"><div class="mono">01 / Distribución y tiempo</div><h2>El territorio detrás de cada cifra.</h2><p>Participación sobre el valor de toda la cohorte. La ubicación corresponde a la entidad contratante, no necesariamente al lugar de ejecución.</p></section>'+leyenda(),unsafe_allow_html=True)
    territory,daily=st.columns([1.1,1],gap='large')
    with daily,st.container(key='daily_panel'):
        st.markdown(encabezado_grafico(1),unsafe_allow_html=True)
        metric=st.radio('Medida de la serie diaria',['Contratos','Valor contractual (COP)'],horizontal=True)
        figs=figuras(data,'contratos' if metric=='Contratos' else 'valor_total')
        st.plotly_chart(figs[1],use_container_width=True,theme=None,config=CONFIG)
    with territory,st.container(key='territory_panel'):
        st.markdown(encabezado_grafico(0),unsafe_allow_html=True)
        st.plotly_chart(figs[0],use_container_width=True,theme=None,config=CONFIG)
    st.markdown(nota_calidad(q),unsafe_allow_html=True)
    st.markdown('<section class="chapter" id="modalidades"><div class="mono">02 / La composición de la contratación</div><h2>Modalidades y entidades.</h2><p>Dos lecturas del mismo valor contractual. Los porcentajes y niveles provienen de las tablas de servicio.</p></section>',unsafe_allow_html=True)
    modality,entity=st.columns(2,gap='large')
    for container,index,key in [(modality,2,'modality_panel'),(entity,3,'entity_panel')]:
        with container,st.container(key=key):
            st.markdown(encabezado_grafico(index),unsafe_allow_html=True)
            st.plotly_chart(figs[index],use_container_width=True,theme=None,config=CONFIG)
    st.markdown('<section class="chapter" id="datos"><div class="mono">03 / Consulta y trazabilidad</div><h2>Los datos, a la vista.</h2><p>Consulte los indicadores territoriales y la actividad de ingesta. El corte y los denominadores permanecen iguales en todas las visualizaciones.</p></section>',unsafe_allow_html=True)
    territorial,streaming=st.tabs(['Detalle territorial','Actividad de ingesta'])
    territory_data=data['dimensiones'].query("dimension=='departamento'")[['etiqueta','contratos','valor_total','participacion_pct','nivel']].rename(columns={'etiqueta':'Departamento','contratos':'Contratos','valor_total':'Valor contractual (COP)','participacion_pct':'Participación (%)','nivel':'Concentración'})
    with territorial:
        st.dataframe(territory_data,width='stretch',hide_index=True)
        st.download_button('DESCARGAR INDICADORES CSV ↓',territory_data.to_csv(index=False).encode('utf-8-sig'),file_name='radar_secop_indicadores_territoriales.csv',mime='text/csv')
    with streaming:
        st.caption('Replay del snapshot: ventanas de cinco minutos por fecha de ingesta original, en UTC (Colombia UTC−5). No es monitoreo en vivo. Estas filas agrupan ventana, lote y departamento. Los eventos/versiones de payload no se suman al conteo ni al valor batch. CONSOLIDADO identifica lote incluido por batch.')
        st.dataframe(data['streaming'].rename(columns={'inicio':'Inicio (UTC)','fin':'Fin (UTC)','departamento':'Departamento','eventos':'Eventos únicos','estado':'Estado batch'}),width='stretch',hide_index=True)
    with st.expander('Cómo leer las cifras y los semáforos'):
        st.markdown('**Concentración del valor**');st.write(REGLAS);st.write(AVISO)
        st.markdown('**Cobertura geográfica**');st.write('Verde ≥99% · Ámbar 95%–<99% · Rojo <95%. Regla editorial de completitud, distinta de la concentración y de los controles críticos.')
        st.write(f'Controles críticos del lote: {q.calidad_critica}. Actualización de fuente disponible en {numero(q.con_actualizacion)} contratos ({porcentaje(q.cobertura_actualizacion_pct)}). Es un campo opcional: su ausencia no implica invalidez contractual.')
        st.write(LIMITES+' La serie diaria describe este período, no una tendencia histórica nacional. Misma fuente que la entrega original; no constituye un dataset distinto para Classroom.')
    st.markdown(cierre(g),unsafe_allow_html=True)
except Exception as exc:
    st.error(f'Radar aún no disponible: {exc}')
