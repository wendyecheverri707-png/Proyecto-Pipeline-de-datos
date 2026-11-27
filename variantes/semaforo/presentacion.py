"""Presentación compartida por Streamlit y HTML; consume solo servicio precalculado."""
import pandas as pd
import plotly.express as px
from comun import pg, PG_SCHEMA

COLORES={'ALTA':'#c53f50','MEDIA':'#b67808','BAJA':'#087f66','SIN DATO':'#718096'}
COBERTURA={'ALTA':'#087f66','MEDIA':'#b67808','BAJA':'#c53f50'}
from pathlib import Path
from functools import lru_cache
import base64
import html
from comun import API
CSS=Path(__file__).with_name('radar.css').read_text(encoding='utf-8')
REGLAS='Rojo · ALTA ≥10% | Ámbar · MEDIA 5%–<10% | Verde · BAJA <5% | Gris · ubicación desconocida o total cero.'
AVISO='Bandas editoriales de participación en el valor total, no umbrales oficiales ni señales de corrupción, irregularidad o buen/mal desempeño.'
LIMITES='Solo SECOP II y la cohorte indicada; incluye todos los estados contractuales. Valores nominales, no pagos. Departamento de la entidad, no necesariamente ejecución. La fuente no garantiza completitud reciente y tiene actualización opcional con cobertura incompleta.'

def cargar():
    if PG_SCHEMA!='secop_semaforo': raise RuntimeError('El radar exige esquema secop_semaforo')
    queries={'general':'SELECT * FROM kpi_general WHERE id=1',
       'resumen':'SELECT * FROM semaforo_resumen WHERE id=1',
       'dimensiones':'SELECT * FROM semaforo_dimension ORDER BY valor_total DESC,etiqueta',
       'diario':'SELECT * FROM kpi_diario ORDER BY dia',
       'streaming':'''SELECT s.inicio,s.fin,s.departamento,s.eventos,
          CASE WHEN b.run_id IS NULL THEN 'PROVISIONAL' ELSE 'CONSOLIDADO' END AS estado
          FROM streaming_windows s LEFT JOIN batch_runs b USING(run_id) ORDER BY s.inicio DESC,s.departamento LIMIT 100'''}
    result={}
    with pg() as conn,conn.cursor() as cur:
        for name,q in queries.items():
            cur.execute(q);result[name]=pd.DataFrame(cur.fetchall(),columns=[d.name for d in cur.description])
    if result['general'].empty or result['resumen'].empty: raise RuntimeError('Aún no hay indicadores publicados')
    if result['general'].iloc[0].run_id!=result['resumen'].iloc[0].run_id: raise RuntimeError('Publicación en curso: los lotes aún no coinciden')
    return result

def cop(v): return '$ '+f'{v:,.2f}'.translate(str.maketrans({',':'.','.':','}))+' COP'
def cop_corto(v):
    for scale,label in [(10**12,'billones'),(10**9,'mil millones'),(10**6,'millones'),(10**3,'mil')]:
        if abs(v)>=scale: return '$ '+f'{v/scale:.2f}'.replace('.',',')+' '+label
    return cop(v)
def numero(v): return f'{int(v):,}'.replace(',','.')
def porcentaje(v): return f'{v:.2f}'.replace('.',',')+'%'

def nombre_visible(name):
    if name == 'DISTRITO CAPITAL DE BOGOTÁ': return 'Bogotá D. C.'
    return name.title()

CHARTS=[('01 / TERRITORIO','Distribución del valor contractual','Quince ubicaciones de entidades con mayor participación en el valor de toda la cohorte.'),
        ('02 / TIEMPO','El ritmo de las firmas','Actividad diaria dentro del período analizado. No representa una tendencia histórica.'),
        ('03 / MODALIDAD','Cómo se contrata','Participación de cada modalidad en el valor contractual total.'),
        ('04 / ENTIDADES','Quiénes concentran el valor','Diez entidades contratantes con mayor valor en la cohorte.')]
CONFIG={'displaylogo':False,'modeBarButtonsToRemove':['lasso2d','select2d'],
        'toImageButtonOptions':{'filename':'radar_secop','scale':2}}

def encabezado_grafico(index):
    label,title,description=CHARTS[index]
    return f'<div class="chart-heading"><div class="mono">{label}</div><h3>{title}</h3><p>{description}</p></div>'

@lru_cache(maxsize=1)
def imagen_uri():
    return 'data:image/jpeg;base64,'+base64.b64encode(Path(__file__).with_name('assets').joinpath('bogota-panorama.jpg').read_bytes()).decode('ascii')

def apertura(g,leader):
    label=html.escape(nombre_visible(leader.etiqueta));share=porcentaje(leader.participacion_pct)
    return f'''<div id="inicio"></div><header class="masthead"><a class="brand" href="#inicio" aria-label="Radar SECOP II, inicio"><span class="brand-word">radar.</span><span class="brand-sub">SECOP II<br>Colombia</span></a><nav class="nav-group" aria-label="Secciones del observatorio"><a href="#territorio">Territorio</a><a href="#modalidades">Contratación</a><a href="#datos">Datos y método</a></nav><a class="control" href="{API}" target="_blank" rel="noopener noreferrer">Fuente oficial <span aria-hidden="true">↗</span></a></header>
    <section class="opening"><p class="mono">Observatorio de contratación pública / noviembre 2026</p><h1>{label} concentra el {share}<br>del valor contractual.</h1><p class="intro">Una lectura territorial de la contratación pública: dónde se concentra el valor y qué tan completa es la ubicación de las entidades.</p></section>
    <section class="cinema" style="background-image:url('{imagen_uri()}')" aria-label="Panorámica histórica de Bogotá desde Monserrate, fotografía de contexto de 2009"><div class="viewing-plate"><i class="rivet tl" aria-hidden="true"></i><i class="rivet tr" aria-hidden="true"></i><i class="rivet bl" aria-hidden="true"></i><i class="rivet br" aria-hidden="true"></i><div class="mono">01 / La escala del territorio</div><div class="plate-number">{cop_corto(leader.valor_total)}</div><p>Valor contractual de las entidades ubicadas en {label}. Montos nominales de la cohorte, sin equivalencia con pagos ejecutados.</p><a class="control light" href="#territorio">Explorar territorios <span aria-hidden="true">→</span></a></div></section>
    <div class="image-caption"><span>BOGOTÁ DESDE MONSERRATE / Imagen de contexto, 2009</span><span>Foto: <a href="https://commons.wikimedia.org/wiki/File:Bogot%C3%A1_Colombia_panorama.jpg">Dori</a> / <a href="https://creativecommons.org/licenses/by-sa/3.0/">CC BY-SA 3.0</a> / Encuadre adaptado</span></div>
    <section class="chapter"><div class="section-line"><div><div class="mono">El período observado</div><h2>Las cifras detrás del panorama.</h2></div><div class="mono">Firma desde {g.inicio_cohorte:%d/%m/%Y}<br>Corte {g.fecha_corte:%d/%m/%Y} exclusivo</div></div></section>'''

def leyenda():
    return '<div class="legend-inline"><span class="mono">Participación del valor</span>'+''.join(f'<span class="key"><i class="swatch" style="--swatch:{COLORES[level]}"></i>{label}</span>' for level,label in [('ALTA','Alta ≥10%'),('MEDIA','Media 5%–<10%'),('BAJA','Baja <5%'),('SIN DATO','Sin ubicación / total cero')])+'</div><div class="legend-note">'+AVISO+'</div>'

def nota_calidad(q):
    return f'<section class="quality-note"><div><span class="mono">Cobertura geográfica / {html.escape(q.nivel_cobertura.lower())}</span><strong>{porcentaje(q.cobertura_geografica_pct)} con departamento informado.</strong></div><div><p>{numero(q.contratos_sin_ubicacion)} contratos sin ubicación definida permanecen en todos los totales. Cobertura: alta ≥99%, media 95%–<99%, baja <95%. Esta regla de completitud es distinta de la concentración del valor.</p></div></section>'

def cierre(g):
    return f'''<footer class="closing"><div class="closing-top"><div><div class="mono">Sobre esta lectura</div><h2>Datos públicos.<br>Lecturas con contexto.</h2></div><a class="control light" href="{API}" target="_blank" rel="noopener noreferrer">Consultar SECOP II <span aria-hidden="true">↗</span></a></div><p>{LIMITES} Los porcentajes se redondean a dos decimales antes de clasificar. El denominador incluye NO DEFINIDO.</p><div class="closing-rule"><span class="mono">Fuente: datos.gov.co / jbjy-vk9h<br>Corte de firma exclusivo: {g.fecha_corte} / extracción original: 24-11-2026</span><span class="mono">Indicadores precalculados en PostgreSQL<br>Lote: {html.escape(g.run_id)}</span></div></footer>'''

def estilo_figura(fig,height):
    fig.update_layout(template='plotly_white',separators=',.',font=dict(family='Inter, Arial, sans-serif',size=12,color='#292827'),
      height=height,title=None,showlegend=False,paper_bgcolor='rgba(0,0,0,0)',plot_bgcolor='rgba(0,0,0,0)',
      margin=dict(l=8,r=65,t=20,b=50),hoverlabel=dict(bgcolor='#292827',font_color='#f0eeeb',bordercolor='#292827'),
      dragmode=False)
    fig.update_xaxes(showline=False,zeroline=False,gridcolor='#d6d3ce',griddash='dot',tickfont_size=11,title_font_size=12)
    fig.update_yaxes(showline=False,zeroline=False,tickfont_size=12,title_font_size=12)
    return fig

def barra(data,dimension,limit,title):
    d=data[data.dimension==dimension].head(limit).copy()
    for c in ['valor_total','participacion_pct']: d[c]=pd.to_numeric(d[c])
    label_limit=25 if dimension=='entidad' else 28
    d['rotulo']=[f'{i+1:02d}  '+(nombre_visible(name) if len(nombre_visible(name))<=label_limit else nombre_visible(name)[:label_limit-1]+'…') for i,name in enumerate(d.etiqueta)]
    d=d.sort_values('participacion_pct')
    fig=px.bar(d,x='participacion_pct',y='rotulo',color='nivel',orientation='h',text='participacion_pct',
       color_discrete_map=COLORES,category_orders={'nivel':['ALTA','MEDIA','BAJA','SIN DATO']},
       custom_data=['etiqueta','valor_total','contratos','nivel'],
       labels={'participacion_pct':'Participación del valor total (%)','rotulo':'','nivel':'Concentración descriptiva'})
    fig.update_traces(texttemplate='%{x:.2f}%',textposition='outside',cliponaxis=False,width=.56,
       textfont=dict(size=12,color='#292827'),marker_line_width=0,
       hovertemplate='<b>%{customdata[0]}</b><br>Participación: %{x:.2f}%<br>Valor: $ %{customdata[1]:,.2f} COP<br>Contratos: %{customdata[2]:,}<br>Concentración: %{customdata[3]}<extra></extra>')
    fig.update_yaxes(categoryorder='array',categoryarray=list(d.rotulo),showgrid=False,automargin=True)
    estilo_figura(fig,540 if dimension=='departamento' else 490)
    maximum=d.participacion_pct.max()
    fig.update_xaxes(range=[0,maximum*1.23 if pd.notna(maximum) and maximum>0 else 1],ticksuffix='%')
    return fig

def diario(data,metric='contratos'):
    d=data.copy();d[metric]=pd.to_numeric(d[metric])
    fig=px.line(d,x='dia',y=metric,markers=True,color_discrete_sequence=['#292827'],
       labels={'dia':'Fecha de firma','contratos':'Contratos','valor_total':'Valor contractual (COP)'})
    fig.update_traces(fill='tozeroy',fillcolor='rgba(41,40,39,.07)',line_width=2,
      marker=dict(size=6,color='#292827',line=dict(color='#f0eeeb',width=1.5)),
      hovertemplate='%{x|%d/%m/%Y}<br>%{y:,.0f}'+(' contratos' if metric=='contratos' else ' COP')+'<extra></extra>')
    estilo_figura(fig,480);fig.update_layout(margin=dict(l=8,r=20,t=20,b=50),hovermode='x unified')
    fig.update_xaxes(tickformat='%d/%m',showgrid=False)
    fig.update_yaxes(gridcolor='#d6d3ce',griddash='dot',rangemode='tozero')
    return fig

def figuras(data,metric='contratos'):
    d=data['dimensiones']
    return [barra(d,'departamento',15,CHARTS[0][1]),diario(data['diario'],metric),
      barra(d,'modalidad',12,CHARTS[2][1]),barra(d,'entidad',10,CHARTS[3][1])]
