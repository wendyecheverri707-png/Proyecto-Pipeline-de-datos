"""HTML autónomo con la misma identidad visual, datos y gráficos del radar."""
from comun import *
from variantes.semaforo.presentacion import *

def main():
    data=cargar();g=data['general'].iloc[0];q=data['resumen'].iloc[0]
    leader=data['dimensiones'].query("dimension=='departamento'").iloc[0]
    charts=[f.to_html(full_html=False,include_plotlyjs=i==0,config=CONFIG) for i,f in enumerate(figuras(data))]
    cards=''.join(f'<div class="proof-cell"><small>{label}</small><strong>{value}</strong><p>{sub}</p></div>' for label,value,sub in [
       ('Contratos únicos',numero(g.contratos),'Un registro por contrato'),('Valor contractual (COP)',cop_corto(g.valor_total),cop(g.valor_total)),
       ('Valor promedio (COP)',cop_corto(g.valor_promedio),cop(g.valor_promedio)),('Departamento informado',porcentaje(q.cobertura_geografica_pct),f'{numero(q.contratos_sin_ubicacion)} sin ubicación definida')])
    territory=data['dimensiones'].query("dimension=='departamento'")[['etiqueta','contratos','valor_total','participacion_pct','nivel']]
    panel=lambda i:'<section class="plot-panel">'+encabezado_grafico(i)+charts[i]+'</section>'
    markup=f'''<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Radar SECOP II · Concentración y cobertura</title><style>{CSS}</style></head><body><div class="html-shell">
    {apertura(g,leader)}<section class="proof-band">{cards}</section>
    <section class="chapter" id="territorio"><div class="mono">01 / Distribución y tiempo</div><h2>El territorio detrás de cada cifra.</h2><p>Participación sobre el valor de toda la cohorte. La ubicación corresponde a la entidad contratante.</p></section>
    {leyenda()}<main class="plot-grid">{panel(0)}{panel(1)}</main>{nota_calidad(q)}
    <section class="chapter" id="modalidades"><div class="mono">02 / La composición de la contratación</div><h2>Modalidades y entidades.</h2><p>Dos lecturas del mismo valor contractual, con porcentajes precalculados en PostgreSQL.</p></section><div class="plot-grid">{panel(2)}{panel(3)}</div>
    <section class="chapter" id="datos"><div class="mono">03 / Consulta y trazabilidad</div><h2>Los datos, a la vista.</h2></section><section class="data-section"><h3>Detalle territorial</h3><div class="table-scroll">{territory.rename(columns={'etiqueta':'Departamento','contratos':'Contratos','valor_total':'Valor contractual (COP)','participacion_pct':'Participación (%)','nivel':'Concentración'}).to_html(index=False,escape=True)}</div>
    <details><summary>Actividad de ingesta · capa rápida</summary><p>Replay del snapshot: ventanas de cinco minutos por ingesta original, UTC (Colombia UTC−5), no monitoreo en vivo. Filas por ventana, lote y departamento. Eventos/versiones; no sumar a contratos batch. CONSOLIDADO identifica lote incluido por batch.</p><div class="table-scroll">{data['streaming'].rename(columns={'inicio':'Inicio (UTC)','fin':'Fin (UTC)','departamento':'Departamento','eventos':'Eventos únicos','estado':'Estado batch'}).to_html(index=False,escape=True)}</div></details>
    <details><summary>Cómo leer las cifras y los semáforos</summary><p>{REGLAS}</p><p>{AVISO}</p><p>Cobertura geográfica: verde ≥99%, ámbar ≥95% y &lt;99%, rojo &lt;95%. Regla editorial de completitud, no control crítico.</p><p>Controles críticos del lote: {q.calidad_critica}. Actualización de fuente: {numero(q.con_actualizacion)} contratos ({porcentaje(q.cobertura_actualizacion_pct)}), campo opcional. La serie diaria describe la cohorte, no una tendencia histórica.</p></details></section>{cierre(g)}</div></body></html>'''
    path=Path('visualizacion/semaforo/dashboard.html');path.parent.mkdir(parents=True,exist_ok=True);path.write_text(markup,encoding='utf-8')
    print('Exportado:',path)
if __name__=='__main__': main()
