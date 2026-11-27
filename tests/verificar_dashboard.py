"""Ejecuta la app Streamlit contra PostgreSQL real y verifica el HTML exportado."""
from comun import *

def main():
    from streamlit.testing.v1 import AppTest
    app=AppTest.from_file('visualizacion/app.py').run(timeout=60)
    markup=Path('visualizacion/dashboard.html').read_text(encoding='utf-8')
    checks={'sin_excepciones':len(app.exception)==0,'sin_error_consulta':len(app.error)==0,
        'tarjetas':len(app.metric)>=4,'graficos':len(app.get('plotly_chart'))>=3,
        'streaming_visible':len(app.dataframe)>0,
        'html_graficos':markup.count('class="plotly-graph-div"')>=3,
        'html_fuente':API in markup,'html_sin_script_externo':'<script src=' not in markup}
    result={'validaciones':checks,'metricas':[{'etiqueta':m.label,'valor':m.value} for m in app.metric],
        'graficos':len(app.get('plotly_chart')),'html_bytes':len(markup.encode()),
        'revision_visual':'PENDIENTE: host de navegador CUA no disponible; verificación funcional con AppTest',
        'pass':all(checks.values())}
    write_json(EVID/'08_dashboard_test.json',result)
    print(canonical(result))
    if not result['pass']: raise RuntimeError('Dashboard no pasó verificación')
if __name__=='__main__': main()
