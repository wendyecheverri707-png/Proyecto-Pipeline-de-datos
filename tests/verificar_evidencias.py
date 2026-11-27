"""Verificación basada exclusivamente en artefactos producidos por las ejecuciones."""
import csv
from comun import *

def load_csv(name):
    with (DATA/name).open() as f: return next(csv.DictReader(f))

def main():
    before,after=load_csv('antes.csv'),load_csv('despues.csv')
    keys=['contratos','valor_total','valor_promedio','departamentos','fecha_corte','inicio_cohorte']
    same=all(before[k]==after[k] for k in keys)
    run=after['run_id']; manifest=read_json(EVID/f'02_ingesta_{run}.json'); quality=read_json(EVID/f'06_calidad_{run}.json')
    streams=sorted(EVID.glob(f'07_streaming_{run}_*.json'))
    st=read_json(streams[-1]); no_reprocess=st['kafka_dedup']['input_rows']==0 and st['ventanas']['input_rows']==0 and st['antes']['eventos']==st['despues']['eventos'] and st['antes']['ventanas']==st['despues']['ventanas']
    result={'antes':before,'despues':after,'nuevos_segunda_corrida':manifest['conteo_nuevos'],'indicadores_iguales':same,'sin_duplicados_curada':quality['validaciones']['sin_duplicados'],'streaming_sin_reprocesar':no_reprocess,'streaming':{'antes':st['antes'],'despues':st['despues'],'input_kafka':st['kafka_dedup']['input_rows'],'input_parquet':st['ventanas']['input_rows']}}
    result['pass']=same and manifest['conteo_nuevos']==0 and result['sin_duplicados_curada'] and no_reprocess
    write_json(EVID/'06_07_idempotencia_reinicio.json',result)
    print(json.dumps(result,indent=2,ensure_ascii=False)); assert result['pass'], 'Fuente pudo cambiar entre ejecuciones o hubo reproceso; revisar evidencia'
if __name__=='__main__': main()
