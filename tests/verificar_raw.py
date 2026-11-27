"""Puerta de integridad RAW a partir del manifiesto real, sin imprimir payloads."""
from comun import *

def main():
    m=read_json(DATA/'pending.json')
    rows=0; ids=set(); events=set()
    checks={'sobres_completos':True,'huellas_integras':True,'id_payload':True,'particion_fecha':True}
    required={'fuente','dataset','id_registro','fecha_ingesta','payload','run_id','event_id'}
    for filename in m['archivos']:
        with open(filename,encoding='utf-8') as f:
            for line in f:
                e=json.loads(line); rows+=1
                checks['sobres_completos'] &= required <= e.keys()
                checks['huellas_integras'] &= fingerprint(e['payload'])==e['event_id']
                checks['id_payload'] &= bool(e['id_registro']) and e['id_registro']==e['payload'].get('id_contrato')
                checks['particion_fecha'] &= f"fecha_ingesta={e['fecha_ingesta'][:10]}" in filename
                ids.add(e['id_registro']); events.add(e['event_id'])
    checks.update({'conteo_archivos':rows==m['conteo_nuevos'],
        'reconciliacion_api':m['conteo_api']==rows+m['conteo_ya_vistos'],
        'eventos_unicos_lote':len(events)==rows,'ids_unicos_lote':len(ids)==rows})
    result={'run_id':m['run_id'],'filas_jsonl':rows,'ids_unicos':len(ids),'eventos_unicos':len(events),
            'archivos':len(m['archivos']),'validaciones':checks,'pass':all(checks.values())}
    write_json(EVID/f"02_integridad_{m['run_id']}.json",result)
    print(canonical(result))
    if not result['pass']: raise RuntimeError('Integridad RAW inválida')
if __name__=='__main__': main()
