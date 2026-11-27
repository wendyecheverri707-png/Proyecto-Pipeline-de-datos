"""Verifica republicación real separada de consulta incremental y reinicio."""
from tests.verificar_evidencias import load_csv
from comun import *

def main():
    before,after=load_csv('despues.csv'),load_csv('tras_replay.csv')
    replay=read_json(DATA/'replay_manifest.json')
    producer=read_json(EVID/f"03_productor_{replay['run_id']}.json")
    run=after['run_id']
    consumer=read_json(EVID/f'03_consumidor_{run}.json')
    quality=read_json(EVID/f'06_calidad_{run}.json')
    previous=read_json(EVID/f"06_calidad_{before['run_id']}.json")
    stream=read_json(sorted(EVID.glob(f'07_streaming_{run}_*.json'))[-1])
    operators=[op for batch in stream['kafka_dedup']['progreso'] for op in batch.get('stateOperators',[])]
    late=sum(op['numRowsDroppedByWatermark'] for op in operators)
    duplicates=sum(op.get('customMetrics',{}).get('numDroppedDuplicateRows',0) for op in operators)
    checks={'republicados':producer['total']==replay['conteo_nuevos']>0,
        'consumidos':consumer['mensajes']==producer['total'],
        'raw_aumenta':quality['raw']==previous['raw']+producer['total'],
        'contratos_estables':before['contratos']==after['contratos'],
        'valor_estable':before['valor_total']==after['valor_total'],
        'curada_unica':quality['validaciones']['sin_duplicados'],
        'stream_lee_replay':stream['kafka_dedup']['input_rows']==producer['total'],
        'replay_deduplicado_por_estado':duplicates==producer['total'],
        'replay_no_descartado_por_tardanza':late==0,
        'stream_no_duplica':stream['antes']['eventos']==stream['despues']['eventos'],
        'stream_contratos_originales':stream['despues']['eventos']==quality['curada']}
    result={'validaciones':checks,'mensajes_republicados':producer['total'],
        'raw_antes':previous['raw'],'raw_despues':quality['raw'],
        'curada':quality['curada'],'duplicados_descartados_streaming':duplicates,'tardios_descartados_streaming':late,
        'stream_antes':stream['antes'],'stream_despues':stream['despues'],
        'pass':all(checks.values())}
    write_json(EVID/'06_07_republicacion.json',result)
    print(canonical(result))
    if not result['pass']: raise RuntimeError('Republicación no pasó las invariantes')
if __name__=='__main__': main()
