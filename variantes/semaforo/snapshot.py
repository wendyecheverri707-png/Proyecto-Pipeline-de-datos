"""Reutiliza el snapshot API real: no simula una nueva consulta ni cambia payload/sobre."""
from uuid import uuid4
from ingesta.extraer import state, get_config, PENDING
from comun import *

def main():
    if VARIANT!='semaforo': raise RuntimeError('Exige namespace semaforo')
    if PENDING.exists(): return read_json(PENDING)
    candidates=sorted(Path('evidencias').glob('02_ingesta_*.json'),reverse=True)
    selected=next(((path,read_json(path)) for path in candidates if read_json(path).get('conteo_nuevos',0)>=20000 and read_json(path).get('archivos') and all(Path(f).is_file() for f in read_json(path)['archivos'])),None)
    if selected is None: raise RuntimeError('No hay RAW API completo local: ejecute make pipeline antes de radar-pipeline; la muestra minimizada no reemplaza el RAW.')
    manifest_path,original=selected
    run=now().strftime('%Y%m%dT%H%M%S')+'-snapshot-'+uuid4().hex[:8]
    folder=DATA/'raw'/SOURCE/DATASET/f"fecha_ingesta={original['fecha_ingesta'][:10]}"/run
    folder.mkdir(parents=True)
    count=fresh=seen=0; files=[]; identities=set()
    with state() as db:
        last=get_config(db,'watermark')
        seen_hashes={row[0] for row in db.execute('SELECT event_id FROM seen')}
        for source in original['archivos']:
            target=folder/Path(source).name; lines=[]
            with open(source,encoding='utf-8') as f:
                for line in f:
                    e=json.loads(line); count+=1
                    if e['event_id']!=fingerprint(e['payload']) or e['id_registro']!=e['payload']['id_contrato']:
                        raise RuntimeError('Snapshot alterado')
                    if e['id_registro'] in identities: raise RuntimeError('ID repetido en snapshot')
                    identities.add(e['id_registro'])
                    if e['event_id'] in seen_hashes: seen+=1
                    else: lines.append(line); fresh+=1
            if lines:
                target.write_text(''.join(lines),encoding='utf-8'); files.append(str(target))
            print(f'Snapshot verificado: {count}, nuevos: {fresh}',flush=True)
    if count!=original['conteo_api'] or count<20000: raise RuntimeError('Snapshot incompleto')
    m={**original,'run_id':run,'watermark_anterior':last,'conteo_nuevos':fresh,
       'conteo_ya_vistos':seen,'archivos':files,'modo':'REUTILIZACION_SNAPSHOT_API_REAL',
       'manifest_original':str(manifest_path),
       'run_original':original['run_id'],'fecha_reutilizacion':now().isoformat(),
       'nota':'URL/conteo/parametros corresponden a extracción original; no hay consulta API nueva en esta ejecución.'}
    write_json(folder/'manifest.json',m); write_json(EVID/f'02_ingesta_{run}.json',m); write_json(PENDING,m)
    print(canonical({'run_id':run,'snapshot':count,'nuevos':fresh,'ya_vistos':seen}))
    return m
if __name__=='__main__': main()
