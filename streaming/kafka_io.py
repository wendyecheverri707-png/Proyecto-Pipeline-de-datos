"""Paso 2. Tópico, productor y consumidor por lotes con confirmación posterior a HDFS."""
from collections import defaultdict
import time
import sys
from confluent_kafka import Producer, Consumer, TopicPartition, KafkaError, OFFSET_BEGINNING
from confluent_kafka.admin import AdminClient, NewTopic
from comun import *


def create_topic():
    admin = AdminClient({'bootstrap.servers':BOOTSTRAP})
    future = admin.create_topics([NewTopic(TOPIC,num_partitions=3,replication_factor=1)])[TOPIC]
    try: future.result(30)
    except Exception as e:
        if 'TOPIC_ALREADY_EXISTS' not in str(e): raise
    metadata = admin.list_topics(TOPIC,timeout=20).topics[TOPIC]
    if metadata.error or len(metadata.partitions)<3:
        raise RuntimeError('Tópico inválido o sin 3 particiones')
    print('Tópico:', TOPIC, 'particiones:', sorted(metadata.partitions))


def publish(manifest=None):
    manifest = manifest or read_json(DATA/'pending.json')
    errors=[]; delivered=defaultdict(int)
    def callback(err,msg):
        if err: errors.append(str(err))
        else: delivered[msg.partition()] += 1
    producer=Producer({'bootstrap.servers':BOOTSTRAP,'enable.idempotence':True,'acks':'all','message.timeout.ms':120000})
    for filename in manifest['archivos']:
        with open(filename,encoding='utf-8') as f:
            for line in f:
                e=json.loads(line)
                while True:
                    try:
                        if not e['id_registro']:
                            raise ValueError('Kafka requiere id_registro no vacío')
                        producer.produce(TOPIC,key=e['id_registro'],value=line.rstrip('\n'),on_delivery=callback)
                        break
                    except BufferError: producer.poll(1)
                producer.poll(0)
    pending=producer.flush(180)
    if pending or errors or sum(delivered.values())!=manifest['conteo_nuevos']:
        raise RuntimeError(f'Publicación incompleta: {pending}, {errors[:5]}')
    write_json(EVID/f"03_productor_{manifest['run_id']}.json",{'topic':TOPIC,'particiones':dict(delivered),'total':sum(delivered.values())})


def consume():
    c=Consumer({'bootstrap.servers':BOOTSTRAP,'group.id':GROUP,'auto.offset.reset':'earliest',
                'enable.auto.commit':False,'enable.partition.eof':True,'max.poll.interval.ms':900000})
    client=hdfs_client()
    metadata=c.list_topics(TOPIC,timeout=20).topics[TOPIC]
    if metadata.error: raise RuntimeError(str(metadata.error))
    partitions=sorted(metadata.partitions)
    bounds={p:c.get_watermark_offsets(TopicPartition(TOPIC,p),timeout=20,cached=False) for p in partitions}
    ends={p:v[1] for p,v in bounds.items()}
    positions={}
    buffers=defaultdict(list); counts=defaultdict(int); files=[]
    def assign(consumer, assigned):
        committed=consumer.committed(assigned,timeout=20)
        for tp in committed:
            low,high=bounds[tp.partition]
            offset=tp.offset if tp.offset>=0 else low
            if offset<low or offset>high: raise RuntimeError('Offsets fuera de retención')
            positions[tp.partition]=offset
            tp.offset=offset
        consumer.assign(committed)
    def flush():
        for (part,day),items in list(buffers.items()):
            if not items: continue
            directory=f'{RAW}/fecha_ingesta={day}'
            client.makedirs(directory)
            path=f'{directory}/p{part}-{items[0][0]:020d}-{items[-1][0]:020d}.jsonl'
            if not client.status(path,strict=False):
                tmp=path+'.pending'
                client.write(tmp,data=''.join(line+'\n' for _,line in items).encode('utf-8'),overwrite=True)
                client.rename(tmp,path)
            files.append(path); buffers[(part,day)]=[]
        if positions:
            offsets=[TopicPartition(TOPIC,p,offset) for p,offset in positions.items()]
            committed=c.commit(offsets=offsets,asynchronous=False)
            if any(tp.error for tp in committed): raise RuntimeError('No se confirmaron offsets')
    try:
        c.subscribe([TOPIC],on_assign=assign)
        deadline=time.monotonic()+180
        while not positions or any(positions.get(p,-1)<ends[p] for p in partitions):
            msg=c.poll(1)
            if msg is None:
                if time.monotonic()>deadline: raise TimeoutError('Kafka no alcanzó offsets esperados')
                continue
            if msg.error():
                if msg.error().code()==KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(msg.error()))
            p=msg.partition()
            if msg.offset()>=ends[p]: continue
            line=msg.value().decode('utf-8'); event=json.loads(line)
            day=event['fecha_ingesta'][:10]
            buffers[(p,day)].append((msg.offset(),line))
            positions[p]=msg.offset()+1; counts[p]+=1
            deadline=time.monotonic()+180
            if sum(map(len,buffers.values()))>=2000: flush()
        flush()
    finally: c.close()
    run=read_json(DATA/'pending.json')['run_id']
    write_json(EVID/f'03_consumidor_{run}.json',{'grupo':GROUP,'mensajes':sum(counts.values()),'por_particion':dict(counts),'offsets_finales':positions,'archivos_hdfs':files})

if __name__=='__main__':
    if sys.argv[1]=='publicar' and len(sys.argv)>2:
        publish(read_json(sys.argv[2]))
    else:
        {'crear':create_topic,'publicar':publish,'consumir':consume}[sys.argv[1]]()
