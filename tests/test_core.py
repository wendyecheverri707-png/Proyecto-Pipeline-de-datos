import json, subprocess, sys, unittest
from unittest.mock import Mock, patch
import requests
from comun import fingerprint, department
from ingesta.extraer import make_envelope, fetch

class CoreTests(unittest.TestCase):
    def test_fingerprint_order(self): self.assertEqual(fingerprint({'a':1,'b':2}),fingerprint({'b':2,'a':1}))
    def test_fingerprint_change(self): self.assertNotEqual(fingerprint({'valor':'1'}),fingerprint({'valor':'2'}))
    def test_payload_untouched(self):
        payload={'id_contrato':'TEST','valor_del_contrato':'1500','nested':{'a':1}}
        envelope=make_envelope(payload,'2026-11-24T12:00:00-05:00','TEST')
        self.assertEqual(envelope['payload'],payload); self.assertEqual(envelope['id_registro'],'TEST')
        self.assertEqual(envelope['event_id'],make_envelope(payload,'2026-11-25','OTHER')['event_id'])
    def test_mapreduce(self):
        # Datos sintéticos unitarios, nunca usados como evidencia académica de la fuente.
        rows=[{'payload':{'departamento':'Antioquia'}},{'payload':{'departamento':'Antioquia'}},{'payload':{}},{'payload':{'departamento':''}},{'payload':{'departamento':'Bogotá'}}]
        text='\n'.join(map(json.dumps,rows))+'\n'
        mapper=subprocess.run([sys.executable,'mapreduce/mapper.py'],input=text,text=True,check=True,capture_output=True).stdout
        reducer=subprocess.run([sys.executable,'mapreduce/reducer.py'],input='\n'.join(sorted(mapper.splitlines()))+'\n',text=True,check=True,capture_output=True).stdout
        counts={json.loads(k):int(v) for k,v in (x.split('\t') for x in reducer.splitlines())}
        self.assertEqual(counts,{'Antioquia':2,'Bogotá':1,'SIN_INFORMACION':2})
    def test_department(self): self.assertEqual(department(''),'SIN_INFORMACION')

    @patch('ingesta.extraer.time.sleep')
    def test_retry_truncated_http_body(self, sleep):
        s=Mock(); response=Mock(); response.json.return_value=[{'count':'1'}]
        s.get.side_effect=[requests.exceptions.ChunkedEncodingError('truncated'),response]
        self.assertEqual(fetch(s,'https://example.test'),[{'count':'1'}])
        self.assertEqual(s.get.call_count,2)
        response.raise_for_status.assert_called_once()

    @patch('ingesta.extraer.time.sleep')
    def test_retry_exhaustion_stops_ingestion(self, sleep):
        s=Mock(); s.get.side_effect=requests.exceptions.ChunkedEncodingError('truncated')
        with self.assertRaises(requests.exceptions.ChunkedEncodingError): fetch(s,'https://example.test')
        self.assertEqual(s.get.call_count,4)
