import os,subprocess,sys,json,unittest
class NamespaceTests(unittest.TestCase):
 def config(self,variant):
  code="import json;from comun import *;print(json.dumps([str(DATA),str(EVID),TOPIC,GROUP,RAW,CURATED,CHECKPOINT,MR,EVENTS,PG_SCHEMA]))"
  return json.loads(subprocess.check_output([sys.executable,'-c',code],env={**os.environ,'SECOP_VARIANT':variant},text=True))
 def test_aislamiento_completo(self):
  a,b=self.config(''),self.config('semaforo')
  self.assertTrue(all(x!=y for x,y in zip(a,b)))
  self.assertEqual(a[0],'data');self.assertEqual(a[-1],'public')
 def test_namespace_invalido(self):
  r=subprocess.run([sys.executable,'-c','import comun'],env={**os.environ,'SECOP_VARIANT':'otro;DROP SCHEMA public'},capture_output=True)
  self.assertNotEqual(r.returncode,0)
