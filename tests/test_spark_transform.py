"""Pruebas de transformaciones; fixtures unitarios, no evidencia de SECOP."""
import json
import unittest
try:
    from procesamiento.curar import transform, spark_session
    HAS_SPARK=True
except ModuleNotFoundError:
    HAS_SPARK=False

@unittest.skipUnless(HAS_SPARK, "Ejecutar integración con spark-submit dentro de Docker")
class SparkTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=spark_session('Tests curado').newSession()
    @classmethod
    def tearDownClass(cls): cls.spark.stop()
    def test_source_version_quarantine_and_types(self):
        def event(id,source,ingest,value='100.25',signature='2026-11-01T00:00:00'):
            return json.dumps({'id_registro':id,'event_id':source+ingest,'run_id':'UNIT',
                'fecha_ingesta':ingest,'payload':{'ultima_actualizacion':source,
                'fecha_de_firma':signature,'valor_del_contrato':value,
                'departamento':'  antioquia  '}})
        rows=[event('A','2026-11-10T10:00:00','2026-11-11T12:00:00-05:00'),
              event('A','2026-11-09T10:00:00','2026-11-12T12:00:00-05:00','999'),
              event('A','2027-01-01T00:00:00','2026-11-12T12:00:00-05:00','888'),
              event('B','','2026-11-12T12:00:00-05:00','-1'),
              event('C','','2026-11-12T23:00:00-05:00',signature='2026-11-13T00:00:00'),
              event(None,'','2026-11-12T12:00:00-05:00'),'{invalid']
        raw=self.spark.createDataFrame([(r,) for r in rows],['value'])
        known,latest,valid,bad=transform(raw)
        v=valid.collect()
        self.assertEqual(len(v),1)
        self.assertEqual(str(v[0].valor_contrato),'100.25')
        self.assertEqual(v[0].departamento,'ANTIOQUIA')
        self.assertEqual(bad.count(),4)
        self.assertEqual(raw.count(),valid.count()+bad.count()+known.count()-latest.count())

if __name__=='__main__': unittest.main()
