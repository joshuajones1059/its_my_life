"""Unit tests for serve.factory() standard vs recovery deployment bindings and startup telemetry."""
from contextlib import contextmanager
from pathlib import Path
from unittest import mock
import hashlib,os,tempfile,unittest
from pulse_atlas.cloud import serve
from pulse_atlas.cloud.providers import Permit,Clock,Stop
from pulse_atlas.cloud.telemetry import RssRecorder

NOW=1797850000
PROJECT='demo-pulse-local'
RUN='pulse-feas-'+'1'*16
RESTORE='pulse-feas-'+'9'*16
KEY_HEX='ab'*32
KEY_SHA=hashlib.sha256(bytes.fromhex(KEY_HEX)).hexdigest()
BASE_SHA='c'*64
METER='d'*24

class FakeCoordinator:
    def __init__(self,clock,epoch,telemetry):
        self.clock=clock;self.key=bytes.fromhex(KEY_HEX);self.telemetry=telemetry
        self.store=type('S',(),{'epoch':epoch,'clock':clock})()

class ServeFactory(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        root=Path(self.tmp.name)
        self.key_file=root/'key';self.key_file.write_text(KEY_HEX,encoding='ascii')
        self.dist=root/'dist';(self.dist/'assets').mkdir(parents=True)
        (self.dist/'index.html').write_text('ok',encoding='utf-8')
        self.base_env={
            'PULSE_FEASIBILITY_MODE':'synthetic-only',
            'PULSE_PROJECT':PROJECT,
            'PULSE_PROJECT_NUMBER':'123456789012',
            'PULSE_REGION':'us-east1',
            'PULSE_RUN':RUN,
            'PULSE_DATABASE':RUN,
            'PULSE_BUCKET':PROJECT+'-'+'1'*16,
            'PULSE_EPOCH':'2'*32,
            'PULSE_SOURCE_GENERATION':'3'*32,
            'PULSE_FILE_ID':'synthetic-file-only',
            'PULSE_READER_EMAIL':'fixture-reader@'+PROJECT+'.iam.gserviceaccount.com',
            'PULSE_RUNTIME_EMAIL':'fixture-runtime@'+PROJECT+'.iam.gserviceaccount.com',
            'PULSE_KEY_SHA256':KEY_SHA,
            'PULSE_BASELINE_SHA256':BASE_SHA,
            'PULSE_METERS':METER,
            'PULSE_EXPIRES_UTC':str(NOW+600),
            'PULSE_ORIGIN':f'https://{RUN}-123.run.app',
            'PULSE_OWNER_SUBJECT':'accounts.google.com:12345',
            'PULSE_OWNER_EMAIL':'fixture@example.invalid',
            'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RUN}',
            'K_SERVICE':RUN,
        }
    def _run_factory(self,env):
        captured=[];events=[]
        @contextmanager
        def fake_open(**kw):
            captured.append(kw)
            clock=Clock(kw['permit'],wall=lambda:NOW,mono=lambda:0)
            yield FakeCoordinator(clock,kw['epoch'],kw['telemetry'])
        class FakeKeys:
            def close(self):pass
        orig_path=serve.Path
        orig_create_app=serve.create_app
        def patched_path(p):
            if str(p)=='/var/run/secrets/pulse-meter/key':return self.key_file
            return orig_path(p)
        def fake_create_app(co,verifier,*,origin,web_root,telemetry=None):
            return orig_create_app(co,verifier,origin=origin,web_root=self.dist,telemetry=telemetry)
        rec=RssRecorder(sink=events.append,rss_fn=lambda:48120)
        with (mock.patch.dict(os.environ,env,clear=True),
              mock.patch.object(serve,'Path',side_effect=patched_path),
              mock.patch.object(serve,'open_runtime',side_effect=fake_open),
              mock.patch.object(serve,'Keys',FakeKeys),
              mock.patch.object(serve,'RssRecorder',return_value=rec),
              mock.patch.object(serve,'create_app',side_effect=fake_create_app)):
            app=serve.factory()
        return app,captured,events
    def test_standard_mode_succeeds_and_emits_startup_rss(self):
        app,captured,events=self._run_factory(self.base_env)
        self.assertIsNotNone(app)
        self.assertEqual(captured[0]['permit'].run,RUN)
        self.assertEqual(captured[0]['database'],RUN)
        self.assertEqual(len(events),1)
        self.assertEqual(events[0]['op'],'startup')
        self.assertEqual(events[0]['outcome'],'ok')
        self.assertEqual(events[0]['peak_rss_kib'],48120)
    def test_standard_mode_rejects_mismatched_database_or_recovery_vars(self):
        for overrides in (
            {'PULSE_DATABASE':RESTORE},
            {'K_SERVICE':RESTORE,'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RESTORE}'},
            {'PULSE_PRIOR_EPOCH':'4'*32},
            {'PULSE_PRIOR_SERVICE':RUN},
            {'PULSE_DEPLOYMENT_MODE':'unknown'},
        ):
            with self.assertRaises(Stop):self._run_factory({**self.base_env,**overrides})
    def test_recovery_mode_preserves_run_and_binds_restore_database_and_service(self):
        rec_env={
            **self.base_env,
            'PULSE_DEPLOYMENT_MODE':'recovery',
            'PULSE_DATABASE':RESTORE,
            'PULSE_EPOCH':'9'*32,
            'PULSE_PRIOR_EPOCH':'2'*32,
            'PULSE_PRIOR_SERVICE':RUN,
            'K_SERVICE':RESTORE,
            'PULSE_ORIGIN':f'https://{RESTORE}-123.run.app',
            'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RESTORE}',
        }
        app,captured,events=self._run_factory(rec_env)
        self.assertIsNotNone(app)
        self.assertEqual(captured[0]['permit'].run,RUN)
        self.assertEqual(captured[0]['database'],RESTORE)
        self.assertEqual(captured[0]['epoch'],'9'*32)
        self.assertEqual(events[0]['op'],'startup')
    def test_recovery_mode_rejects_invalid_bindings(self):
        rec_env={
            **self.base_env,
            'PULSE_DEPLOYMENT_MODE':'recovery',
            'PULSE_DATABASE':RESTORE,
            'PULSE_EPOCH':'9'*32,
            'PULSE_PRIOR_EPOCH':'2'*32,
            'PULSE_PRIOR_SERVICE':RUN,
            'K_SERVICE':RESTORE,
            'PULSE_ORIGIN':f'https://{RESTORE}-123.run.app',
            'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RESTORE}',
        }
        for overrides in (
            {'K_SERVICE':RUN,'PULSE_DATABASE':RUN,'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RUN}'},
            {'PULSE_DATABASE':RUN},
            {'PULSE_PRIOR_EPOCH':'9'*32},
            {'PULSE_PRIOR_SERVICE':RESTORE},
            {'PULSE_IAP_AUDIENCE':f'/projects/123456789012/locations/us-east1/services/{RUN}'},
        ):
            with self.assertRaises(Stop):self._run_factory({**rec_env,**overrides})
