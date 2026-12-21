"""Real ES256 signature and actual SDK loopback through the service routes."""
import base64,json,tempfile
from pathlib import Path
import unittest
from dataclasses import asdict,replace
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.hazmat.primitives.asymmetric import ec,utils
from fastapi.testclient import TestClient
import test_cloud_integration as fixture
from pulse_atlas.cloud.iap import IAP,ISS
from pulse_atlas.cloud.app import create_app
from pulse_atlas.cloud.pins import Pins,Mutation
from pulse_atlas.cloud.providers import Stop,Ambiguous
from pulse_atlas.cloud.migration import opaque
URL='https://fixture-service-123.run.app'
AUD='/projects/123456789012/locations/us-east1/services/fixture-service'
SUB='accounts.google.com:12345'
EMAIL='fixture@example.invalid'

def b64(data):return base64.urlsafe_b64encode(data).decode().rstrip('=')
class Browser(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.key=ec.generate_private_key(ec.SECP256R1());pub=self.key.public_key().public_bytes(serialization.Encoding.PEM,serialization.PublicFormat.SubjectPublicKeyInfo).decode()
        self.verifier=IAP(self.lab.clock,audience=AUD,subject=SUB,email=EMAIL,keys=lambda k,c,d:pub)
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        root=Path(temp.name);(root/'index.html').write_text('synthetic shell');(root/'assets').mkdir();(root/'assets'/'x.js').write_text('0')
        self.app=create_app(self.lab.co,self.verifier,origin=URL,web_root=root)
        self.client=TestClient(self.app,base_url=URL)
        self.addCleanup(self.client.close)
        self.header={'x-goog-iap-jwt-assertion':self.token()}
        self.csrf=self.client.get('/api/private/session',headers=self.header).json()['csrf']
        self.write={**self.header,'origin':URL,'x-pulse-csrf':self.csrf}
        self.meter=opaque(fixture.KEY,'fixture-a','fixture-b')
        self.p={'meter':self.meter,'utc':'2026-01-01T00:00:00+00:00','tag':'Cooking','text':'synthetic only','expected':0,'operation':'a'*32,'epoch':fixture.EPOCH}
    def token(self,**overrides):
        t=self.lab.clock.now()
        h=b64(json.dumps({'alg':'ES256','kid':'fixture'}).encode())
        p=b64(json.dumps(dict(iss=ISS,aud=AUD,sub=SUB,email=EMAIL,iat=t-1,exp=t+500)|overrides).encode())
        r,s=utils.decode_dss_signature(self.key.sign((h+'.'+p).encode(),ec.ECDSA(hashes.SHA256())))
        return h+'.'+p+'.'+b64(r.to_bytes(32,'big')+s.to_bytes(32,'big'))
    def refresh(self):return self.client.post('/api/private/refresh',headers=self.write)
    def day(self):return self.client.post('/api/private/day',headers=self.write,json={'day':'2025-12-31'})
    def put(self,p=None):return self.client.put('/api/private/pin',headers=self.write,json=p or self.p)
    def test_signed_boundary(self):
        for headers in ({},{'x-goog-authenticated-user-email':EMAIL},{'x-goog-iap-jwt-assertion':self.token(aud='wrong')},{'x-goog-iap-jwt-assertion':self.token(sub='wrong')},{'x-goog-iap-jwt-assertion':self.token(exp=self.lab.t-1)}):
            r=self.client.get('/api/private/session',headers=headers);self.assertEqual(r.status_code,401);self.assertIn('no-store',r.headers['Cache-Control'])
        bad=self.header['x-goog-iap-jwt-assertion'];h,p,s=bad.split('.');sig=bytearray(base64.urlsafe_b64decode(s+'=='));sig[0]^=1
        self.assertEqual(self.client.get('/cloud-private',headers={'x-goog-iap-jwt-assertion':h+'.'+p+'.'+b64(sig)}).status_code,401)
        self.assertEqual(self.client.get('/assets/x.js',headers=self.header).status_code,200)
        self.assertEqual(self.client.get('/assets/x.js').status_code,401)
        self.assertFalse(self.lab.session.calls)
    def test_refresh_and_day(self):
        self.assertEqual(self.day().status_code,503)
        self.assertEqual(self.refresh().status_code,200)
        res=self.day();self.assertEqual(res.status_code,200,res.text);d=res.json()
        self.assertEqual(d['meter'],self.meter)
        self.assertGreater(d['valid_for_ms'],0)
        self.assertEqual(len(d['slots']),96)
        self.assertNotIn('fixture-a',res.text)
        self.assertEqual(res.headers['Cache-Control'],'no-store, private, max-age=0')
    def test_csrf_and_origin(self):
        self.assertEqual(self.client.post('/api/private/refresh',headers=self.header).status_code,403)
        self.assertEqual(self.client.post('/api/private/refresh',headers={**self.write,'origin':'https://wrong.invalid'}).status_code,403)
        self.assertFalse(self.lab.session.calls)
    def test_pin_receipt_replay_and_conflict(self):
        self.assertEqual(self.refresh().status_code,200)
        self.assertEqual(self.put().json()['generation'],1)
        self.assertEqual(self.put().json()['generation'],1)
        p={**self.p,'operation':'b'*32,'expected':1,'text':'newer'}
        self.assertEqual(self.put(p).json()['generation'],2)
        self.assertEqual(self.put().json()['generation'],1)
        self.assertEqual(self.put({**self.p,'text':'mismatch'}).status_code,409)
        self.assertEqual(self.put({**self.p,'operation':'c'*32}).status_code,409)
        d=self.day().json()
        self.assertEqual(d['pins'][0]['text'],'newer');self.assertEqual(d['pin_generations'][self.p['utc']],2)
    def test_delete_tombstone(self):
        self.refresh();self.put()
        p={**self.p,'operation':'b'*32,'expected':1}
        r=self.client.request('DELETE','/api/private/pin',headers=self.write,json=p);self.assertEqual(r.status_code,200,r.text)
        d=self.day().json();self.assertEqual(d['pins'],[]);self.assertEqual(d['pin_generations'][self.p['utc']],2)
        self.assertEqual(self.put({**self.p,'operation':'c'*32}).status_code,409)
    def test_lost_pin_ack_single_commit(self):
        self.refresh();self.lab.loop.fault='lost';n=len(self.lab.loop.calls)
        self.assertEqual(self.put().status_code,200)
        self.assertEqual(len(self.lab.loop.calls),n+1)
        self.assertEqual(self.put().status_code,200)
        self.assertEqual(len(self.lab.loop.calls),n+1)
    def test_pin_unconfirmed_no_success(self):
        self.refresh();self.lab.loop.fault='before'
        self.assertEqual(self.put().status_code,503)
        self.assertEqual(self.day().json()['pins'],[])
    def test_expired_lease_blocks_day_and_receipt(self):
        self.refresh();self.put();self.lab.t+=296;self.lab.m+=296
        self.assertEqual(self.day().status_code,503)
        self.assertEqual(self.put().status_code,503)
    def test_wrong_epoch_and_invalid_anchor(self):
        self.refresh()
        self.assertEqual(self.put({**self.p,'epoch':'f'*32}).status_code,503)
        self.assertEqual(self.put({**self.p,'utc':'2026-01-01T00:01:00+00:00'}).status_code,503)
        self.assertEqual(self.put({**self.p,'expected':True}).status_code,400)
        self.assertEqual(self.day().json()['pins'],[])
    def test_short_iap_window_no_provider_mutation(self):
        self.write['x-goog-iap-jwt-assertion']=self.token(exp=self.lab.t+20)
        self.assertEqual(self.refresh().status_code,503);self.assertFalse(self.lab.session.calls)
    def test_corrupt_extended_lease_denied(self):
        self.refresh()
        data=asdict(self.lab.state());data['control']['lease']+=1000
        self.lab.loop.set(fixture.RUN,data)
        self.assertEqual(self.day().status_code,503)
        self.assertEqual(self.put().status_code,503)
    def test_receipt_precedence_even_if_later_day_corrupt(self):
        self.refresh();self.assertEqual(self.put().status_code,200)
        pins=Pins(self.lab.store)
        name=pins.day_name(self.meter,'2025-12-31')
        self.lab.loop.set(name[len(fixture.fixture.PREFIX):],{'invalid':True})
        self.assertEqual(self.put().json()['generation'],1)
        self.assertEqual(self.day().status_code,503)
