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
    def test_corrupted_authorized_states_rejected(self):
        self.assertEqual(self.refresh().status_code,200)
        base=asdict(self.lab.state())
        cases=[]
        c1=json.loads(json.dumps(base));c1['control']['high_digest']='0'*64;c1['control']['high_meta']['sha256']=None;cases.append(c1)
        c2=json.loads(json.dumps(base));c2['control']['high_meta']['trashed']=True;cases.append(c2)
        c3=json.loads(json.dumps(base));c3['control']['high_meta']=None;c3['control']['high_digest']=None;cases.append(c3)
        c4=json.loads(json.dumps(base));c4['control']['high_meta']['sha256']='0'*64;cases.append(c4)
        for bad in cases:
            self.lab.loop.set(fixture.RUN,bad)
            self.assertEqual(self.day().status_code,503)
            self.assertEqual(self.put().status_code,503)
    def test_legitimate_higher_version_preserved(self):
        self.assertEqual(self.refresh().status_code,200)
        self.lab.session.ver=2
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'-1')
        self.assertEqual(self.lab.co.refresh(),'CONTENT_REJECTED')
        s=self.lab.state()
        self.assertEqual(s.control.highest,2)
        self.assertEqual(s.control.accepted_version,1)
        self.assertEqual(self.day().status_code,200)
        self.assertEqual(self.put().status_code,200)
    def test_corrupted_status_trailing_accepted_or_transient_rejected(self):
        self.assertEqual(self.refresh().status_code,200)
        self.lab.session.ver=2
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'-1')
        self.assertEqual(self.lab.co.refresh(),'CONTENT_REJECTED')
        trailing=asdict(self.lab.state())
        for status in ('ACCEPTED','METADATA_ONLY'):
            bad=json.loads(json.dumps(trailing));bad['control']['content_status']=status
            self.lab.loop.set(fixture.RUN,bad)
            self.assertEqual(self.day().status_code,503)
            self.assertEqual(self.put().status_code,503)
        self.lab.loop.set(fixture.RUN,trailing)
        self.lab.t+=5;self.lab.m+=5
        self.lab._post_503_once()
        self.assertEqual(self.lab.co.refresh(),'AUTHORIZED')
        transient=asdict(self.lab.state())
        self.assertEqual(transient['control']['classification'],'TRANSIENT')
        self.assertEqual(transient['control']['content_status'],'REJECTED')
        for status in ('ACCEPTED','METADATA_ONLY'):
            bad=json.loads(json.dumps(transient));bad['control']['content_status']=status
            self.lab.loop.set(fixture.RUN,bad)
            self.assertEqual(self.day().status_code,503)
            self.assertEqual(self.put().status_code,503)
    def test_corrupted_same_version_transient_status_rejected(self):
        self.assertEqual(self.refresh().status_code,200)
        self.lab.t+=5;self.lab.m+=5
        self.lab._post_503_once()
        self.assertEqual(self.lab.co.refresh(),'AUTHORIZED')
        transient=asdict(self.lab.state())
        self.assertEqual(transient['control']['highest'],transient['control']['accepted_version'])
        self.assertEqual(transient['control']['classification'],'TRANSIENT')
        self.assertEqual(transient['control']['content_status'],'REJECTED')
        self.assertEqual(self.day().status_code,200)
        for status in ('ACCEPTED','METADATA_ONLY'):
            bad=json.loads(json.dumps(transient));bad['control']['content_status']=status
            self.lab.loop.set(fixture.RUN,bad)
            self.assertEqual(self.day().status_code,503)
            self.assertEqual(self.put().status_code,503)
    def test_asgi_chunked_body_limit_and_header_hygiene(self):
        import asyncio
        self.assertEqual(self.refresh().status_code,200)
        async def asgi_call(method,path,extra_headers,chunks):
            hdrs=[(k.lower().encode(),v.encode()) for k,v in [('host',URL.removeprefix('https://')),*extra_headers]]
            scope={'type':'http','asgi':{'version':'3.0'},'http_version':'1.1','method':method,
                   'scheme':'https','path':path,'raw_path':path.encode(),'query_string':b'',
                   'headers':hdrs,'server':(URL.removeprefix('https://'),443),'client':('127.0.0.1',12345)}
            idx=0
            async def receive():
                nonlocal idx
                if idx<len(chunks):
                    c=chunks[idx];idx+=1
                    return {'type':'http.request','body':c,'more_body':idx<len(chunks)}
                return {'type':'http.disconnect'}
            out=[]
            async def send(msg):out.append(msg)
            await self.app(scope,receive,send)
            start=next(m for m in out if m['type']=='http.response.start')
            return start['status'],dict(start['headers'])
        base_write=list(self.write.items())
        base_json=[*base_write,('content-type','application/json')]
        # Multi-chunk > 8192 bytes without Content-Length -> 413
        status,hdrs=asyncio.run(asgi_call('POST','/api/private/day',base_json,[b' '*4096,b' '*4096,b'x']))
        self.assertEqual(status,413)
        self.assertIn(b'no-store',hdrs[b'cache-control'])
        # Multi-chunk <= 8192 bytes without Content-Length -> 200
        status,_=asyncio.run(asgi_call('POST','/api/private/day',base_json,[b'{"da',b'y":"2025-12-31"}']))
        self.assertEqual(status,200)
        # Duplicate/ambiguous Content-Length -> 400
        status,_=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','2'),('content-length','2')],[b'{}']))
        self.assertEqual(status,400)
        # Invalid Content-Length -> 400
        status,_=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','abc')],[b'{}']))
        self.assertEqual(status,400)
        # Content-Length smaller than actual body -> 400
        status,_=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','2')],[b'{"day":"2025-12-31"}']))
        self.assertEqual(status,400)
        # Declared small but actual > 8192 -> 413
        status,_=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','10')],[b'a'*8193]))
        self.assertEqual(status,413)
        # Unexpected body on GET /api/private/session -> 400 (with and without Content-Length)
        status,_=asyncio.run(asgi_call('GET','/api/private/session',list(self.header.items()),[b'x']))
        self.assertEqual(status,400)
        status,_=asyncio.run(asgi_call('GET','/api/private/session',[*self.header.items(),('content-length','1')],[b'x']))
        self.assertEqual(status,400)
        # Unexpected body on bodyless POST /api/private/refresh -> 400, zero new provider calls
        calls_before=len(self.lab.session.calls)
        status,_=asyncio.run(asgi_call('POST','/api/private/refresh',base_write,[b'x']))
        self.assertEqual(status,400)
        status,_=asyncio.run(asgi_call('POST','/api/private/refresh',[*base_write,('content-length','1')],[b'x']))
        self.assertEqual(status,400)
        self.assertEqual(len(self.lab.session.calls),calls_before)
        # Transfer-Encoding rejected on GET and POST -> 413
        status,_=asyncio.run(asgi_call('GET','/api/private/session',[*self.header.items(),('transfer-encoding','chunked')],[b'']))
        self.assertEqual(status,413)
        status,_=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('transfer-encoding','chunked')],[b'{}']))
        self.assertEqual(status,413)
        # Extreme-length Content-Length returns 413/400 with security headers (no 500 ValueError)
        status,hdrs=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','9'*4301)],[b'{}']))
        self.assertEqual(status,413)
        self.assertIn(b'no-store',hdrs[b'cache-control'])
        status,hdrs=asyncio.run(asgi_call('POST','/api/private/day',[*base_json,('content-length','0'*5000+'1')],[b'{}']))
        self.assertEqual(status,400)
        self.assertIn(b'no-store',hdrs[b'cache-control'])
    def test_sanitized_rss_telemetry_across_lifecycle(self):
        from pulse_atlas.cloud.telemetry import RssRecorder
        events=[]
        rec=RssRecorder(sink=events.append,rss_fn=lambda:51200)
        self.lab.co.telemetry=rec
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        root=Path(temp.name);(root/'index.html').write_text('synthetic shell');(root/'assets').mkdir();(root/'assets'/'x.js').write_text('0')
        app=create_app(self.lab.co,self.verifier,origin=URL,web_root=root,telemetry=rec)
        client=TestClient(app,base_url=URL);self.addCleanup(client.close)
        # Initial import, cached refresh, day render, pin write, pin conflict, pin delete, unchanged, changed, rejected.
        self.assertEqual(client.post('/api/private/refresh',headers=self.write).status_code,200)
        self.assertEqual(client.post('/api/private/refresh',headers=self.write).status_code,200)
        self.assertEqual(client.post('/api/private/day',headers=self.write,json={'day':'2025-12-31'}).status_code,200)
        self.assertEqual(client.put('/api/private/pin',headers=self.write,json=self.p).status_code,200)
        self.assertEqual(client.put('/api/private/pin',headers=self.write,json={**self.p,'operation':'b'*32}).status_code,409)
        self.assertEqual(client.request('DELETE','/api/private/pin',headers=self.write,json={**self.p,'operation':'c'*32,'expected':1}).status_code,200)
        self.lab.t+=120;self.lab.m+=120;self.lab.session.expiry=self.lab.t+120;self.lab.session.ver=2
        self.assertEqual(client.post('/api/private/refresh',headers=self.write).status_code,200)
        self.lab.t+=120;self.lab.m+=120;self.lab.session.expiry=self.lab.t+120;self.lab.session.ver=3
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'0.031').replace(b'00:16:00',b'00:18:00')
        self.assertEqual(client.post('/api/private/refresh',headers=self.write).status_code,200)
        self.lab.t+=120;self.lab.m+=120;self.lab.session.expiry=self.lab.t+120;self.lab.session.ver=4
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'-1')
        self.assertEqual(client.post('/api/private/refresh',headers=self.write).status_code,200)
        ops=[(e['op'],e['outcome']) for e in events]
        for expected in (
            ('refresh_import','accepted'),
            ('refresh_current','current'),
            ('day_render','ok'),
            ('pin_write','ok'),
            ('pin_write','conflict'),
            ('pin_delete','ok'),
            ('refresh_unchanged','unchanged'),
            ('refresh_changed','accepted'),
            ('refresh_rejected','rejected'),
        ):
            self.assertIn(expected,ops)
        raw=json.dumps(events)
        for forbidden in (fixture.FILE,self.meter,'synthetic only',EMAIL,SUB):
            self.assertNotIn(forbidden,raw)
        for e in events:
            self.assertEqual(set(e),{'event','proc','op','outcome','ms','peak_rss_kib'})
            self.assertEqual(e['proc'],rec.proc_id)
            self.assertEqual(e['peak_rss_kib'],51200)
        with self.assertRaises(ValueError):rec.record('unknown_op')
        with self.assertRaises(ValueError):rec.record('day_render',outcome='secret_note')
