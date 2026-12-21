"""Network only on localhost to the actual SDK wire fixture. Google HTTP faked."""
from dataclasses import asdict,replace
import json
import unittest
import hashlib
import grpc,requests
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
from pulse_atlas.cloud.contract import Control
from pulse_atlas.cloud.providers import Permit,Clock,Token,Http,Reader,Objects,Stop,Ambiguous
from pulse_atlas.cloud.store import Firestore,State,DispatchGuard
from pulse_atlas.cloud.coordinator import Coordinator,digest
from pulse_atlas.cloud.migration import opaque
import cloud_wire_fixture as fixture
PROJECT='demo-pulse-local'
RUN='pulse-feas-'+'1'*16
EPOCH='2'*32
GEN='3'*32
FILE='synthetic-file-only'
KEY=b'x'*32
H='account_number,service_point_number,start_time,end_time,kwh,collected_at_utc,data_type\n'
DATA=(H+'fixture-a,fixture-b,2026-01-01T00:00:00+00:00,2026-01-01T00:15:00+00:00,0.023,2026-01-01T00:16:00+00:00,near_real_time_unverified\n').encode()
NOW=1797850000

class Resp:
    def __init__(self,status,body,headers=None):
        self.status_code=status;self.body=body;self.headers=headers or {}
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def iter_content(self,chunk_size):yield self.body

class Session:
    def __init__(self):
        self.data=DATA;self.ver=1;self.objects={};self.seq=0;self.calls=[]
        self.expiry=NOW+120;self.fault=None;self.meta_fault=None;self.lost=False
    @staticmethod
    def js(value,status=200):return Resp(status,json.dumps(value).encode())
    @staticmethod
    def err(status,reason):return Session.js({'error':{'code':status,'errors':[{'reason':reason}]}},status)
    def request(self,method,url,**kw):
        p=kw.get('params') or {};self.calls.append((method,url,p))
        assert not kw['allow_redirects'] and kw['stream']
        if 'iamcredentials.googleapis.com' in url:
            assert method=='POST' and json.loads(kw['data'])=={'scope':['https://www.googleapis.com/auth/drive.readonly'],'lifetime':'120s'}
            from datetime import datetime,timezone
            return self.js({'accessToken':'synthetic-reader-token','expireTime':datetime.fromtimestamp(self.expiry,timezone.utc).isoformat().replace('+00:00','Z')})
        if 'www.googleapis.com' in url:
            assert method=='GET' and url.endswith('/'+FILE)
            assert kw['headers']['Authorization']=='Bearer synthetic-reader-token'
            if p.get('alt')=='media':
                if self.fault:
                    f,self.fault=self.fault,None
                    return f
                return Resp(200,self.data)
            meta={'id':FILE,'version':str(self.ver),'size':str(len(self.data)),'modifiedTime':'2026-01-01T00:00:00Z','mimeType':'text/csv','trashed':False,'capabilities':{'canDownload':True},'sha256Checksum':digest(self.data),'md5Checksum':hashlib.md5(self.data).hexdigest()}
            if self.meta_fault:meta.update(self.meta_fault)
            return self.js(meta)
        assert 'storage.googleapis.com' in url
        from urllib.parse import unquote
        if method=='POST':
            assert '/upload/storage/v1/' in url and p['ifGenerationMatch']=='0'
            n=p['name'];assert n.startswith(RUN+'/'+EPOCH+'/')
            if n in self.objects:return self.err(412,'conditionNotMet')
            self.seq+=1;self.objects[n]=(self.seq,kw['data'])
            if self.lost:
                self.lost=False
                raise requests.ConnectionError('lost response')
            return self.info(n)
        if url.endswith('/o'):
            assert method=='GET' and p['prefix']==RUN+'/'+EPOCH+'/'
            return self.js({'items':[{'name':n,'generation':str(g)} for n,(g,_) in self.objects.items()]})
        name=unquote(url.split('/o/',1)[1]);obj=self.objects.get(name)
        if not obj:return self.err(404,'notFound')
        g,data=obj
        if p.get('generation') not in (None,str(g)):return self.err(404,'notFound')
        if method=='DELETE':
            assert p['generation']==p['ifGenerationMatch']==str(g)
            del self.objects[name];return Resp(204,b'')
        if p.get('alt')=='media':assert p['generation']==p['ifGenerationMatch']==str(g);return Resp(200,data)
        return self.info(name)
    def info(self,n):
        g,b=self.objects[n]
        return self.js({'name':n,'generation':str(g),'size':str(len(b)),'contentType':'application/json'})

class Integration(unittest.TestCase):
    def setUp(self):
        self.t=NOW;self.m=0
        permit=Permit(PROJECT,RUN,NOW+600);self.clock=Clock(permit,wall=lambda:self.t,mono=lambda:self.m)
        self.session=Session();http=Http(self.clock,self.session)
        self.reader=Reader(http,'fixture-reader@'+PROJECT+'.iam.gserviceaccount.com',FILE,lambda:Token('runtime-fixture',NOW+600))
        self.objects=Objects(http,'fixture-bucket',lambda:Token('runtime-fixture',NOW+600))
        fixture.DB='projects/'+PROJECT+'/databases/'+RUN
        fixture.PREFIX=fixture.DB+'/documents/pulse_feasibility_runs/'
        initial=State(RUN,0,Control(epoch=EPOCH,generation=GEN,file_id=FILE))
        self.loop=fixture.Loop(asdict(initial));self.loop.set(RUN,asdict(initial))
        self.addCleanup(self.loop.close)
        channel=grpc.insecure_channel(self.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        self.loop.channels.append(channel)
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(channel,DispatchGuard())))
        self.store=Firestore(client,self.clock,RUN,FILE,EPOCH,GEN)
        self.co=Coordinator(self.store,self.reader,self.objects,key=KEY,expected_key_hash=digest(KEY),baseline_digest=digest(DATA),approved_meters={opaque(KEY,'fixture-a','fixture-b')})
    def state(self):return self.store.read(NOW+600)[0]
    def test_full_vertical_slice(self):
        self.assertEqual(self.co.refresh(),'ACCEPTED')
        s=self.state();self.assertEqual(s.control.accepted_version,1)
        self.assertEqual(s.current.generation,1);self.assertIsNone(s.active)
        normalized=self.session.objects[s.current.name][1]
        self.assertNotIn(b'fixture-a',normalized);self.assertNotIn(b'fixture-b',normalized)
        self.assertEqual(len(self.loop.calls),5)
    def test_unchanged_no_second_upload(self):
        self.co.refresh();self.session.ver=2
        self.assertEqual(self.co.refresh(),'UNCHANGED_CONTENT')
        self.assertEqual(self.state().current.version,2)
        self.assertEqual(len(self.session.objects),1)
    def test_changed_provisional_and_cleanup(self):
        self.co.refresh()
        for i in (2,3):
            self.session.ver=i
            self.session.data=DATA.replace(b'0.023',b'0.031').replace(b'00:16:00',f'00:1{6+i}:00'.encode())
            if i==3:self.session.data=DATA.replace(b'0.023',b'0.032').replace(b'00:16:00',b'00:19:00')
            self.assertEqual(self.co.refresh(),'ACCEPTED')
        self.assertEqual(len(self.session.objects),3)
        self.assertEqual(self.co.sweep()['removed'],1)
        self.assertEqual(len(self.session.objects),2)
    def test_lost_upload_reply(self):
        self.session.lost=True
        self.assertEqual(self.co.refresh(),'ACCEPTED')
        self.assertEqual(sum(method=='POST' and 'storage.googleapis.com' in url for method,url,p in self.session.calls),1)
    def test_wrong_source_stops_media(self):
        self.session.meta_fault={'id':'other-file'}
        self.assertEqual(self.co.refresh(),'DENIED')
        self.assertFalse(any(p.get('alt')=='media' for _,_,p in self.session.calls))
        self.assertFalse(self.session.objects)
    def test_401_same_reader_once(self):
        self.session.fault=Session.err(401,'authError')
        self.assertEqual(self.co.refresh(),'ACCEPTED')
        self.assertEqual(sum('iamcredentials' in url for _,url,_ in self.session.calls),2)
    def test_truncated_media(self):
        self.session.fault=Resp(200,DATA[:-2])
        self.assertEqual(self.co.refresh(),'UNVERIFIED');self.assertFalse(self.session.objects)
        self.assertEqual(self.state().control.highest,1)
    def test_wrong_baseline_no_upload(self):
        self.co.baseline='0'*64
        self.assertEqual(self.co.refresh(),'CONTENT_REJECTED')
        self.assertFalse(self.session.objects)
    def test_wrong_identity_no_provider(self):
        data=asdict(self.state());data['control']['file_id']='wrong'
        self.loop.set(RUN,data)
        with self.assertRaises(Stop):self.co.refresh()
        self.assertFalse(self.session.calls)
    def test_invalid_clock(self):
        self.t+=3
        with self.assertRaises(Stop):self.co.refresh()
        self.assertFalse(self.session.calls)

    def test_oversized_high_water_cannot_be_reused(self):
        from pulse_atlas.cloud.contract import MAX_BYTES
        self.session.meta_fault={'size':str(MAX_BYTES+1)}
        self.assertEqual(self.co.refresh(),'UNVERIFIED')
        self.assertEqual(self.state().control.highest,1)
        self.session.meta_fault=None
        self.assertEqual(self.co.refresh(),'DENIED')
        self.assertFalse(self.session.objects)
    def test_lost_barrier_ack(self):
        self.loop.fault='lost'
        self.assertEqual(self.co.refresh(),'ACCEPTED')
        self.assertEqual(self.state().control.accepted_version,1)
    def test_no_barrier_no_provider(self):
        self.loop.fault='before'
        with self.assertRaises((Stop,Ambiguous)):self.co.refresh()
        self.assertFalse(self.session.calls)
    def test_invalid_current_ref_blocks_cleanup(self):
        self.co.refresh()
        data=asdict(self.state());data['current']=None
        self.loop.set(RUN,data)
        with self.assertRaises(Stop):self.co.sweep()
        self.assertEqual(len(self.session.objects),1)
    def test_cache_tamper_stops_promotion(self):
        self.co.refresh()
        s=self.state()
        g,b=self.session.objects[s.current.name]
        self.session.objects[s.current.name]=(g,b+b' ')
        self.session.ver=2
        with self.assertRaises(Stop):self.co.refresh()
        self.assertEqual(self.state().control.accepted_version,1)
    def test_expired_run_no_provider(self):
        self.t+=601;self.m+=601
        with self.assertRaises(Stop):self.co.refresh()
        self.assertFalse(self.session.calls)

    def test_runtime_identity_uses_exact_project_and_email(self):
        from pulse_atlas.cloud.runtime import MetadataIdentity
        email='fixture-runtime@'+PROJECT+'.iam.gserviceaccount.com'
        class Metadata:
            def __init__(self):self.calls=[]
            def get(self,url,**kw):
                self.calls.append(url)
                assert kw['headers']['Metadata-Flavor']=='Google' and kw['allow_redirects'] is False
                return Resp(200,b'wrong-project',{'Metadata-Flavor':'Google'})
        session=Metadata();identity=MetadataIdentity(self.clock,email,session)
        with self.assertRaises(Stop):identity.verify()
        with self.assertRaises(Stop):identity.token()
        self.assertEqual(len(session.calls),1)
