"""Offline verification of the separate administrator F06/F07 fault and sweep harness."""
from dataclasses import replace
import json,unittest,grpc,requests
from google.api_core import exceptions as api_exc
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
import test_cloud_integration as fixture
from pulse_atlas.cloud.admin_harness import (
    AmbiguousCommitInterceptor,
    CommitDelayInterceptor,
    DownstreamCommitObserver,
    InsufficientBudgetError,
    UnresolvedCleanupError,
    build_f07_admin_clients,
    _build_f07_loopback_clients,
    verify_admin_credentials,
    verify_harness_scope,
    run_sweep_drill,
    run_lost_upload_ack_drill,
    run_ambiguous_commit_drill,
    run_dispatch_cutoff_drill,
    run_authority_change_drill,
    run_f07_drill_sequence,
)
from pulse_atlas.cloud.migration import opaque
from pulse_atlas.cloud.pins import Pins,Mutation
from pulse_atlas.cloud.providers import Permit,Clock,Objects,Stop
from pulse_atlas.cloud.run_manifest import Scope,CORE
from pulse_atlas.cloud.store import Firestore,DispatchGuard

class AdminHarness(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.meter=opaque(fixture.KEY,'fixture-a','fixture-b')
        now=fixture.NOW;p=fixture.PROJECT;r=fixture.RUN
        self.base_scope=Scope(
            Permit(p,r,now+600),'123456789012','us-east1',r,'pulse-feas-'+'b'*16,r,p+'-'+'1'*16,
            'fixture-runtime@'+p+'.iam.gserviceaccount.com','fixture-reader@'+p+'.iam.gserviceaccount.com',
            fixture.FILE,r,'c'*40,'sha256:'+'d'*64,r,'e'*64,'f'*64,fixture.EPOCH,fixture.GEN,now+1200,
            'approval',CORE|{'run-admin-harness'},'0.10','0.50',now,False,False,True,True,True,
            admin_harness_email='admin@example.invalid',
        )
        # Construct Objects with the actual authorized bucket (not mutating .bucket after construction).
        self.lab.objects=Objects(self.lab.objects.http,self.base_scope.bucket,self.lab.objects.runtime)
        self.lab.co.objects=self.lab.objects
        self.auth=verify_harness_scope(self.base_scope,now)
    def test_verify_harness_scope_and_binding_enforcement(self):
        with self.assertRaises(Stop):
            verify_harness_scope(replace(self.base_scope,approved_ops=CORE),fixture.NOW)
        self.assertEqual(self.auth.mode,'standard')
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        # Mismatched database/bucket/epoch or expired auth must block mutating drills.
        for bad_auth in (
            replace(self.auth,bucket='other-bucket-name'),
            replace(self.auth,database='pulse-feas-'+'9'*16),
            replace(self.auth,epoch='9'*32),
            replace(self.auth,expires=fixture.NOW),
        ):
            with self.assertRaises(Stop):run_sweep_drill(self.lab.co,auth=bad_auth)
            with self.assertRaises(Stop):run_lost_upload_ack_drill(self.lab.co,auth=bad_auth)
        # Mismatched effective request destination path (e.g. bucket attribute edited after construction) must be rejected.
        mismatched_obj=Objects(self.lab.objects.http,'wrong-bucket-name',self.lab.objects.runtime)
        mismatched_obj.bucket=self.base_scope.bucket
        orig_obj=self.lab.co.objects
        self.lab.co.objects=mismatched_obj
        try:
            with self.assertRaises(Stop):run_sweep_drill(self.lab.co,auth=self.auth)
            with self.assertRaises(Stop):run_lost_upload_ack_drill(self.lab.co,auth=self.auth)
        finally:
            self.lab.co.objects=orig_obj
        # Distinct coordinator Clock (co.clock is not co.store.clock) must be rejected with zero writes.
        orig_clock=self.lab.co.clock
        objs_before=dict(self.lab.session.objects)
        calls_before=len(self.lab.loop.calls)
        self.lab.co.clock=Clock(self.lab.clock.permit,wall=lambda:self.lab.t,mono=lambda:self.lab.m)
        try:
            with self.assertRaises(Stop) as ctx1:run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx1.exception.args,('harness clock binding mismatch',))
            with self.assertRaises(Stop) as ctx2:run_lost_upload_ack_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx2.exception.args,('harness clock binding mismatch',))
        finally:
            self.lab.co.clock=orig_clock
        self.assertEqual(self.lab.session.objects,objs_before)
        self.assertEqual(len(self.lab.loop.calls),calls_before)
    def test_harness_authorization_expiry_mid_refresh_and_mid_sweep_blocks_writes(self):
        # Short 5s harness authorization against 600s underlying permit.
        short_auth=replace(self.auth,expires=fixture.NOW+5)
        orig_req=self.lab.session.request
        def delay_on_mint(method,url,**kw):
            if 'iamcredentials.googleapis.com' in url:
                self.lab.t+=6;self.lab.m+=6
            return orig_req(method,url,**kw)
        self.lab.session.request=delay_on_mint
        try:
            with self.assertRaises(Stop):run_lost_upload_ack_drill(self.lab.co,auth=short_auth)
        finally:
            self.lab.session.request=orig_req
        # Zero GCS objects uploaded and control never reached AUTHORIZED.
        self.assertEqual(len(self.lab.session.objects),0)
        self.assertNotEqual(self.lab.state().control.state,'AUTHORIZED')
        # Reset fresh lab for mid-sweep expiry test.
        lab2=fixture.Integration();lab2.setUp();self.addCleanup(lab2.doCleanups)
        lab2.objects=Objects(lab2.objects.http,self.base_scope.bucket,lab2.objects.runtime)
        lab2.co.objects=lab2.objects
        self.assertEqual(lab2.co.refresh(),'ACCEPTED')
        for ver,kwh,minute in ((2,b'0.031',b'18'),(3,b'0.032',b'19')):
            lab2.session.ver=ver
            lab2.session.data=fixture.DATA.replace(b'0.023',kwh).replace(b'00:16:00',b'00:'+minute+b':00')
            self.assertEqual(lab2.co.refresh(),'ACCEPTED')
        objs_before=dict(lab2.session.objects)
        short_sweep_auth=replace(self.auth,expires=lab2.t+5)
        orig_req2=lab2.session.request
        def delay_before_delete(method,url,**kw):
            if method=='GET' and url.endswith('/o'):
                lab2.t+=6;lab2.m+=6
            return orig_req2(method,url,**kw)
        lab2.session.request=delay_before_delete
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx_exp:
                run_sweep_drill(lab2.co,auth=short_sweep_auth)
            self.assertEqual(ctx_exp.exception.checkpoint['cleanup_status'],'unresolved_expired')
            self.assertTrue(ctx_exp.exception.checkpoint['ownership_confirmed'])
        finally:
            lab2.session.request=orig_req2
        # Zero unauthorized DELETE calls after harness expiry; all original 3 objects survive.
        self.assertFalse(any(m=='DELETE' for m,_,_ in lab2.session.calls))
        for name,(g,_) in objs_before.items():
            self.assertEqual(lab2.session.objects[name][0],g)
    def test_sweep_drill_preserves_preexisting_412_collision(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        target=f'{s.run}/{s.control.epoch}/{s.seq+100}'
        # Pre-existing object at proposed injection slot -> HTTP 412 -> MUST survive untouched.
        self.lab.session.seq+=1
        pre_gen=self.lab.session.seq
        pre_bytes=b'{"preexisting":"do-not-delete"}'
        self.lab.session.objects[target]=(pre_gen,pre_bytes)
        with self.assertRaises(Stop) as ctx:
            run_sweep_drill(self.lab.co,auth=self.auth)
        self.assertEqual(ctx.exception.args,('unknown probe slot already occupied',))
        self.assertEqual(self.lab.session.objects.get(target),(pre_gen,pre_bytes))
    def test_sweep_drill_preserves_foreign_object_on_ambiguous_create(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        target=f'{s.run}/{s.control.epoch}/{s.seq+100}'
        self.lab.session.seq+=1
        pre_gen=self.lab.session.seq
        pre_bytes=b'{"preexisting":"foreign-object"}'
        self.lab.session.objects[target]=(pre_gen,pre_bytes)
        orig_req=self.lab.session.request
        dropped={'done':False}
        def drop_create(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target and not dropped['done']:
                dropped['done']=True
                raise requests.ConnectionError('simulated ambiguous create over preexisting')
            return orig_req(method,url,**kw)
        self.lab.session.request=drop_create
        try:
            with self.assertRaises(Stop) as ctx:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx.exception.args,('unknown probe ownership mismatch',))
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(self.lab.session.objects.get(target),(pre_gen,pre_bytes))
    def test_sweep_drill_cleans_up_owned_probe_after_malformed_create_response(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        target=f'{s.run}/{s.control.epoch}/{s.seq+100}'
        orig_req=self.lab.session.request
        mangled={'done':False}
        def mangle_create_reply(method,url,**kw):
            p=kw.get('params') or {}
            resp=orig_req(method,url,**kw)
            if method=='POST' and p.get('name')==target and not mangled['done']:
                mangled['done']=True
                # Object was already stored in self.lab.session.objects, but reply JSON is malformed.
                return fixture.Resp(200,b'{malformed-json')
            return resp
        self.lab.session.request=mangle_create_reply
        try:
            with self.assertRaises(Stop) as ctx:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx.exception.args,('unknown probe create response invalid',))
        finally:
            self.lab.session.request=orig_req
        # Probe ownership was verified via unique payload and cleaned up automatically.
        self.assertNotIn(target,self.lab.session.objects)
    def test_sweep_drill_reconciles_uncertain_http_503_outcomes(self):
        from pulse_atlas.cloud.providers import ApiError
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        target=f'{s.run}/{s.control.epoch}/{s.seq+100}'
        orig_req=self.lab.session.request
        # 1. Applied-then-503: single POST, ownership verified, owned probe cleaned up.
        posts={'n':0}
        def applied_then_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                posts['n']+=1
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_then_503
        try:
            with self.assertRaises(Stop) as ctx:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx.exception.args,('unknown probe create uncertain HTTP failure',))
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(posts['n'],1)
        self.assertNotIn(target,self.lab.session.objects)
        # 2. Rejected-503 (never applied): single POST, 404 metadata confirms absent, zero DELETEs.
        posts['n']=0;dels={'n':0}
        def rejected_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='DELETE':dels['n']+=1
            if method=='POST' and p.get('name')==target:
                posts['n']+=1
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=rejected_503
        try:
            with self.assertRaises(ApiError):
                run_sweep_drill(self.lab.co,auth=self.auth)
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(posts['n'],1)
        self.assertEqual(dels['n'],0)
        # 3. Foreign-object + 503: ownership mismatch preserves foreign object untouched.
        self.lab.session.seq+=1
        fg=self.lab.session.seq;fb=b'{"foreign":"keep-me"}'
        self.lab.session.objects[target]=(fg,fb)
        def foreign_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=foreign_503
        try:
            with self.assertRaises(Stop) as ctx:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx.exception.args,('unknown probe ownership mismatch',))
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(self.lab.session.objects.get(target),(fg,fb))
        del self.lab.session.objects[target]
        # 4. Applied-then-503 + unavailable readback -> UnresolvedCleanupError with unresolved_readback, zero DELETEs.
        dels['n']=0
        def applied_503_unreadable(method,url,**kw):
            p=kw.get('params') or {}
            if method=='DELETE':dels['n']+=1
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='GET' and '%2F101' in url and p.get('alt')=='media':
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_503_unreadable
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx_rb:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx_rb.exception.checkpoint['cleanup_status'],'unresolved_readback')
            self.assertFalse(ctx_rb.exception.checkpoint['ownership_confirmed'])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],0)
        del self.lab.session.objects[target]
        # 5. Applied-then-503 + authorization expiry -> UnresolvedCleanupError with unresolved_expired, zero post-expiry calls.
        short_auth=replace(self.auth,expires=self.lab.t+5)
        post_exp_calls={'n':0};expired={'yes':False}
        def applied_503_then_expire(method,url,**kw):
            p=kw.get('params') or {}
            if expired['yes']:post_exp_calls['n']+=1
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                self.lab.t+=6;self.lab.m+=6;expired['yes']=True
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_503_then_expire
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx_ex:
                run_sweep_drill(self.lab.co,auth=short_auth)
            self.assertEqual(ctx_ex.exception.checkpoint['cleanup_status'],'unresolved_expired')
            self.assertFalse(ctx_ex.exception.checkpoint['ownership_confirmed'])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(post_exp_calls['n'],0)
    def test_sweep_drill_cleanup_reconciles_uncertain_delete_and_verification_503(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        target=f'{s.run}/{s.control.epoch}/{s.seq+100}'
        orig_req=self.lab.session.request
        # 1. Applied POST -> 503 -> ownership verified -> applied DELETE -> 503 -> reconciled absent, original failure preserved.
        dels={'n':0}
        def post_503_and_applied_delete_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=post_503_and_applied_delete_503
        try:
            with self.assertRaises(Stop) as ctx1:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx1.exception.args,('unknown probe create uncertain HTTP failure',))
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertNotIn(target,self.lab.session.objects)
        # 2. Applied POST -> 503 -> ownership verified -> rejected DELETE -> 503 -> UnresolvedCleanupError(still_present).
        dels['n']=0
        def post_503_and_rejected_delete_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=post_503_and_rejected_delete_503
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx2:
                run_sweep_drill(self.lab.co,auth=self.auth)
            cp2=ctx2.exception.checkpoint
            self.assertEqual(cp2['cleanup_status'],'still_present')
            self.assertTrue(cp2['ownership_confirmed'])
            self.assertEqual(cp2['owned_generation'],cp2['observed_generation'])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertIn(target,self.lab.session.objects)
        del self.lab.session.objects[target]
        # 3. Applied POST -> 503 -> successful DELETE -> verification GET 503 -> UnresolvedCleanupError(unresolved_verification).
        dels['n']=0;deleted={'yes':False}
        def post_503_delete_ok_verify_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1;deleted['yes']=True
                return orig_req(method,url,**kw)
            if method=='GET' and '%2F101' in url and deleted['yes']:
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=post_503_delete_ok_verify_503
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx3:
                run_sweep_drill(self.lab.co,auth=self.auth)
            cp3=ctx3.exception.checkpoint
            self.assertEqual(cp3['cleanup_status'],'unresolved_verification')
            self.assertTrue(cp3['ownership_confirmed'])
            self.assertIsInstance(cp3['owned_generation'],int)
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertNotIn(target,self.lab.session.objects)
        # 4. Authorization expiry during cleanup reconciliation -> UnresolvedCleanupError(unresolved_expired), zero post-expiry calls.
        short_auth=replace(self.auth,expires=self.lab.t+5)
        dels['n']=0;post_exp={'n':0};expired={'yes':False}
        def expire_after_delete_503(method,url,**kw):
            p=kw.get('params') or {}
            if expired['yes']:post_exp['n']+=1
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                orig_req(method,url,**kw)
                self.lab.t+=6;self.lab.m+=6;expired['yes']=True
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=expire_after_delete_503
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx4:
                run_sweep_drill(self.lab.co,auth=short_auth)
            cp4=ctx4.exception.checkpoint
            self.assertEqual(cp4['cleanup_status'],'unresolved_expired')
            self.assertTrue(cp4['ownership_confirmed'])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertEqual(post_exp['n'],0)
        # 5. Foreign replacement generation during reconciliation -> owned_gen confirmed 404/notFound, foreign object untouched, single DELETE.
        dels['n']=0;deleted_gens=[];foreign_holder={}
        def foreign_replacement_after_delete(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                deleted_gens.append(p.get('generation'))
                orig_req(method,url,**kw)
                # Foreign writer creates a new generation at the same name immediately after owned_gen was deleted.
                self.lab.session.seq+=1
                fg=self.lab.session.seq;fb=b'{"foreign":"replacement"}'
                self.lab.session.objects[target]=(fg,fb)
                foreign_holder['pair']=(fg,fb)
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=foreign_replacement_after_delete
        try:
            with self.assertRaises(Stop) as ctx5:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx5.exception.args,('unknown probe create uncertain HTTP failure',))
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertNotEqual(deleted_gens[0],str(foreign_holder['pair'][0]))
        self.assertEqual(self.lab.session.objects.get(target),foreign_holder['pair'])
        del self.lab.session.objects[target]
        # 6. Foreign replacement where owned_gen metadata still responds 200 -> UnresolvedCleanupError(still_present), foreign untouched.
        dels['n']=0;deleted_gens.clear();foreign_holder.clear();owned_holder={}
        def foreign_replacement_with_archived_owned_gen(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                owned_holder['pair']=self.lab.session.objects[target]
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                deleted_gens.append(p.get('generation'))
                orig_req(method,url,**kw)
                self.lab.session.seq+=1
                fg=self.lab.session.seq;fb=b'{"foreign":"replacement2"}'
                self.lab.session.objects[target]=(fg,fb)
                foreign_holder['pair']=(fg,fb)
                return fixture.Session.err(503,'backendError')
            if method=='GET' and '%2F101' in url and p.get('generation')==str(owned_holder.get('pair',(None,))[0]) and 'pair' in foreign_holder:
                og,ob=owned_holder['pair']
                return fixture.Resp(200,json.dumps({'name':target,'generation':str(og),'size':str(len(ob)),'contentType':'application/json'}).encode())
            return orig_req(method,url,**kw)
        self.lab.session.request=foreign_replacement_with_archived_owned_gen
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx6:
                run_sweep_drill(self.lab.co,auth=self.auth)
            cp6=ctx6.exception.checkpoint
            self.assertEqual(cp6['cleanup_status'],'still_present')
            self.assertEqual(cp6['owned_generation'],owned_holder['pair'][0])
            self.assertEqual(cp6['observed_generation'],owned_holder['pair'][0])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertNotEqual(deleted_gens[0],str(foreign_holder['pair'][0]))
        self.assertEqual(self.lab.session.objects.get(target),foreign_holder['pair'])
        del self.lab.session.objects[target]
        # 7. Absent live object (unversioned GET -> 404/notFound) with surviving noncurrent owned_gen (M05) -> still_present, single DELETE.
        dels['n']=0;owned_holder.clear();archived={'yes':False}
        def absent_live_but_surviving_noncurrent_gen(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                owned_holder['pair']=self.lab.session.objects[target]
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1
                # Live object removed, but noncurrent generation remains readable under GCS Object Versioning.
                del self.lab.session.objects[target]
                archived['yes']=True
                return fixture.Session.err(503,'backendError')
            if method=='GET' and '%2F101' in url and archived['yes']:
                og,ob=owned_holder['pair']
                if p.get('generation')==str(og):
                    return fixture.Resp(200,json.dumps({'name':target,'generation':str(og),'size':str(len(ob)),'contentType':'application/json'}).encode())
                return fixture.Session.err(404,'notFound')
            return orig_req(method,url,**kw)
        self.lab.session.request=absent_live_but_surviving_noncurrent_gen
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx7_m05:
                run_sweep_drill(self.lab.co,auth=self.auth)
            cp7_m05=ctx7_m05.exception.checkpoint
            self.assertEqual(cp7_m05['cleanup_status'],'still_present')
            self.assertTrue(cp7_m05['ownership_confirmed'])
            self.assertEqual(cp7_m05['owned_generation'],owned_holder['pair'][0])
            self.assertEqual(cp7_m05['observed_generation'],owned_holder['pair'][0])
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
        self.assertNotIn(target,self.lab.session.objects)
        # 8. Unstructured 404 during verification GET is NOT treated as confirmed absence -> UnresolvedCleanupError(unresolved_verification).
        dels['n']=0;deleted={'yes':False}
        def unstructured_404_verify(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==target:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='DELETE' and '%2F101' in url:
                dels['n']+=1;deleted['yes']=True
                return orig_req(method,url,**kw)
            if method=='GET' and '%2F101' in url and deleted['yes']:
                return fixture.Resp(404,b'<html>proxy 404</html>')
            return orig_req(method,url,**kw)
        self.lab.session.request=unstructured_404_verify
        try:
            with self.assertRaises(UnresolvedCleanupError) as ctx7:
                run_sweep_drill(self.lab.co,auth=self.auth)
            self.assertEqual(ctx7.exception.checkpoint['cleanup_status'],'unresolved_verification')
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(dels['n'],1)
    def test_no_duplicate_test_methods_in_cloud_suites(self):
        import ast
        from pathlib import Path
        tests_dir=Path(__file__).resolve().parent
        for path in sorted(tests_dir.glob('test_cloud_*.py')):
            tree=ast.parse(path.read_text(encoding='utf-8'),filename=str(path))
            for node in tree.body:
                if isinstance(node,ast.ClassDef):
                    names=[n.name for n in node.body if isinstance(n,ast.FunctionDef) and n.name.startswith('test_')]
                    self.assertEqual(len(names),len(set(names)),f'duplicate test methods in {path.name}:{node.name}')
    def test_sweep_drill_reconciles_ambiguous_create_and_ambiguous_cleanup(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        for ver,kwh,minute in ((2,b'0.031',b'18'),(3,b'0.032',b'19')):
            self.lab.session.ver=ver
            self.lab.session.data=fixture.DATA.replace(b'0.023',kwh).replace(b'00:16:00',b'00:'+minute+b':00')
            self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        self.assertEqual(len(self.lab.session.objects),3)
        # Simulate both lost create reply AND lost cleanup delete reply (after server applied delete).
        self.lab.session.lost=True
        orig_req=self.lab.session.request
        del_dropped={'done':False}
        def drop_probe_delete(method,url,**kw):
            resp=orig_req(method,url,**kw)
            if method=='DELETE' and '%2F103' in url and not del_dropped['done']:
                del_dropped['done']=True
                raise requests.ConnectionError('simulated lost delete reply')
            return resp
        self.lab.session.request=drop_probe_delete
        try:
            res=run_sweep_drill(self.lab.co,auth=self.auth)
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(res['removed'],1)
        self.assertEqual(res['second_removed'],0)
        self.assertEqual(res['unknown'],1)
        self.assertEqual(res['protected_verified'],2)
        self.assertEqual(res['retired_absent'],1)
        self.assertTrue(res['unknown_cleaned'])
        self.assertTrue(res['reconciled_unknown_create'])
        self.assertTrue(res['reconciled_unknown_cleanup'])
        self.assertEqual(len(self.lab.session.objects),2)
    def test_lost_upload_ack_drill_single_post_reconciles(self):
        res=run_lost_upload_ack_drill(self.lab.co,auth=self.auth)
        self.assertEqual(res['result'],'ACCEPTED')
        self.assertEqual(res['upload_posts'],1)
        self.assertEqual(res['accepted_version'],1)
        self.assertEqual(res['generation'],1)
    def test_ambiguous_commit_drill_after_and_before_apply(self):
        interceptor=AmbiguousCommitInterceptor()
        channel=grpc.insecure_channel(self.lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        self.lab.loop.channels.append(channel)
        guarded=grpc.intercept_channel(channel,DispatchGuard(),interceptor)
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=guarded))
        store=Firestore(client,self.lab.clock,fixture.RUN,fixture.FILE,fixture.EPOCH,fixture.GEN)
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s0=store.read(fixture.NOW+600)[0]
        s1=replace(s0,serial=s0.serial+1)
        after=run_ambiguous_commit_drill(store,auth=self.auth,old_state=s0,new_state=s1,cutoff=fixture.NOW+600,interceptor=interceptor,mode='after')
        self.assertEqual(after['commit_calls'],1)
        self.assertTrue(after['update_ok'])
        self.assertTrue(after['state_matches_new'])
        s2=replace(s1,serial=s1.serial+1)
        before=run_ambiguous_commit_drill(store,auth=self.auth,old_state=s1,new_state=s2,cutoff=fixture.NOW+600,interceptor=interceptor,mode='before')
        self.assertEqual(before['commit_calls'],1)
        self.assertFalse(before['update_ok'])
        self.assertTrue(before['ambiguous'])
        self.assertTrue(before['state_matches_old'])
    def test_dispatch_cutoff_drill_verifies_specific_reason_and_rejects_false_positives(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        lab=self.lab
        def adv(sec):
            lab.t+=sec;lab.m+=sec
        channel=grpc.insecure_channel(lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        lab.loop.channels.append(channel)
        with _build_f07_loopback_clients(
            auth=self.auth,clock=lab.clock,base_channel=channel,
            verified_principal=self.auth.admin_harness_email,sleep_fn=adv,
        ) as ctx:
            m=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Cooking','synthetic',0,'a'*32,fixture.EPOCH,False)
            res=run_dispatch_cutoff_drill(
                ctx.store,ctx.pins,auth=self.auth,state=s,mutation=m,cutoff=int(lab.t)+8,
                delay_interceptor=ctx.delay_interceptor,downstream_observer=ctx.downstream_observer,eligible=True,
            )
            self.assertTrue(res['blocked'])
            self.assertEqual(res['reason'],'pin dispatch cutoff')
            self.assertEqual(res['delay_fired'],1)
            self.assertEqual(res['downstream_commits'],0)
            self.assertTrue(res['rolled_back'])
            self.assertEqual(res['drained_seconds'],0.0)
            self.assertTrue(res['receipt_absent'])
            self.assertTrue(res['day_unchanged'])
            self.assertTrue(res['state_unchanged'])
            self.assertEqual(lab.loop.tx,{})
            bad_epoch=replace(m,operation='c'*32,epoch='9'*32)
            with self.assertRaises(Stop):
                run_dispatch_cutoff_drill(
                    ctx.store,ctx.pins,auth=self.auth,state=s,mutation=bad_epoch,cutoff=int(lab.t)+8,
                    delay_interceptor=ctx.delay_interceptor,downstream_observer=ctx.downstream_observer,eligible=True,
                )
            # Unwired interceptors on an ordinary store client MUST fail before calling pins.mutate (zero commits).
            unwired_delay=CommitDelayInterceptor(sleep_fn=adv)
            unwired_obs=DownstreamCommitObserver()
            commits_before=len(lab.loop.calls)
            with self.assertRaises(Stop):
                run_dispatch_cutoff_drill(
                    self.lab.store,Pins(self.lab.store),auth=self.auth,state=s,mutation=replace(m,operation='d'*32),
                    cutoff=int(lab.t)+8,delay_interceptor=unwired_delay,downstream_observer=unwired_obs,eligible=True,
                )
            self.assertEqual(len(lab.loop.calls),commits_before)
        # Broken/no-op sleep fails closed BEFORE forwarding to DispatchGuard / wire (zero downstream commits, tx rolled back).
        channel2=grpc.insecure_channel(lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        lab.loop.channels.append(channel2)
        with _build_f07_loopback_clients(
            auth=self.auth,clock=lab.clock,base_channel=channel2,
            verified_principal=self.auth.admin_harness_email,sleep_fn=lambda _s:None,
        ) as bad_ctx:
            commits_before=len(lab.loop.calls)
            with self.assertRaises(Stop):
                run_dispatch_cutoff_drill(
                    bad_ctx.store,bad_ctx.pins,auth=self.auth,state=s,mutation=replace(m,operation='f'*32),
                    cutoff=int(lab.t)+8,delay_interceptor=bad_ctx.delay_interceptor,
                    downstream_observer=bad_ctx.downstream_observer,eligible=True,
                )
            self.assertEqual(bad_ctx.downstream_observer.downstream_commits,0)
            self.assertEqual(len(lab.loop.calls),commits_before)
            self.assertEqual(lab.loop.tx,{})
    def test_f07_live_runner_rehearsal_sequence_rollback_and_drain_fallback(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        lab=self.lab
        def adv(sec):
            lab.t+=sec;lab.m+=sec
        drains=[]
        channel=grpc.insecure_channel(lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        lab.loop.channels.append(channel)
        with _build_f07_loopback_clients(
            auth=self.auth,clock=lab.clock,base_channel=channel,
            verified_principal=self.auth.admin_harness_email,sleep_fn=adv,
        ) as ctx:
            report=run_f07_drill_sequence(
                ctx,auth=self.auth,meter=self.meter,anchor_utc='2026-01-01T00:00:00+00:00',
                drain_sleep=lambda s:drains.append(s),
            )
            self.assertEqual(report['status'],'PASS')
            self.assertEqual(report['verified_principal'],self.auth.admin_harness_email)
            self.assertEqual(report['authority_change']['reason'],'authority changed')
            self.assertEqual(report['ambiguous_after']['downstream_commits'],1)
            self.assertTrue(report['ambiguous_after']['state_matches_new'])
            self.assertEqual(report['ambiguous_before']['downstream_commits'],0)
            self.assertTrue(report['ambiguous_before']['rolled_back'])
            self.assertEqual(report['ambiguous_before']['drained_seconds'],0.0)
            self.assertTrue(report['ambiguous_before']['state_matches_old'])
            self.assertEqual(report['dispatch_cutoff']['reason'],'pin dispatch cutoff')
            self.assertEqual(report['dispatch_cutoff']['delay_fired'],1)
            self.assertEqual(report['dispatch_cutoff']['downstream_commits'],0)
            self.assertTrue(report['dispatch_cutoff']['rolled_back'])
            self.assertEqual(report['dispatch_cutoff']['drained_seconds'],0.0)
            self.assertEqual(drains,[])
            self.assertEqual(lab.loop.tx,{})
            # Verify fallback 65s drain when explicit Rollback fails (no blind write retry).
            orig_rb=ctx.store.client.rollback
            def fail_rb(**_kw):
                raise api_exc.ServiceUnavailable('simulated rollback failure')
            ctx.store.client.rollback=fail_rb
            try:
                s_now=ctx.store.read(fixture.NOW+600)[0]
                s_next=replace(s_now,serial=s_now.serial+1)
                before_res=run_ambiguous_commit_drill(
                    ctx.store,auth=self.auth,old_state=s_now,new_state=s_next,cutoff=fixture.NOW+600,
                    interceptor=ctx.ambiguous_interceptor,mode='before',
                    downstream_observer=ctx.downstream_observer,
                    drain_sleep=lambda s:drains.append(s),drain_seconds=65.0,
                )
                self.assertFalse(before_res['rolled_back'])
                self.assertEqual(before_res['drained_seconds'],65.0)
                self.assertEqual(before_res['downstream_commits'],0)
                self.assertEqual(drains,[65.0])
            finally:
                ctx.store.client.rollback=orig_rb
            # Hard reserve floor cannot be lowered to 30 or 120 when two 65s drains + cutoff + margin require 158s.
            for bad_min in (30,120):
                with self.assertRaises(Stop):
                    run_f07_drill_sequence(
                        ctx,auth=self.auth,meter=self.meter,anchor_utc='2026-01-01T00:00:00+00:00',
                        min_lease_remaining=bad_min,
                    )
            with self.assertRaises(Stop):
                run_f07_drill_sequence(
                    ctx,auth=self.auth,meter=self.meter,anchor_utc='2026-01-01T00:00:00+00:00',
                    drain_seconds=10.0,
                )
            # Tight auth/permit expiry triggers BLOCKED even when lease is still fresh.
            tight_auth=replace(self.auth,expires=int(lab.t)+140)
            commits_before=len(lab.loop.calls)
            with self.assertRaises(InsufficientBudgetError) as ctx_tight:
                run_f07_drill_sequence(ctx,auth=tight_auth,meter=self.meter,anchor_utc='2026-01-01T00:00:00+00:00')
            self.assertEqual(ctx_tight.exception.status,'BLOCKED')
            self.assertEqual(ctx_tight.exception.report['status'],'BLOCKED')
            self.assertEqual(ctx_tight.exception.report['stage'],'authority_change')
            self.assertEqual(len(lab.loop.calls),commits_before)
            # Mid-sequence budget recheck blocks before Stage 2 when clock advances after Stage 1.
            orig_update=ctx.store.update
            def slow_first_update(old,new,cutoff):
                ok=orig_update(old,new,cutoff)
                lab.t+=150;lab.m+=150
                return ok
            ctx.store.update=slow_first_update
            try:
                with self.assertRaises(InsufficientBudgetError) as ctx_mid:
                    run_f07_drill_sequence(ctx,auth=self.auth,meter=self.meter,anchor_utc='2026-01-01T00:00:00+00:00')
                self.assertEqual(ctx_mid.exception.status,'BLOCKED')
                self.assertEqual(ctx_mid.exception.report['stage'],'ambiguous_after')
                self.assertIn('authority_change',ctx_mid.exception.report['completed'])
                self.assertNotIn('ambiguous_after',ctx_mid.exception.report['completed'])
            finally:
                ctx.store.update=orig_update
            # Fallback drain refuses to sleep past permit/auth expiry and reports BLOCKED.
            drains.clear()
            short_drain_auth=replace(self.auth,expires=int(lab.t)+50)
            ctx.store.client.rollback=fail_rb
            try:
                s_now=ctx.store.read(int(lab.t)+50)[0]
                s_next=replace(s_now,serial=s_now.serial+1)
                with self.assertRaises(InsufficientBudgetError) as ctx_drain:
                    run_ambiguous_commit_drill(
                        ctx.store,auth=short_drain_auth,old_state=s_now,new_state=s_next,cutoff=int(lab.t)+50,
                        interceptor=ctx.ambiguous_interceptor,mode='before',
                        downstream_observer=ctx.downstream_observer,
                        drain_sleep=lambda s:drains.append(s),drain_seconds=65.0,
                    )
                self.assertEqual(ctx_drain.exception.status,'BLOCKED')
                self.assertEqual(ctx_drain.exception.report['stage'],'lock_drain')
                self.assertEqual(drains,[])
            finally:
                ctx.store.client.rollback=orig_rb
    def test_build_f07_admin_clients_verifies_admin_principal_and_isolates_loopback(self):
        from unittest import mock
        # Production builder does not accept insecure base_channel or caller principal_verifier override.
        with self.assertRaises(TypeError):
            build_f07_admin_clients(auth=self.auth,clock=self.lab.clock,credentials=object(),base_channel=object())
        with self.assertRaises(TypeError):
            build_f07_admin_clients(
                auth=self.auth,clock=self.lab.clock,credentials=object(),
                principal_verifier=lambda _c:self.auth.admin_harness_email,
            )
        with self.assertRaises(TypeError):
            verify_admin_credentials(
                self.auth,object(),clock=self.lab.clock,
                principal_verifier=lambda _c:self.auth.admin_harness_email,
            )
        # No implicit ADC fallback.
        with self.assertRaises(Stop):
            build_f07_admin_clients(auth=self.auth,clock=self.lab.clock,credentials=None)
        fake_channel=grpc.insecure_channel(self.lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        self.lab.loop.channels.append(fake_channel)
        class FakeCreds:
            def __init__(self,token='tok-admin',sa_email=None,valid=True,on_refresh=None):
                self.valid=valid;self.token=token;self.service_account_email=sa_email
                self.refresh_calls=0;self._on_refresh=on_refresh
            def refresh(self,req):
                self.refresh_calls+=1
                if self._on_refresh:self._on_refresh(req)
                self.valid=True;self.token='tok-refreshed'
        class FakeResp:
            def __init__(self,code,payload):
                self.status_code=code;self._payload=payload
            def json(self):
                return self._payload
        # Runtime, reader, or mismatched principals from tokeninfo MUST be rejected BEFORE opening a TLS channel.
        for bad_email in (self.auth.runtime_email,self.auth.reader_email,'other-admin@example.com',''):
            with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get',return_value=FakeResp(200,{'email':bad_email,'email_verified':'true'})):
                with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                    with self.assertRaises(Stop):
                        build_f07_admin_clients(auth=self.auth,clock=self.lab.clock,credentials=FakeCreds())
                    self.assertEqual(m_tls.call_count,0)
        # Isolated loopback helper also rejects runtime/mismatched principals.
        for bad_email in (self.auth.runtime_email,self.auth.reader_email,'other@example.com'):
            with self.assertRaises(Stop):
                _build_f07_loopback_clients(
                    auth=self.auth,clock=self.lab.clock,base_channel=fake_channel,verified_principal=bad_email,
                )
        # Default tokeninfo verifier rejects unverified email and mismatched service_account_email before opening channel.
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get',return_value=FakeResp(200,{'email':self.auth.admin_harness_email,'email_verified':False})):
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                with self.assertRaises(Stop):
                    build_f07_admin_clients(auth=self.auth,clock=self.lab.clock,credentials=FakeCreds())
                self.assertEqual(m_tls.call_count,0)
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get',return_value=FakeResp(200,{'email':self.auth.admin_harness_email,'email_verified':'true'})):
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                with self.assertRaises(Stop):
                    build_f07_admin_clients(auth=self.auth,clock=self.lab.clock,credentials=FakeCreds(sa_email=self.auth.runtime_email))
                self.assertEqual(m_tls.call_count,0)
        # Expired authorization blocks BEFORE credential refresh, tokeninfo GET, or TLS channel (zero calls).
        expired_auth=replace(self.auth,expires=int(self.lab.t)+1)
        exp_creds=FakeCreds(token=None,valid=False)
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get') as m_get:
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                with self.assertRaises(Stop):
                    build_f07_admin_clients(auth=expired_auth,clock=self.lab.clock,credentials=exp_creds)
                self.assertEqual(exp_creds.refresh_calls,0)
                self.assertEqual(m_get.call_count,0)
                self.assertEqual(m_tls.call_count,0)
        # Expiry occurring during credential refresh blocks BEFORE tokeninfo GET or TLS channel.
        short_auth=replace(self.auth,expires=int(self.lab.t)+6)
        def slow_refresh(_req):
            self.lab.t+=5;self.lab.m+=5
        slow_creds=FakeCreds(token=None,valid=False,on_refresh=slow_refresh)
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get') as m_get:
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                with self.assertRaises(Stop):
                    build_f07_admin_clients(auth=short_auth,clock=self.lab.clock,credentials=slow_creds)
                self.assertEqual(slow_creds.refresh_calls,1)
                self.assertEqual(m_get.call_count,0)
                self.assertEqual(m_tls.call_count,0)
        # Expiry occurring during tokeninfo GET blocks BEFORE opening TLS channel (no false principal receipt).
        short_auth2=replace(self.auth,expires=int(self.lab.t)+6)
        def slow_tokeninfo(*_a,**_kw):
            self.lab.t+=5;self.lab.m+=5
            return FakeResp(200,{'email':self.auth.admin_harness_email,'email_verified':'true'})
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get',side_effect=slow_tokeninfo) as m_get:
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel') as m_tls:
                with self.assertRaises(Stop):
                    build_f07_admin_clients(auth=short_auth2,clock=self.lab.clock,credentials=FakeCreds())
                self.assertEqual(m_get.call_count,1)
                self.assertEqual(m_tls.call_count,0)
        # Valid tokeninfo matching auth.admin_harness_email uses bounded timeout and opens TLS channel.
        bounded_auth=replace(self.auth,expires=int(self.lab.t)+7)
        fake_channel2=grpc.insecure_channel(self.lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        with mock.patch('pulse_atlas.cloud.admin_harness.requests.Session.get',return_value=FakeResp(200,{'email':self.auth.admin_harness_email,'email_verified':'true'})) as m_get:
            with mock.patch('pulse_atlas.cloud.admin_harness.secure_authorized_channel',return_value=fake_channel2) as m_tls:
                with build_f07_admin_clients(auth=bounded_auth,clock=self.lab.clock,credentials=FakeCreds()) as ctx:
                    self.assertEqual(m_get.call_count,1)
                    to=m_get.call_args.kwargs['timeout']
                    self.assertEqual(to[0],to[1])
                    self.assertLessEqual(to[0],5.0)
                    self.assertEqual(m_tls.call_count,1)
                    args,kwargs=m_tls.call_args
                    self.assertEqual(args[2],'firestore.googleapis.com:443')
                    self.assertEqual(kwargs['options'],[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
                    self.assertEqual(ctx.verified_principal,self.auth.admin_harness_email)
                    self.assertIs(ctx.delay_interceptor.attached_channel,ctx.store.client.transport.grpc_channel)
                    self.assertIs(ctx.ambiguous_interceptor.attached_channel,ctx.store.client.transport.grpc_channel)
                    self.assertIs(ctx.downstream_observer.attached_channel,ctx.store.client.transport.grpc_channel)
    def test_f06_strict_sweep_rejects_empty_retired_and_surviving_archived_retired_generation(self):
        # 1. Single initial snapshot (empty retired, no previous) MUST be rejected before injecting any probe.
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        objs_before=dict(self.lab.session.objects)
        with self.assertRaises(Stop):
            run_sweep_drill(self.lab.co,auth=self.auth,require_clean_inventory=True)
        self.assertEqual(self.lab.session.objects,objs_before)
        # 2. Two snapshots (previous present, retired still empty) MUST also be rejected before any probe.
        self.lab.session.ver=2
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'0.031').replace(b'00:16:00',b'00:18:00')
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        objs_before2=dict(self.lab.session.objects)
        with self.assertRaises(Stop):
            run_sweep_drill(self.lab.co,auth=self.auth,require_clean_inventory=True)
        self.assertEqual(self.lab.session.objects,objs_before2)
        # 3. Third snapshot produces current=g3, previous=g2, retired=(g1,).
        self.lab.session.ver=3
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'0.032').replace(b'00:16:00',b'00:19:00')
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        retired_name=s.retired[0]
        retired_gen,retired_bytes=self.lab.session.objects[retired_name]
        # Stray unexpected object before sweep is rejected.
        stray=f'{s.run}/{s.control.epoch}/{s.seq+50}'
        self.lab.session.objects[stray]=(99,b'{"stray":true}')
        with self.assertRaises(Stop):
            run_sweep_drill(self.lab.co,auth=self.auth,require_clean_inventory=True)
        del self.lab.session.objects[stray]
        # 4. Surviving archived/noncurrent retired generation (unversioned 404, generation-pinned 200) MUST fail F06.
        orig_req=self.lab.session.request
        def archived_retired_gen(method,url,**kw):
            p=kw.get('params') or {}
            if method=='GET' and retired_name.rsplit('/',1)[1] in url and p.get('generation')==str(retired_gen):
                if retired_name not in self.lab.session.objects:
                    return fixture.Resp(200,json.dumps({'name':retired_name,'generation':str(retired_gen),'size':str(len(retired_bytes)),'contentType':'application/json'}).encode())
            return orig_req(method,url,**kw)
        self.lab.session.request=archived_retired_gen
        try:
            with self.assertRaises(Stop):
                run_sweep_drill(self.lab.co,auth=self.auth,require_clean_inventory=True)
        finally:
            self.lab.session.request=orig_req
        # Re-establish a clean 3-snapshot state with retired object and verify strict F06 PASS.
        self.lab.session.ver=4
        self.lab.session.data=fixture.DATA.replace(b'0.023',b'0.033').replace(b'00:16:00',b'00:20:00')
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        res=run_sweep_drill(self.lab.co,auth=self.auth,require_clean_inventory=True)
        self.assertTrue(res['final_inventory_verified'])
        self.assertEqual(res['retired_generations_verified'],1)
        self.assertEqual(res['removed'],1)
        self.assertEqual(res['second_removed'],0)
        self.assertEqual(len(self.lab.session.objects),2)
    def test_authority_change_drill_verifies_specific_reason_and_rejects_false_positives(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s0=self.lab.state()
        s1=replace(s0,serial=s0.serial+1)
        pins=Pins(self.lab.store)
        m=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Cooking','synthetic',0,'b'*32,fixture.EPOCH,False)
        res=run_authority_change_drill(self.lab.store,pins,auth=self.auth,state=s0,updated_state=s1,mutation=m,cutoff=fixture.NOW+600,eligible=True)
        self.assertTrue(res['rejected'])
        self.assertEqual(res['reason'],'authority changed')
        self.assertTrue(res['receipt_absent'])
        self.assertTrue(res['day_unchanged'])
        self.assertEqual(res['authority_serial'],s1.serial)
        s2=replace(s1,serial=s1.serial+1)
        m2=replace(m,operation='e'*32)
        with self.assertRaises(Stop):
            run_authority_change_drill(self.lab.store,pins,auth=self.auth,state=s1,updated_state=s2,mutation=m2,cutoff=fixture.NOW+1,eligible=True)
