"""End-to-end two-database offline verification of admin copy-forward recovery (B06/F10)."""
from dataclasses import replace
import json,unittest,grpc,requests
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
import cloud_wire_fixture as wire
import test_cloud_integration as fixture
from pulse_atlas.cloud.admin_recovery import (
    PartialRecoveryError,
    authorize_recovery,
    inventory_digest,
    capture_nonrollback_evidence,
    execute_recovery_copy_forward,
    reopen_recovery,
)
from pulse_atlas.cloud.contract import effective
from pulse_atlas.cloud.coordinator import Coordinator,digest
from pulse_atlas.cloud.migration import opaque
from pulse_atlas.cloud.pins import Pins,Mutation,hashtext
from pulse_atlas.cloud.providers import Permit,Objects,Stop
from pulse_atlas.cloud.run_manifest import Scope,CORE
from pulse_atlas.cloud.store import Firestore,DispatchGuard

RESTORE_DB='pulse-feas-'+'9'*16
NEW_EPOCH='f'*32

class AdminRecovery(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.meter=opaque(fixture.KEY,'fixture-a','fixture-b')
        self.pins=Pins(self.lab.store)
        now=fixture.NOW;p=fixture.PROJECT;r=fixture.RUN
        bucket_name=p+'-'+'1'*16
        self.lab.objects=Objects(self.lab.objects.http,bucket_name,self.lab.objects.runtime)
        self.lab.co.objects=self.lab.objects
        self.lab.session.data=(
            fixture.H
            +'fixture-a,fixture-b,2026-01-01T00:00:00+00:00,2026-01-01T00:15:00+00:00,0.023,2026-01-01T00:16:00+00:00,near_real_time_unverified\n'
            +'fixture-a,fixture-b,2026-01-01T00:15:00+00:00,2026-01-01T00:30:00+00:00,0.025,2026-01-01T00:31:00+00:00,near_real_time_unverified\n'
            +'fixture-a,fixture-b,2026-01-01T12:00:00+00:00,2026-01-01T12:15:00+00:00,0.030,2026-01-01T12:16:00+00:00,near_real_time_unverified\n'
        ).encode()
        self.lab.co.baseline=digest(self.lab.session.data)
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        cutoff=fixture.NOW+600
        self.op_live='1'*32;self.op_del_create='2'*32;self.op_del_remove='3'*32;self.op_day2='4'*32
        m_live=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Cooking','keep me',0,self.op_live,fixture.EPOCH,False)
        m_del_1=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Laundry','delete me',0,self.op_del_create,fixture.EPOCH,False)
        m_del_2=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Laundry','',1,self.op_del_remove,fixture.EPOCH,True)
        m_day2=Mutation(self.meter,'2026-01-01T12:00:00+00:00','Other','second day',0,self.op_day2,fixture.EPOCH,False)
        for m in (m_live,m_del_1,m_del_2,m_day2):
            self.assertEqual(self.pins.mutate(s,m,cutoff,eligible=True)['outcome'],'APPLIED')
        rec_ops=CORE|{'fence-old-runtime','initialize-recovery-epoch','copy-verified-cache','reopen-recovery','restore-point-in-time-clone'}
        self.rec_scope=Scope(
            Permit(p,r,now+600),'123456789012','us-east1',RESTORE_DB,RESTORE_DB,RESTORE_DB,bucket_name,
            'fixture-runtime@'+p+'.iam.gserviceaccount.com','fixture-reader@'+p+'.iam.gserviceaccount.com',
            fixture.FILE,r,'c'*40,'sha256:'+'d'*64,r,digest(fixture.KEY),self.lab.co.baseline,NEW_EPOCH,fixture.GEN,now+1200,
            'recovery approval',rec_ops,'0.10','0.50',now,False,False,True,True,True,
            recovery_mode=True,prior_epoch=fixture.EPOCH,prior_service=r,old_runtime_fenced=True,
        )
        self.auth=authorize_recovery(self.rec_scope,now)
    def _clone_restore_loop(self):
        restore_db_path=f'projects/{fixture.PROJECT}/databases/{RESTORE_DB}'
        restore_prefix=restore_db_path+'/documents/pulse_feasibility_runs/'
        src_prefix=self.lab.loop._prefix()
        clone=wire.Loop({'placeholder':True},db=restore_db_path,prefix=restore_prefix)
        self.addCleanup(clone.close)
        clone.docs.clear()
        for name,doc in self.lab.loop.docs.items():
            if not name.startswith(src_prefix):continue
            rel=name[len(src_prefix):]
            clone.set(rel,json.loads(doc.fields['v'].string_value))
        channel=grpc.insecure_channel(clone.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        clone.channels.append(channel)
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(channel,DispatchGuard())))
        restore_store=Firestore(client,self.lab.clock,RESTORE_DB,fixture.FILE,NEW_EPOCH,fixture.GEN)
        return clone,restore_store
    def test_full_copy_forward_enumerates_all_days_installs_reopens_and_serves(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        self.assertEqual([d['day'] for d in baseline.day_docs],['2025-12-31','2026-01-01'])
        owner_note_digest=inventory_digest(baseline.day_docs)
        clone,restore_store=self._clone_restore_loop()
        res=execute_recovery_copy_forward(
            auth=self.auth,baseline=baseline,restore_store=restore_store,objects=self.lab.objects,
            key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
            expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
            old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
        )
        self.assertEqual(res.cache_name,f'{fixture.RUN}/{NEW_EPOCH}/1')
        self.assertEqual(res.copied_days,2)
        self.assertEqual(res.locked_state.control.state,'RECOVERY_LOCKED')
        self.assertIsNone(res.locked_state.control.lease)
        self.assertFalse(effective(res.locked_state.control,self.lab.t))
        restore_pins=Pins(restore_store)
        for op in (self.op_live,self.op_del_create,self.op_del_remove,self.op_day2):
            self.assertIsNone(restore_pins.read(restore_pins.path('receipts',hashtext(NEW_EPOCH,op)),cutoff)[0])
        unlocked=reopen_recovery(
            restore_store,self.lab.objects,auth=self.auth,exact_locked_state=res.locked_state,
            expected_note_inventory_digest=owner_note_digest,independent_owner_approval=True,cutoff=cutoff,
        )
        self.assertEqual(unlocked.control.state,'UNVERIFIED')
        self.assertIsNone(unlocked.control.lease)
        recovered_co=Coordinator(
            restore_store,self.lab.reader,self.lab.objects,
            key=fixture.KEY,expected_key_hash=digest(fixture.KEY),
            baseline_digest=self.lab.co.baseline,approved_meters=self.lab.co.meters,
        )
        self.assertEqual(recovered_co.refresh(),'UNCHANGED_CONTENT')
        active=restore_store.read(cutoff)[0]
        self.assertTrue(effective(active.control,self.lab.t))
        rows1=restore_pins.read_day(active,self.meter,'2025-12-31',cutoff)
        self.assertEqual(rows1['2026-01-01T00:00:00+00:00']['value']['text'],'keep me')
        self.assertIsNone(rows1['2026-01-01T00:15:00+00:00']['value'])
        self.assertEqual(rows1['2026-01-01T00:15:00+00:00']['generation'],2)
        rows2=restore_pins.read_day(active,self.meter,'2026-01-01',cutoff)
        self.assertEqual(rows2['2026-01-01T12:00:00+00:00']['value']['text'],'second day')
        stale=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Other','stale',1,'a'*32,fixture.EPOCH,False)
        with self.assertRaises(Stop):restore_pins.mutate(active,stale,cutoff,eligible=True)
        resurrect=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Other','stale',0,'b'*32,NEW_EPOCH,False)
        self.assertEqual(restore_pins.mutate(active,resurrect,cutoff,eligible=True)['outcome'],'CONFLICT')
    def test_source_binding_and_truncated_or_modified_inventory_rejected_before_any_write(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        clone,restore_store=self._clone_restore_loop()
        obj_count=len(self.lab.session.objects)
        clone_calls_before=len(clone.calls)
        # 1. Truncated day_docs while retaining original note_inventory_digest -> MUST fail with zero writes.
        truncated=replace(baseline,day_docs=baseline.day_docs[:1])
        # 2. Modified day_docs pin text while retaining original note_inventory_digest -> MUST fail with zero writes.
        mod_day=json.loads(json.dumps(baseline.day_docs[0]))
        mod_day['pins']['2026-01-01T00:00:00+00:00']['value']['text']='tampered'
        modified=replace(baseline,day_docs=(mod_day,baseline.day_docs[1]))
        # 3. Unrelated, None, or empty source_db -> MUST fail unconditionally with zero writes.
        wrong_src_db=replace(baseline,source_db=f'projects/{fixture.PROJECT}/databases/pulse-feas-'+'5'*16)
        none_src_db=replace(baseline,source_db=None)
        empty_src_db=replace(baseline,source_db='')
        # 4. Baseline state run/file/generation/epoch mismatch -> MUST fail with zero writes.
        wrong_file=replace(baseline,state=replace(baseline.state,control=replace(baseline.state.control,file_id='other-file-id')))
        wrong_gen=replace(baseline,state=replace(baseline.state,control=replace(baseline.state.control,generation='8'*32)))
        wrong_epoch=replace(baseline,state=replace(baseline.state,control=replace(baseline.state.control,epoch='7'*32)))
        for bad_baseline in (truncated,modified,wrong_src_db,none_src_db,empty_src_db,wrong_file,wrong_gen,wrong_epoch):
            with self.assertRaises(Stop):
                execute_recovery_copy_forward(
                    auth=self.auth,baseline=bad_baseline,restore_store=restore_store,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
                )
        # 5. Misconfigured restore_store pointing at source database -> MUST fail with zero writes.
        wrong_restore=Firestore(self.lab.store.client,self.lab.clock,fixture.RUN,fixture.FILE,NEW_EPOCH,fixture.GEN)
        with self.assertRaises(Stop):
            execute_recovery_copy_forward(
                auth=self.auth,baseline=baseline,restore_store=wrong_restore,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        # 6. Mismatched effective Objects.path -> MUST fail with zero writes.
        bad_obj=Objects(self.lab.objects.http,'wrong-bucket-name',self.lab.objects.runtime)
        bad_obj.bucket=self.rec_scope.bucket
        with self.assertRaises(Stop):
            execute_recovery_copy_forward(
                auth=self.auth,baseline=baseline,restore_store=restore_store,objects=bad_obj,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        self.assertEqual(len(self.lab.session.objects),obj_count)
        self.assertEqual(len(clone.calls),clone_calls_before)
    def test_reopen_reconciles_destination_inventory_and_rejects_stray_receipts(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        clone,restore_store=self._clone_restore_loop()
        res=execute_recovery_copy_forward(
            auth=self.auth,baseline=baseline,restore_store=restore_store,objects=self.lab.objects,
            key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
            expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
            old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
        )
        with self.assertRaises(Stop):
            reopen_recovery(restore_store,self.lab.objects,auth=self.auth,exact_locked_state=res.locked_state,
                            expected_note_inventory_digest='0'*64,independent_owner_approval=True,cutoff=cutoff)
        stray_rel=f'{fixture.RUN}/receipts/'+hashtext(NEW_EPOCH,'a'*32)
        clone.set(stray_rel,{'fp':'0'*64,'epoch':NEW_EPOCH,'outcome':'APPLIED','generation':1})
        with self.assertRaises(Stop):
            reopen_recovery(restore_store,self.lab.objects,auth=self.auth,exact_locked_state=res.locked_state,
                            expected_note_inventory_digest=owner_note_digest,independent_owner_approval=True,cutoff=cutoff)
    def test_partial_recovery_checkpoints_for_cache_readback_day_and_lock_outcomes(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        # 1. Ambiguous cache create + subsequent unavailable cache readback -> PartialRecoveryError with cache checkpoint!
        clone0,restore0=self._clone_restore_loop()
        e0='a'*32
        auth0=replace(self.auth,epoch=e0)
        restore0=Firestore(restore0.client,self.lab.clock,RESTORE_DB,fixture.FILE,e0,fixture.GEN)
        self.lab.session.lost=True
        orig_req=self.lab.session.request
        def fail_new_cache_read(method,url,**kw):
            p=kw.get('params') or {}
            if method=='GET' and p.get('alt')=='media' and e0 in url:
                raise requests.ConnectionError('simulated cache readback unavailable')
            return orig_req(method,url,**kw)
        self.lab.session.request=fail_new_cache_read
        try:
            with self.assertRaises(PartialRecoveryError) as ctx0:
                execute_recovery_copy_forward(
                    auth=auth0,baseline=baseline,restore_store=restore0,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
                )
        finally:
            self.lab.session.request=orig_req
        cp0=ctx0.exception.checkpoint
        self.assertEqual(cp0['stage'],'copy_cache_readback')
        self.assertEqual(cp0['cache_name'],f'{fixture.RUN}/{e0}/1')
        self.assertIsInstance(cp0['cache_generation'],int)
        self.assertEqual(cp0['cache_status'],'present_unverified')
        self.assertFalse(cp0['locked_installed'])
        # 2. Ambiguous cache create + ambiguous day commit (after server apply) reconcile cleanly without blind retry.
        clone1,restore1=self._clone_restore_loop()
        self.lab.session.lost=True
        clone1.fault='lost'
        res=execute_recovery_copy_forward(
            auth=self.auth,baseline=baseline,restore_store=restore1,objects=self.lab.objects,
            key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
            expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
            old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
        )
        self.assertTrue(res.reconciled_ambiguous)
        self.assertEqual(res.copied_days,2)
        # 3. Pre-apply day failure -> PartialRecoveryError with day_commit_status == 'confirmed_absent'.
        clone2,restore2=self._clone_restore_loop()
        e2='e'*32
        auth2=replace(self.auth,epoch=e2)
        restore2=Firestore(restore2.client,self.lab.clock,RESTORE_DB,fixture.FILE,e2,fixture.GEN)
        clone2.fault='before'
        with self.assertRaises(PartialRecoveryError) as ctx2:
            execute_recovery_copy_forward(
                auth=auth2,baseline=baseline,restore_store=restore2,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        cp2=ctx2.exception.checkpoint
        self.assertEqual(cp2['stage'],'copy_days')
        self.assertEqual(cp2['day_commit_status'],'confirmed_absent')
        self.assertEqual(cp2['copied_days'],0)
        self.assertEqual(cp2['total_days'],2)
        # 4. Pre-apply lock install failure -> distinguishes confirmed_absent with copied_days == 2.
        clone3,restore3=self._clone_restore_loop()
        e3='d'*32
        auth3=replace(self.auth,epoch=e3)
        restore3=Firestore(restore3.client,self.lab.clock,RESTORE_DB,fixture.FILE,e3,fixture.GEN)
        orig_commit=clone3.commit
        commit_n={'n':0}
        def fail_third_commit(r,ctx):
            commit_n['n']+=1
            if commit_n['n']==3:
                ctx.abort(grpc.StatusCode.UNAVAILABLE,'simulated pre-apply lock install failure')
            return orig_commit(r,ctx)
        clone3.commit=fail_third_commit
        # Replace generic handler commit target on the server by arming clone3.fault right before 3rd commit via interceptor.
        clone3.commit=orig_commit
        class FailThirdCommit(grpc.UnaryUnaryClientInterceptor):
            def __init__(self):self.n=0
            def intercept_unary_unary(self,continuation,details,request):
                if details.method.endswith('/Commit'):
                    self.n+=1
                    if self.n==3:
                        from google.api_core import exceptions as exc
                        raise exc.ServiceUnavailable('pre-apply lock failure')
                return continuation(details,request)
        ch3=grpc.insecure_channel(clone3.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        clone3.channels.append(ch3)
        cli3=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(ch3,DispatchGuard(),FailThirdCommit())))
        restore3=Firestore(cli3,self.lab.clock,RESTORE_DB,fixture.FILE,e3,fixture.GEN)
        with self.assertRaises(PartialRecoveryError) as ctx3:
            execute_recovery_copy_forward(
                auth=auth3,baseline=baseline,restore_store=restore3,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        cp3=ctx3.exception.checkpoint
        self.assertEqual(cp3['stage'],'install_locked')
        self.assertEqual(cp3['copied_days'],2)
        self.assertFalse(cp3['locked_installed'])
        self.assertEqual(cp3['locked_status'],'confirmed_absent')
        # 5. Lock install failure + subsequent readback unavailable -> distinguishes locked_status == 'uncertain'.
        clone4,restore4=self._clone_restore_loop()
        e4='c'*32
        auth4=replace(self.auth,epoch=e4)
        class FailThirdCommitAndNextRead(grpc.UnaryUnaryClientInterceptor):
            def __init__(self):self.commits=0;self.fail_get=False
            def intercept_unary_unary(self,continuation,details,request):
                from google.api_core import exceptions as exc
                if details.method.endswith('/Commit'):
                    self.commits+=1
                    if self.commits==3:
                        self.fail_get=True
                        raise exc.ServiceUnavailable('lost lock commit')
                elif details.method.endswith('/GetDocument') and self.fail_get:
                    self.fail_get=False
                    raise exc.ServiceUnavailable('readback unavailable')
                return continuation(details,request)
        ch4=grpc.insecure_channel(clone4.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        clone4.channels.append(ch4)
        cli4=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(ch4,DispatchGuard(),FailThirdCommitAndNextRead())))
        restore4=Firestore(cli4,self.lab.clock,RESTORE_DB,fixture.FILE,e4,fixture.GEN)
        with self.assertRaises(PartialRecoveryError) as ctx4:
            execute_recovery_copy_forward(
                auth=auth4,baseline=baseline,restore_store=restore4,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        cp4=ctx4.exception.checkpoint
        self.assertEqual(cp4['stage'],'install_locked')
        self.assertEqual(cp4['copied_days'],2)
        self.assertFalse(cp4['locked_installed'])
        self.assertEqual(cp4['locked_status'],'uncertain')
        # 6. Expiry while consuming a successfully applied cache upload response -> PartialRecoveryError with uncertain cache checkpoint.
        clone5,restore5=self._clone_restore_loop()
        e5='b'*32
        short_auth5=replace(self.auth,epoch=e5,expires=self.lab.t+5)
        restore5=Firestore(restore5.client,self.lab.clock,RESTORE_DB,fixture.FILE,e5,fixture.GEN)
        orig_req5=self.lab.session.request
        def expire_during_upload_reply(method,url,**kw):
            p=kw.get('params') or {}
            resp=orig_req5(method,url,**kw)
            if method=='POST' and p.get('name')==f'{fixture.RUN}/{e5}/1':
                # Upload applied on GCS, then clock expires before body read finishes.
                self.lab.t+=6;self.lab.m+=6
            return resp
        self.lab.session.request=expire_during_upload_reply
        try:
            with self.assertRaises(PartialRecoveryError) as ctx5:
                execute_recovery_copy_forward(
                    auth=short_auth5,baseline=baseline,restore_store=restore5,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=self.lab.t+600,
                )
        finally:
            self.lab.session.request=orig_req5
        cp5=ctx5.exception.checkpoint
        self.assertEqual(cp5['stage'],'copy_cache')
        self.assertEqual(cp5['cache_name'],f'{fixture.RUN}/{e5}/1')
        self.assertEqual(cp5['cache_status'],'uncertain')
        self.assertFalse(cp5['locked_installed'])
        # 7. Expiry right after verified cache readback, before day-copy authorization -> PartialRecoveryError preserving confirmed cache checkpoint.
        clone6,restore6=self._clone_restore_loop()
        e6='7'*32
        short_auth6=replace(self.auth,epoch=e6,expires=self.lab.t+5)
        restore6=Firestore(restore6.client,self.lab.clock,RESTORE_DB,fixture.FILE,e6,fixture.GEN)
        orig_req6=self.lab.session.request
        class ExpiringAfterReadResp:
            def __init__(self,inner,on_exit):self.inner=inner;self.on_exit=on_exit;self.status_code=inner.status_code;self.headers=inner.headers
            def __enter__(self):return self
            def __exit__(self,*args):self.on_exit()
            def iter_content(self,chunk_size):return self.inner.iter_content(chunk_size)
        def expire_after_cache_readback(method,url,**kw):
            p=kw.get('params') or {}
            resp=orig_req6(method,url,**kw)
            if method=='GET' and p.get('alt')=='media' and e6 in url:
                def bump():self.lab.t+=6;self.lab.m+=6
                return ExpiringAfterReadResp(resp,bump)
            return resp
        self.lab.session.request=expire_after_cache_readback
        try:
            with self.assertRaises(PartialRecoveryError) as ctx6:
                execute_recovery_copy_forward(
                    auth=short_auth6,baseline=baseline,restore_store=restore6,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=self.lab.t+600,
                )
        finally:
            self.lab.session.request=orig_req6
        cp6=ctx6.exception.checkpoint
        self.assertEqual(cp6['stage'],'copy_days')
        self.assertEqual(cp6['cache_name'],f'{fixture.RUN}/{e6}/1')
        self.assertEqual(cp6['cache_status'],'confirmed')
        self.assertEqual(cp6['copied_days'],0)
        self.assertEqual(cp6['day_commit_status'],'not_started')
        self.assertFalse(cp6['locked_installed'])
    def test_recovery_cache_copy_reconciles_uncertain_http_503_outcomes(self):
        from pulse_atlas.cloud.providers import ApiError
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        orig_req=self.lab.session.request
        # 1. Applied-then-503: single POST, reconciled via metadata + exact readback, recovery succeeds.
        clone1,restore1=self._clone_restore_loop()
        e1='1'*32;auth1=replace(self.auth,epoch=e1)
        restore1=Firestore(restore1.client,self.lab.clock,RESTORE_DB,fixture.FILE,e1,fixture.GEN)
        posts={'n':0}
        def applied_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==f'{fixture.RUN}/{e1}/1':
                posts['n']+=1
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_503
        try:
            res=execute_recovery_copy_forward(
                auth=auth1,baseline=baseline,restore_store=restore1,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(posts['n'],1)
        self.assertTrue(res.reconciled_ambiguous)
        self.assertEqual(res.copied_days,2)
        # 2. Rejected-503 (never applied): single POST, PartialRecoveryError with cache_status == 'confirmed_absent'.
        clone2,restore2=self._clone_restore_loop()
        e2='2'*31+'a';auth2=replace(self.auth,epoch=e2)
        restore2=Firestore(restore2.client,self.lab.clock,RESTORE_DB,fixture.FILE,e2,fixture.GEN)
        posts['n']=0
        def rejected_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==f'{fixture.RUN}/{e2}/1':
                posts['n']+=1
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=rejected_503
        try:
            with self.assertRaises(PartialRecoveryError) as ctx2:
                execute_recovery_copy_forward(
                    auth=auth2,baseline=baseline,restore_store=restore2,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
                )
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(posts['n'],1)
        self.assertEqual(ctx2.exception.checkpoint['cache_status'],'confirmed_absent')
        # 3. Foreign object at target + 503 -> byte mismatch caught, PartialRecoveryError, foreign object preserved.
        clone3,restore3=self._clone_restore_loop()
        e3='3'*31+'a';auth3=replace(self.auth,epoch=e3)
        restore3=Firestore(restore3.client,self.lab.clock,RESTORE_DB,fixture.FILE,e3,fixture.GEN)
        t3=f'{fixture.RUN}/{e3}/1'
        self.lab.session.seq+=1
        fg=self.lab.session.seq;fb=b'{"foreign":"recovery-slot"}'
        self.lab.session.objects[t3]=(fg,fb)
        def foreign_503(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==t3:
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=foreign_503
        try:
            with self.assertRaises(PartialRecoveryError) as ctx3:
                execute_recovery_copy_forward(
                    auth=auth3,baseline=baseline,restore_store=restore3,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
                )
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(ctx3.exception.checkpoint['stage'],'copy_cache_readback')
        self.assertEqual(ctx3.exception.checkpoint['cache_status'],'present_unverified')
        self.assertEqual(self.lab.session.objects.get(t3),(fg,fb))
        # Definitive HTTP 412 still preserves foreign object without reconciliation delete.
        with self.assertRaises(ApiError):
            execute_recovery_copy_forward(
                auth=auth3,baseline=baseline,restore_store=restore3,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        self.assertEqual(self.lab.session.objects.get(t3),(fg,fb))
        # 4. Applied-then-503 + unavailable metadata readback -> PartialRecoveryError with cache_status == 'uncertain'.
        clone4,restore4=self._clone_restore_loop()
        e4='4'*31+'a';auth4=replace(self.auth,epoch=e4)
        restore4=Firestore(restore4.client,self.lab.clock,RESTORE_DB,fixture.FILE,e4,fixture.GEN)
        t4=f'{fixture.RUN}/{e4}/1'
        def applied_503_meta_fail(method,url,**kw):
            p=kw.get('params') or {}
            if method=='POST' and p.get('name')==t4:
                orig_req(method,url,**kw)
                return fixture.Session.err(503,'backendError')
            if method=='GET' and e4 in url:
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_503_meta_fail
        try:
            with self.assertRaises(PartialRecoveryError) as ctx4:
                execute_recovery_copy_forward(
                    auth=auth4,baseline=baseline,restore_store=restore4,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
                )
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(ctx4.exception.checkpoint['cache_status'],'uncertain')
        # 5. Applied-then-503 + auth expiry -> PartialRecoveryError with cache_status == 'uncertain' and zero post-expiry calls.
        clone5,restore5=self._clone_restore_loop()
        e5='5'*31+'a';short_auth5=replace(self.auth,epoch=e5,expires=self.lab.t+5)
        restore5=Firestore(restore5.client,self.lab.clock,RESTORE_DB,fixture.FILE,e5,fixture.GEN)
        t5=f'{fixture.RUN}/{e5}/1'
        post_exp={'n':0};expired={'yes':False}
        def applied_503_expire(method,url,**kw):
            p=kw.get('params') or {}
            if expired['yes']:post_exp['n']+=1
            if method=='POST' and p.get('name')==t5:
                orig_req(method,url,**kw)
                self.lab.t+=6;self.lab.m+=6;expired['yes']=True
                return fixture.Session.err(503,'backendError')
            return orig_req(method,url,**kw)
        self.lab.session.request=applied_503_expire
        try:
            with self.assertRaises(PartialRecoveryError) as ctx5:
                execute_recovery_copy_forward(
                    auth=short_auth5,baseline=baseline,restore_store=restore5,objects=self.lab.objects,
                    key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                    expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                    old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=self.lab.t+600,
                )
        finally:
            self.lab.session.request=orig_req
        self.assertEqual(ctx5.exception.checkpoint['cache_status'],'uncertain')
        self.assertEqual(post_exp['n'],0)
