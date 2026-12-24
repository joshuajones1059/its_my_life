"""End-to-end two-database offline verification of admin copy-forward recovery (B06/F10)."""
from dataclasses import replace
import json,unittest,grpc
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
from pulse_atlas.cloud.providers import Permit,Stop
from pulse_atlas.cloud.run_manifest import Scope,CORE
from pulse_atlas.cloud.store import Firestore,DispatchGuard

RESTORE_DB='pulse-feas-'+'9'*16
NEW_EPOCH='f'*32

class AdminRecovery(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.meter=opaque(fixture.KEY,'fixture-a','fixture-b')
        self.pins=Pins(self.lab.store)
        # Seed baseline spanning two local dates (2025-12-31 and 2026-01-01) so enumeration proves multi-day coverage.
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
        now=fixture.NOW;p=fixture.PROJECT;r=fixture.RUN
        rec_ops=CORE|{'fence-old-runtime','initialize-recovery-epoch','copy-verified-cache','reopen-recovery','restore-point-in-time-clone'}
        self.rec_scope=Scope(
            Permit(p,r,now+600),'123456789012','us-east1',RESTORE_DB,RESTORE_DB,RESTORE_DB,p+'-'+'1'*16,
            'fixture-runtime@'+p+'.iam.gserviceaccount.com','fixture-reader@'+p+'.iam.gserviceaccount.com',
            fixture.FILE,r,'c'*40,'sha256:'+'d'*64,r,digest(fixture.KEY),self.lab.co.baseline,NEW_EPOCH,fixture.GEN,now+1200,
            'recovery approval',rec_ops,'0.10','0.50',now,False,False,True,True,True,
            recovery_mode=True,prior_epoch=fixture.EPOCH,prior_service=r,old_runtime_fenced=True,
        )
        self.lab.objects.bucket=self.rec_scope.bucket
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
        # Enumerated both local days automatically without caller-supplied day list.
        self.assertEqual([d['day'] for d in baseline.day_docs],['2025-12-31','2026-01-01'])
        owner_note_digest=inventory_digest(baseline.day_docs)
        clone,restore_store=self._clone_restore_loop()
        res=execute_recovery_copy_forward(
            auth=self.auth,
            baseline=baseline,
            restore_store=restore_store,
            objects=self.lab.objects,
            key_digest=digest(fixture.KEY),
            expected_key_digest=digest(fixture.KEY),
            expected_note_inventory_digest=owner_note_digest,
            meters=self.lab.co.meters,
            old_runtime_fenced=True,
            epoch_reserved=True,
            rollback_reviewed=True,
            cutoff=cutoff,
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
            restore_store,self.lab.objects,
            auth=self.auth,
            exact_locked_state=res.locked_state,
            expected_note_inventory_digest=owner_note_digest,
            independent_owner_approval=True,
            cutoff=cutoff,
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
        # Old-epoch mutation and stale tombstone resurrection are rejected.
        stale=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Other','stale',1,'a'*32,fixture.EPOCH,False)
        with self.assertRaises(Stop):restore_pins.mutate(active,stale,cutoff,eligible=True)
        resurrect=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Other','stale',0,'b'*32,NEW_EPOCH,False)
        self.assertEqual(restore_pins.mutate(active,resurrect,cutoff,eligible=True)['outcome'],'CONFLICT')
    def test_destination_isolation_and_independent_digests_enforced(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        # Misconfigured restore_store pointing at source database MUST fail before any upload or write.
        wrong_restore=Firestore(self.lab.store.client,self.lab.clock,fixture.RUN,fixture.FILE,NEW_EPOCH,fixture.GEN)
        obj_count=len(self.lab.session.objects)
        with self.assertRaises(Stop):
            execute_recovery_copy_forward(
                auth=self.auth,baseline=baseline,restore_store=wrong_restore,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        self.assertEqual(len(self.lab.session.objects),obj_count)
        # Mismatched independent note or key digest fails closed before any upload.
        _,restore_store=self._clone_restore_loop()
        for kw in (
            {'expected_note_inventory_digest':'0'*64},
            {'expected_key_digest':'0'*64},
            {'old_runtime_fenced':False},
        ):
            args=dict(
                auth=self.auth,baseline=baseline,restore_store=restore_store,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
            args.update(kw)
            with self.assertRaises(Stop):execute_recovery_copy_forward(**args)
        self.assertEqual(len(self.lab.session.objects),obj_count)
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
        # Mismatched destination digest blocks reopen.
        with self.assertRaises(Stop):
            reopen_recovery(restore_store,self.lab.objects,auth=self.auth,exact_locked_state=res.locked_state,
                            expected_note_inventory_digest='0'*64,independent_owner_approval=True,cutoff=cutoff)
        # Stray new-epoch receipt blocks reopen.
        stray_rel=f'{fixture.RUN}/receipts/'+hashtext(NEW_EPOCH,'a'*32)
        clone.set(stray_rel,{'fp':'0'*64,'epoch':NEW_EPOCH,'outcome':'APPLIED','generation':1})
        with self.assertRaises(Stop):
            reopen_recovery(restore_store,self.lab.objects,auth=self.auth,exact_locked_state=res.locked_state,
                            expected_note_inventory_digest=owner_note_digest,independent_owner_approval=True,cutoff=cutoff)
    def test_ambiguous_cache_and_day_commits_reconcile_and_partial_failure_reports_checkpoint(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(self.lab.store,self.lab.objects,meters=self.lab.co.meters,cutoff=cutoff)
        owner_note_digest=inventory_digest(baseline.day_docs)
        # Ambiguous cache create + ambiguous day commit (after server apply) both reconcile cleanly without blind retry.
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
        # Pre-apply failure during copy_days raises PartialRecoveryError with sanitized checkpoint.
        clone2,restore2=self._clone_restore_loop()
        alt_epoch='e'*32
        alt_auth=replace(self.auth,epoch=alt_epoch)
        restore2=Firestore(restore2.client,self.lab.clock,RESTORE_DB,fixture.FILE,alt_epoch,fixture.GEN)
        clone2.fault='before'
        with self.assertRaises(PartialRecoveryError) as ctx:
            execute_recovery_copy_forward(
                auth=alt_auth,baseline=baseline,restore_store=restore2,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),expected_key_digest=digest(fixture.KEY),
                expected_note_inventory_digest=owner_note_digest,meters=self.lab.co.meters,
                old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        cp=ctx.exception.checkpoint
        self.assertEqual(cp['stage'],'copy_days')
        self.assertEqual(cp['cache_name'],f'{fixture.RUN}/{alt_epoch}/1')
        self.assertEqual(cp['copied_days'],0)
        self.assertEqual(cp['total_days'],2)
        self.assertFalse(cp['locked_installed'])
