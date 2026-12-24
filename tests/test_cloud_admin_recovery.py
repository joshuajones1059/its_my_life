"""End-to-end two-database offline verification of admin copy-forward recovery (B06/F10)."""
from dataclasses import asdict,replace
import unittest,grpc
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
import cloud_wire_fixture as wire
import test_cloud_integration as fixture
from pulse_atlas.cloud.admin_recovery import (
    inventory_digest,
    capture_nonrollback_evidence,
    execute_recovery_copy_forward,
    reopen_recovery,
)
from pulse_atlas.cloud.contract import effective
from pulse_atlas.cloud.coordinator import Coordinator,digest
from pulse_atlas.cloud.migration import opaque
from pulse_atlas.cloud.pins import Pins,Mutation,hashtext
from pulse_atlas.cloud.providers import Stop
from pulse_atlas.cloud.store import Firestore,DispatchGuard

RESTORE_DB='pulse-feas-'+'9'*16
NEW_EPOCH='f'*32

class AdminRecovery(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.meter=opaque(fixture.KEY,'fixture-a','fixture-b')
        self.pins=Pins(self.lab.store)
        # Seed baseline snapshot + one live pin (slot 0) and one deleted tombstone (slot 1).
        self.lab.session.data=(
            fixture.H
            +'fixture-a,fixture-b,2026-01-01T00:00:00+00:00,2026-01-01T00:15:00+00:00,0.023,2026-01-01T00:16:00+00:00,near_real_time_unverified\n'
            +'fixture-a,fixture-b,2026-01-01T00:15:00+00:00,2026-01-01T00:30:00+00:00,0.025,2026-01-01T00:31:00+00:00,near_real_time_unverified\n'
        ).encode()
        self.lab.co.baseline=digest(self.lab.session.data)
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        s=self.lab.state()
        cutoff=fixture.NOW+600
        self.op_live='1'*32;self.op_del_create='2'*32;self.op_del_remove='3'*32
        m_live=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Cooking','keep me',0,self.op_live,fixture.EPOCH,False)
        m_del_1=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Laundry','delete me',0,self.op_del_create,fixture.EPOCH,False)
        m_del_2=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Laundry','',1,self.op_del_remove,fixture.EPOCH,True)
        self.assertEqual(self.pins.mutate(s,m_live,cutoff,eligible=True)['outcome'],'APPLIED')
        self.assertEqual(self.pins.mutate(s,m_del_1,cutoff,eligible=True)['outcome'],'APPLIED')
        self.assertEqual(self.pins.mutate(s,m_del_2,cutoff,eligible=True)['outcome'],'APPLIED')
    def _clone_restore_loop(self):
        """Simulate a Firestore PITR clone containing the archived old-epoch control doc, days, and receipts."""
        restore_db_path=f'projects/{fixture.PROJECT}/databases/{RESTORE_DB}'
        restore_prefix=restore_db_path+'/documents/pulse_feasibility_runs/'
        src_prefix=self.lab.loop._prefix()
        clone=wire.Loop({'placeholder':True},db=restore_db_path,prefix=restore_prefix)
        self.addCleanup(clone.close)
        # Copy every document from source_loop into clone under the new database path.
        clone.docs.clear()
        for name,doc in self.lab.loop.docs.items():
            if not name.startswith(src_prefix):continue
            rel=name[len(src_prefix):]
            clone.set(rel,__import__('json').loads(doc.fields['v'].string_value))
        channel=grpc.insecure_channel(clone.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        clone.channels.append(channel)
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(channel,DispatchGuard())))
        restore_store=Firestore(client,self.lab.clock,RESTORE_DB,fixture.FILE,NEW_EPOCH,fixture.GEN)
        return clone,restore_store
    def test_full_copy_forward_install_reopen_and_recovered_runtime(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(
            self.lab.store,self.pins,self.lab.objects,
            meters=self.lab.co.meters,days_by_meter={self.meter:['2025-12-31']},cutoff=cutoff,
        )
        self.assertEqual(len(baseline.day_docs),1)
        self.assertEqual(baseline.day_docs[0]['pins']['2026-01-01T00:00:00+00:00']['value']['text'],'keep me')
        self.assertIsNone(baseline.day_docs[0]['pins']['2026-01-01T00:15:00+00:00']['value'])
        self.assertEqual(baseline.day_docs[0]['pins']['2026-01-01T00:15:00+00:00']['generation'],2)
        clone,restore_store=self._clone_restore_loop()
        res=execute_recovery_copy_forward(
            baseline=baseline,
            restore_store=restore_store,
            objects=self.lab.objects,
            key_digest=digest(fixture.KEY),
            meters=self.lab.co.meters,
            old_runtime_fenced=True,
            epoch_reserved=True,
            rollback_reviewed=True,
            cutoff=cutoff,
        )
        self.assertEqual(res.cache_name,f'{fixture.RUN}/{NEW_EPOCH}/1')
        self.assertEqual(res.copied_days,1)
        self.assertEqual(res.locked_state.control.state,'RECOVERY_LOCKED')
        self.assertIsNone(res.locked_state.control.lease)
        self.assertFalse(effective(res.locked_state.control,self.lab.t))
        # Verify no old receipts exist under the new epoch namespace.
        restore_pins=Pins(restore_store)
        for op in (self.op_live,self.op_del_create,self.op_del_remove):
            self.assertIsNone(restore_pins.read(restore_pins.path('receipts',hashtext(NEW_EPOCH,op)),cutoff)[0])
        # Explicit reopen -> UNVERIFIED with no lease.
        unlocked=reopen_recovery(
            restore_store,self.lab.objects,
            exact_locked_state=res.locked_state,
            independent_owner_approval=True,
            cutoff=cutoff,
        )
        self.assertEqual(unlocked.control.state,'UNVERIFIED')
        self.assertIsNone(unlocked.control.lease)
        # Recovered Coordinator on restore_store + NEW_EPOCH performs fresh Drive observation.
        recovered_co=Coordinator(
            restore_store,self.lab.reader,self.lab.objects,
            key=fixture.KEY,expected_key_hash=digest(fixture.KEY),
            baseline_digest=self.lab.co.baseline,approved_meters=self.lab.co.meters,
        )
        self.assertEqual(recovered_co.refresh(),'UNCHANGED_CONTENT')
        active=restore_store.read(cutoff)[0]
        self.assertTrue(effective(active.control,self.lab.t))
        rows=restore_pins.read_day(active,self.meter,'2025-12-31',cutoff)
        self.assertEqual(rows['2026-01-01T00:00:00+00:00']['value']['text'],'keep me')
        self.assertEqual(rows['2026-01-01T00:00:00+00:00']['generation'],1)
        self.assertIsNone(rows['2026-01-01T00:15:00+00:00']['value'])
        self.assertEqual(rows['2026-01-01T00:15:00+00:00']['generation'],2)
        # Old-epoch mutation is rejected.
        stale=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Other','stale',1,'a'*32,fixture.EPOCH,False)
        with self.assertRaises(Stop):restore_pins.mutate(active,stale,cutoff,eligible=True)
        # Tombstone generation prevents stale gen=0 resurrection on the deleted slot.
        resurrect=Mutation(self.meter,'2026-01-01T00:15:00+00:00','Other','stale',0,'b'*32,NEW_EPOCH,False)
        self.assertEqual(restore_pins.mutate(active,resurrect,cutoff,eligible=True)['outcome'],'CONFLICT')
    def test_recovery_fails_closed_without_fencing_or_owner_approval(self):
        cutoff=fixture.NOW+600
        baseline=capture_nonrollback_evidence(
            self.lab.store,self.pins,self.lab.objects,
            meters=self.lab.co.meters,days_by_meter={self.meter:['2025-12-31']},cutoff=cutoff,
        )
        _,restore_store=self._clone_restore_loop()
        obj_count=len(self.lab.session.objects)
        with self.assertRaises(Stop):
            execute_recovery_copy_forward(
                baseline=baseline,restore_store=restore_store,objects=self.lab.objects,
                key_digest=digest(fixture.KEY),meters=self.lab.co.meters,
                old_runtime_fenced=False,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
            )
        # Must fail before uploading any cache copy.
        self.assertEqual(len(self.lab.session.objects),obj_count)
        res=execute_recovery_copy_forward(
            baseline=baseline,restore_store=restore_store,objects=self.lab.objects,
            key_digest=digest(fixture.KEY),meters=self.lab.co.meters,
            old_runtime_fenced=True,epoch_reserved=True,rollback_reviewed=True,cutoff=cutoff,
        )
        with self.assertRaises(Stop):
            reopen_recovery(restore_store,self.lab.objects,exact_locked_state=res.locked_state,independent_owner_approval=False,cutoff=cutoff)
