"""Offline verification of the separate administrator F06/F07 fault and sweep harness."""
from dataclasses import replace
import unittest,grpc
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
import test_cloud_integration as fixture
from pulse_atlas.cloud.admin_harness import (
    AmbiguousCommitInterceptor,
    verify_harness_scope,
    run_sweep_drill,
    run_lost_upload_ack_drill,
    run_ambiguous_commit_drill,
    run_dispatch_cutoff_drill,
    run_authority_change_drill,
)
from pulse_atlas.cloud.migration import opaque
from pulse_atlas.cloud.pins import Pins,Mutation
from pulse_atlas.cloud.providers import Permit,Stop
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
        # Align mock bucket name with validated Scope bucket.
        self.lab.objects.bucket=self.base_scope.bucket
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
    def test_sweep_drill_protects_objects_and_reconciles_ambiguous_unknown_create(self):
        self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        for ver,kwh,minute in ((2,b'0.031',b'18'),(3,b'0.032',b'19')):
            self.lab.session.ver=ver
            self.lab.session.data=fixture.DATA.replace(b'0.023',kwh).replace(b'00:16:00',b'00:'+minute+b':00')
            self.assertEqual(self.lab.co.refresh(),'ACCEPTED')
        self.assertEqual(len(self.lab.session.objects),3)
        # Simulate lost reply on the injected unknown-object create -> must reconcile & still clean up.
        self.lab.session.lost=True
        res=run_sweep_drill(self.lab.co,auth=self.auth)
        self.assertEqual(res['removed'],1)
        self.assertEqual(res['second_removed'],0)
        self.assertEqual(res['unknown'],1)
        self.assertEqual(res['protected_verified'],2)
        self.assertEqual(res['retired_absent'],1)
        self.assertTrue(res['unknown_cleaned'])
        self.assertTrue(res['reconciled_unknown_create'])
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
        class Delay(grpc.UnaryUnaryClientInterceptor):
            def intercept_unary_unary(self,continuation,details,request):
                if details.method.endswith('/Commit'):
                    lab.t+=10.5;lab.m+=10.5
                return continuation(details,request)
        channel=grpc.insecure_channel(lab.loop.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        lab.loop.channels.append(channel)
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=grpc.intercept_channel(channel,Delay(),DispatchGuard())))
        store=Firestore(client,lab.clock,fixture.RUN,fixture.FILE,fixture.EPOCH,fixture.GEN)
        pins=Pins(store)
        m=Mutation(self.meter,'2026-01-01T00:00:00+00:00','Cooking','synthetic',0,'a'*32,fixture.EPOCH,False)
        res=run_dispatch_cutoff_drill(store,pins,auth=self.auth,state=s,mutation=m,cutoff=lab.t+12,eligible=True)
        self.assertTrue(res['blocked'])
        self.assertEqual(res['reason'],'pin dispatch cutoff')
        self.assertTrue(res['receipt_absent'])
        self.assertTrue(res['day_unchanged'])
        self.assertTrue(res['state_unchanged'])
        # Unrelated failure (invalid epoch or pre-commit unavailable without DispatchGuard cutoff) must NOT pass.
        bad_epoch=replace(m,operation='c'*32,epoch='9'*32)
        with self.assertRaises(Stop):
            run_dispatch_cutoff_drill(self.lab.store,Pins(self.lab.store),auth=self.auth,state=s,mutation=bad_epoch,cutoff=lab.t+12,eligible=True)
        no_delay_m=replace(m,operation='d'*32)
        self.lab.loop.fault='before'
        with self.assertRaises(Stop):
            run_dispatch_cutoff_drill(self.lab.store,Pins(self.lab.store),auth=self.auth,state=s,mutation=no_delay_m,cutoff=lab.t+12,eligible=True)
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
        # Unrelated failure (expired cutoff on pin transaction) must NOT pass as authority changed.
        s2=replace(s1,serial=s1.serial+1)
        m2=replace(m,operation='e'*32)
        with self.assertRaises(Stop):
            run_authority_change_drill(self.lab.store,pins,auth=self.auth,state=s1,updated_state=s2,mutation=m2,cutoff=fixture.NOW+1,eligible=True)
