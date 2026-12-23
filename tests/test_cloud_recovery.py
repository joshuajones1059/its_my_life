from dataclasses import replace
import unittest
import test_cloud_integration as fixture
from pulse_atlas.cloud.recovery import RecoveryEvidence,prepare_locked,reopen_locked
from pulse_atlas.cloud.store import check
from pulse_atlas.cloud.providers import Stop
from pulse_atlas.cloud.contract import effective
from pulse_atlas.cloud.coordinator import digest

class Recovery(unittest.TestCase):
    def setUp(self):
        self.lab=fixture.Integration();self.lab.setUp();self.addCleanup(self.lab.doCleanups)
        self.lab.co.refresh();s=self.lab.state();r=s.current
        self.data=self.lab.session.objects[r.name][1]
        self.e=RecoveryEvidence(s.run,fixture.EPOCH,'f'*32,fixture.FILE,fixture.GEN,s.control.highest,s.control.high_digest,s.control.high_meta,s.control.accepted_version,r,'f'*64,digest(fixture.KEY),True,True,True)
    def prepare(self,e=None,new=None):
        return prepare_locked(e or self.e,old_bytes=self.data,new_bytes=self.data if new is None else new,new_generation=2,expected_note_digest=self.e.note_inventory_digest,expected_key_digest=self.e.key_digest,meters=self.lab.co.meters)
    def test_recovery_never_inherits_lease(self):
        s=self.prepare();self.assertFalse(effective(s.control,fixture.NOW))
        check(s,self.lab.clock.permit,fixture.FILE,'f'*32,fixture.GEN,fixture.NOW)
        unlocked=reopen_locked(s,exact_locked_state=s,independent_owner_approval=True,verified_copy_still_present=True)
        self.assertFalse(effective(unlocked.control,fixture.NOW));self.assertEqual(unlocked.control.highest,self.e.highest)
        self.assertEqual(unlocked.current.name,fixture.RUN+'/'+'f'*32+'/1')
    def test_stale_or_wrong_copy_blocked(self):
        for e in (replace(self.e,old_runtime_fenced=False),replace(self.e,epoch_reserved=False),replace(self.e,rollback_reviewed=False),replace(self.e,new_epoch=self.e.old_epoch),replace(self.e,highest_digest='0'*64)):
            with self.assertRaises(Stop):self.prepare(e)
        with self.assertRaises(Stop):self.prepare(new=self.data+b' ')
    def test_explicit_reopen(self):
        s=self.prepare()
        with self.assertRaises(Stop):reopen_locked(s,exact_locked_state=s,independent_owner_approval=False,verified_copy_still_present=True)

    def test_metadata_dispute_survives_epoch_recovery(self):
        from pulse_atlas.cloud.contract import begin,evaluate,Outcome
        locked=self.prepare()
        reopened=reopen_locked(locked,exact_locked_state=locked,independent_owner_approval=True,verified_copy_still_present=True)
        c=begin(reopened.control,fixture.NOW,'c'*32)
        self.assertEqual(c.high_meta,self.e.highest_meta)
        changed=replace(self.e.highest_meta,modified=self.e.highest_meta.modified+1)
        observation=evaluate(c,before=changed,payload=fixture.DATA,after=changed,media_time=fixture.NOW,complete=fixture.NOW+1)
        self.assertEqual(observation.outcome,Outcome.DENIED)
    def test_recovery_rejects_ineligible_same_version_meta(self):
        with self.assertRaises(Stop):self.prepare(replace(self.e,highest_meta=replace(self.e.highest_meta,trashed=True)))
        with self.assertRaises(Stop):self.prepare(replace(self.e,highest_meta=replace(self.e.highest_meta,downloadable=False)))
    def test_recovery_allows_higher_observed_version(self):
        nxt=self.e.highest+1
        meta=replace(self.e.highest_meta,version=str(nxt),sha256='a'*64)
        s=self.prepare(replace(self.e,highest=nxt,highest_digest='a'*64,highest_meta=meta))
        self.assertEqual(s.control.content_status,'REJECTED')
        check(s,self.lab.clock.permit,fixture.FILE,'f'*32,fixture.GEN,fixture.NOW)
        for status in ('ACCEPTED','METADATA_ONLY'):
            bad=replace(s,control=replace(s.control,content_status=status))
            with self.assertRaises(Stop):check(bad,self.lab.clock.permit,fixture.FILE,'f'*32,fixture.GEN,fixture.NOW)
    def test_check_rejects_corrupted_recovered_state(self):
        s=self.prepare()
        bad_digest=replace(s,control=replace(s.control,high_digest='0'*64,high_meta=replace(s.control.high_meta,sha256=None)))
        with self.assertRaises(Stop):check(bad_digest,self.lab.clock.permit,fixture.FILE,'f'*32,fixture.GEN,fixture.NOW)
        bad_sha=replace(s,control=replace(s.control,high_meta=replace(s.control.high_meta,sha256='0'*64)))
        with self.assertRaises(Stop):check(bad_sha,self.lab.clock.permit,fixture.FILE,'f'*32,fixture.GEN,fixture.NOW)
