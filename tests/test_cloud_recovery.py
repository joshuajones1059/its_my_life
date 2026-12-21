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
        self.e=RecoveryEvidence(s.run,fixture.EPOCH,'f'*32,fixture.FILE,fixture.GEN,s.control.highest,s.control.high_digest,s.control.accepted_version,r,'f'*64,digest(fixture.KEY),True,True,True)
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
