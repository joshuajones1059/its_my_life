from dataclasses import replace
import unittest
from pulse_atlas.cloud.run_manifest import Scope,CORE,validate
from pulse_atlas.cloud.providers import Permit,Stop
NOW=1797850000
P='demo-pulse-local';R='pulse-feas-'+'a'*16
S=Scope(Permit(P,R,NOW+600),'123456789012','us-east1',R,'pulse-feas-'+'b'*16,R,P+'-'+'a'*16,'fixture-runtime@'+P+'.iam.gserviceaccount.com','fixture-reader@'+P+'.iam.gserviceaccount.com','synthetic-file-only',R,'c'*40,'sha256:'+'d'*64,R,'e'*64,'f'*64,'a'*32,'b'*32,NOW+1200,'synthetic approval record',CORE,'0.25','0.57',NOW,False,False,True,True,True)
class Manifest(unittest.TestCase):
    def test_exact_reuse(self):
        self.assertEqual(validate(S,NOW,for_deploy=True)['gross_projected_total'],'0.82')
    def test_budget_and_alert(self):
        for m in (replace(S,gross_verified='2.8'),replace(S,alert_fired=True),replace(S,gross_verified='1.05'),replace(S,gross_verified='0.75'),replace(S,alert_fired=None)):
            with self.assertRaises(Stop):validate(m,NOW)
        validate(replace(S,alert_fired=True,alert_reviewed=True),NOW)
        validate(replace(S,gross_verified='0.75',alert_reviewed=True),NOW)
    def test_no_approval_or_stale(self):
        for m in (replace(S,approval_reference=''),replace(S,gross_observed_at=NOW-901),replace(S,independently_verified=False),replace(S,cleanup_deadline=NOW+601)):
            with self.assertRaises(Stop):validate(m,NOW)
    def test_no_new_project_or_wrong_scope(self):
        for m in (replace(S,approved_ops=CORE|{'create-project'}),replace(S,database='(default)'),replace(S,restore_database=R),replace(S,reader_email=S.runtime_email)):
            with self.assertRaises(Stop):validate(m,NOW)
    def test_image_proposal_not_deployment(self):
        proposal=replace(S,image_digest=None,approved_ops=CORE|{'build-pinned-image'})
        validate(proposal,NOW)
        with self.assertRaises(Stop):validate(proposal,NOW,for_deploy=True)

    def test_disposable_copy_not_existing_source(self):
        ops=CORE|{'create-one-synthetic-copy','update-registered-synthetic-copy'}
        validate(replace(S,approved_ops=ops,original_fixture_id='original-fixture-only'),NOW)
        for m in (replace(S,approved_ops=ops,original_fixture_id=S.synthetic_file),replace(S,approved_ops=CORE|{'update-registered-synthetic-copy'})):
            with self.assertRaises(Stop):validate(m,NOW)

    def test_revocation_only_of_registered_disposable_grant(self):
        ops=CORE|{'revoke-registered-reader-grant'}
        for incomplete in (ops,ops|{'create-one-synthetic-copy'},ops|{'grant-exact-reader-file'}):
            with self.assertRaises(Stop):validate(replace(S,approved_ops=incomplete,original_fixture_id='original-fixture-only'),NOW)
        validate(replace(S,approved_ops=ops|{'create-one-synthetic-copy','grant-exact-reader-file'},original_fixture_id='original-fixture-only'),NOW)

    def test_recovery_deployment_mode_positive_and_negative(self):
        rest='pulse-feas-'+'b'*16
        rec_ops=CORE|{'fence-old-runtime','initialize-recovery-epoch','copy-verified-cache','reopen-recovery','restore-point-in-time-clone'}
        rec=replace(S,database=rest,restore_database=rest,service=rest,epoch='9'*32,
                    recovery_mode=True,prior_epoch=S.epoch,prior_service=R,old_runtime_fenced=True,approved_ops=rec_ops)
        out=validate(rec,NOW,for_deploy=True)
        self.assertEqual(out['mode'],'recovery')
        self.assertEqual(out['run'],R)
        self.assertEqual(out['database'],rest)
        self.assertEqual(out['service'],rest)
        # Also valid with scheduled native backup restore op.
        validate(replace(rec,approved_ops=(rec_ops-{'restore-point-in-time-clone'})|{'restore-exact-backup'}),NOW,for_deploy=True)
        # Negative cases in recovery mode.
        for bad in (
            replace(rec,old_runtime_fenced=False),
            replace(rec,prior_epoch=rec.epoch),
            replace(rec,prior_epoch=None),
            replace(rec,prior_service=rest),
            replace(rec,database=R),
            replace(rec,service=R),
            replace(rec,approved_ops=rec_ops-{'fence-old-runtime'}),
            replace(rec,approved_ops=rec_ops-{'restore-point-in-time-clone'}),
        ):
            with self.assertRaises(Stop):validate(bad,NOW,for_deploy=True)
        # Standard mode rejects stray recovery fields.
        for bad_std in (
            replace(S,old_runtime_fenced=True),
            replace(S,prior_epoch='1'*32),
            replace(S,prior_service=R),
        ):
            with self.assertRaises(Stop):validate(bad_std,NOW)

    def test_companion_inventory_and_admin_harness_binding(self):
        good=replace(S,build_staging_bucket=P+'_us-east1_cloudbuild',
                     build_service_account='fixture-build@'+P+'.iam.gserviceaccount.com',
                     admin_harness_email='owner@example.invalid',
                     approved_ops=CORE|{'run-admin-harness'})
        validate(good,NOW)
        for bad in (
            replace(good,build_staging_bucket=S.bucket),
            replace(good,build_staging_bucket='BAD_BUCKET'),
            replace(good,build_service_account=S.runtime_email),
            replace(good,build_service_account='other@other-proj.iam.gserviceaccount.com'),
            replace(good,admin_harness_email=S.runtime_email),
            replace(good,admin_harness_email=None),
        ):
            with self.assertRaises(Stop):validate(bad,NOW)
