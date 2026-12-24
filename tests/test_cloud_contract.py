import hashlib
from dataclasses import replace
import unittest
from pulse_atlas.cloud.contract import *

DATA=b"synthetic,0.023\n"
SHA=hashlib.sha256(DATA).hexdigest()
MD5=hashlib.md5(DATA).hexdigest()
META=Meta("synthetic-a","10",len(DATA),100,sha256=SHA,md5=MD5)
BASE=Control(state="AUTHORIZED",lease=295,highest=9,accepted_version=9)
def check(c=BASE):return begin(c,240,"observation-10")
def success(c=None, **kw):
    c=c or check();x=dict(before=META,payload=DATA,after=META,media_time=246,complete=249,content_valid=True)
    x.update(kw);return evaluate(c,**x)
def publish(c, e, at=250, done=251):
    return commit(c,submit(c,e,at),confirmed=True,finished=done)

class Classifier(unittest.TestCase):
    def test_one_token_renewal(self):
        self.assertEqual(classify(401,("authError",)),Outcome.RENEW)
        self.assertEqual(classify(401,("authError",),renewed=True),Outcome.UNVERIFIED)
        self.assertEqual(classify(401,("authError",),budget=False),Outcome.UNVERIFIED)
    def test_403_rate_not_latched(self):
        for reason in RATES:self.assertEqual(classify(403,(reason,)),Outcome.TRANSIENT)
    def test_403_confirmed_access_restriction(self):
        for reason in DENIALS:self.assertEqual(classify(403,(reason,)),Outcome.DENIED)
    def test_unknown_or_mixed_403(self):
        for reasons in [(),("unknown",),("insufficientFilePermissions",),("rateLimitExceeded","domainPolicy")]:
            self.assertEqual(classify(403,reasons),Outcome.UNVERIFIED)
    def test_404_cause_not_inferred(self):
        self.assertEqual(classify(404,("notFound",)),Outcome.DENIED)
        self.assertEqual(classify(404,("notFound",),proven_endpoint=False),Outcome.UNVERIFIED)
    def test_recognized_transient(self):
        for code,reason in [(429,("rateLimitExceeded",)),(500,()),(502,()),(503,("backendError",)),(504,())]:
            self.assertEqual(classify(code,reason),Outcome.TRANSIENT)
    def test_malformed_and_unsupported_response(self):
        for code in [200,206,302,400,418,501]:
            self.assertEqual(classify(code),Outcome.UNVERIFIED)
        self.assertEqual(classify(429,structured=False),Outcome.UNVERIFIED)
        self.assertEqual(classify(503,("domainPolicy",)),Outcome.UNVERIFIED)

class EvidenceTests(unittest.TestCase):
    def test_full_media_success(self):
        e=success();self.assertEqual(e.outcome,Outcome.SUCCESS);self.assertEqual(e.highest,10);self.assertEqual(e.high_digest,SHA)
    def test_metadata_only_not_authorized(self):
        self.assertEqual(success(payload=None).outcome,Outcome.UNVERIFIED)
    def test_bad_length_not_authorized(self):
        self.assertEqual(success(payload=DATA[:-1]).outcome,Outcome.UNVERIFIED)
    def test_bad_hash_not_authorized(self):
        self.assertEqual(success(payload=b"x"*len(DATA)).outcome,Outcome.UNVERIFIED)
    def test_changed_id_denied(self):
        self.assertEqual(success(after=replace(META,id="different")).outcome,Outcome.DENIED)
    def test_not_downloadable_or_trashed_denied(self):
        for m in [replace(META,downloadable=False),replace(META,trashed=True),replace(META,mime="application/vnd.google-apps.document")]:
            self.assertEqual(success(before=m).outcome,Outcome.DENIED)
    def test_missing_mime_id_not_definite_denial(self):
        for m in [replace(META,mime=None),replace(META,id=None)]:
            self.assertEqual(success(before=m).outcome,Outcome.UNVERIFIED)
    def test_accumulate_optional_checksums_and_detect_conflict(self):
        empty=replace(META,sha256=None,md5=None)
        c=check(replace(BASE,highest=10,high_meta=empty))
        e=success(c,before=empty,after=META)
        self.assertEqual(e.outcome,Outcome.UNVERIFIED)
        self.assertEqual(e.high_meta.sha256,SHA)
        p=publish(c,e)
        nxt=begin(p,300,"next")
        other=replace(META,sha256="0"*64)
        r=evaluate(nxt,before=other,complete=305)
        self.assertEqual(r.outcome,Outcome.DENIED)
        self.assertEqual(r.high_meta.sha256,SHA)
    def test_definite_denial_precedes_invalid_metadata(self):
        c=check()
        e=evaluate(c,before=replace(META,mime=None),complete=249,failure=Outcome.DENIED)
        self.assertEqual(e.outcome,Outcome.DENIED)
    def test_numeric_order_not_lexicographic(self):
        self.assertEqual(success().highest,10)
        self.assertEqual(success(after=replace(META,version="9")).outcome,Outcome.DENIED)
    def test_forward_motion_unverified_but_H_advances(self):
        e=success(after=replace(META,version="11"));self.assertEqual(e.outcome,Outcome.UNVERIFIED);self.assertEqual(e.highest,11)
    def test_same_version_contradictory_metadata(self):
        self.assertEqual(success(after=replace(META,size=META.size+1)).outcome,Outcome.DENIED)
    def test_same_version_prior_independent_digest(self):
        m=replace(META,sha256=None,md5=None)
        c=check(replace(BASE,highest=10,high_meta=m,high_digest="0"*64))
        self.assertEqual(success(c,before=m,after=m).outcome,Outcome.DENIED)
    def test_invalid_version_and_metadata(self):
        for version_text in ["0","01","x","9223372036854775808",1]:
            e=success(before=replace(META,version=version_text))
            self.assertEqual(e.outcome,Outcome.UNVERIFIED)
        oversized=replace(META,size=MAX_BYTES+1)
        self.assertEqual(success(before=oversized,after=oversized).outcome,Outcome.UNVERIFIED)
        self.assertEqual(success(before=oversized).outcome,Outcome.DENIED)
    def test_digest_rejection_separate_from_content_rejection(self):
        c=check();e=success(c,content_valid=False);p=publish(c,e)
        self.assertTrue(effective(p,251));self.assertEqual(p.accepted_version,9)
        self.assertEqual(p.highest,10);self.assertEqual(p.content_status,"CONTENT_REJECTED_AUTHORIZED")
    def test_explicit_deny_after_metadata(self):
        c=check();e=evaluate(c,before=META,complete=249,failure=Outcome.DENIED)
        self.assertEqual(publish(c,e).state,"DENIED");self.assertEqual(e.highest,10)
    def test_explicit_failure_precedence(self):
        c=check();e=evaluate(c,before=replace(META,downloadable=False),complete=249,failure=Outcome.TRANSIENT)
        self.assertEqual(e.outcome,Outcome.DENIED)
    def test_trustworthy_version_survives_invalid_media(self):
        c=check();p=publish(c,success(c,payload=None));self.assertEqual(p.highest,10);self.assertEqual(p.accepted_version,9);self.assertFalse(effective(p,251))
    def test_invalid_media_not_masked_by_transient_failure(self):
        c=check()
        trunc=evaluate(c,before=META,payload=DATA[:-1],media_time=246,complete=249,failure=Outcome.TRANSIENT)
        self.assertEqual(trunc.outcome,Outcome.UNVERIFIED)
        self.assertFalse(effective(publish(c,trunc),251))
        bad_sum=evaluate(c,before=META,payload=b"x"*len(DATA),media_time=246,complete=249,failure=Outcome.TRANSIENT)
        self.assertEqual(bad_sum.outcome,Outcome.UNVERIFIED)
        self.assertFalse(effective(publish(c,bad_sum),251))
        valid_meta=replace(META,sha256=None,md5=None)
        prior=check(replace(BASE,highest=10,high_meta=valid_meta,high_digest="0"*64))
        mismatch=evaluate(prior,before=valid_meta,payload=DATA,media_time=246,complete=249,failure=Outcome.TRANSIENT)
        self.assertEqual(mismatch.outcome,Outcome.UNVERIFIED)
        self.assertFalse(effective(publish(prior,mismatch),251))
        ok=evaluate(c,before=META,payload=DATA,media_time=246,complete=249,failure=Outcome.TRANSIENT)
        self.assertEqual(ok.outcome,Outcome.TRANSIENT)
        retained=publish(c,ok)
        self.assertEqual(retained.lease,295)
        self.assertIsNone(retained.high_digest)
        denied=evaluate(c,before=META,payload=DATA[:-1],media_time=246,complete=249,failure=Outcome.DENIED)
        self.assertEqual(denied.outcome,Outcome.DENIED)
    def test_newly_supplied_contradictory_sha256_preserves_high_meta_consistency(self):
        no_sha=replace(META,sha256=None)
        c=check(replace(BASE,highest=10,high_meta=no_sha,high_digest=SHA))
        bad=replace(META,sha256="0"*64)
        e=evaluate(c,before=bad,complete=249)
        self.assertEqual(e.outcome,Outcome.DENIED)
        self.assertIsNone(e.high_meta.sha256)
        self.assertEqual(e.high_digest,SHA)

class Timing(unittest.TestCase):
    def test_checking_and_ambiguous_barrier(self):
        c=check();self.assertFalse(effective(c,241));self.assertFalse(may_call(c,241,confirmed=False));self.assertTrue(may_call(c,241))
        self.assertFalse(may_call(c,241,clock_ok=False))
    def test_fixed_E_and_expiry(self):
        c=check();p=publish(c,success(c),done=600)
        self.assertEqual(p.lease,541);self.assertFalse(effective(p,600))
        self.assertTrue(effective(p,540));self.assertFalse(effective(p,541))
    def test_delayed_timely_success_has_no_extension(self):
        c=check();p=publish(c,success(c),done=300);self.assertEqual(p.lease,541);self.assertTrue(effective(p,300))
    def test_no_submission_after_D_or_margin(self):
        c=check();e=success(c)
        for now in [278,279,280,281]:self.assertIsNone(submit(c,e,now))
        self.assertIsNotNone(submit(c,e,277))
    def test_invalid_submission_outcome(self):
        c=check();e=success(c)
        self.assertIsNone(submit(c,replace(e,outcome="SUCCESS"),250))
        self.assertIsNone(submit(c,replace(e,highest=8),250))
    def test_late_evidence_cannot_publish(self):
        c=check();self.assertIsNone(submit(c,success(c,complete=281),281))
    def test_unconfirmed_publication_never_restores_lease(self):
        c=check();s=submit(c,success(c),250);p=commit(c,s,confirmed=False,finished=251);self.assertEqual(p,c);self.assertFalse(effective(p,251))
    def test_latched_denial_late_commit(self):
        c=check();e=evaluate(c,before=META,complete=249,failure=Outcome.DENIED)
        p=publish(c,e,done=301);self.assertEqual(p.state,"DENIED");self.assertIsNone(begin(p,302,"retry"))
    def test_transient_uses_prior_only(self):
        c=check();e=evaluate(c,before=META,complete=249,failure=Outcome.TRANSIENT)
        p=publish(c,e);self.assertEqual(p.lease,295);self.assertTrue(effective(p,294));self.assertFalse(effective(p,295))
        late=publish(c,e,done=300);self.assertFalse(effective(late,300))
    def test_no_prior_no_disclosure(self):
        c=check(Control());e=evaluate(c,complete=249,failure=Outcome.TRANSIENT)
        self.assertFalse(effective(publish(c,e),251))
    def test_unknown_invalidates_prior(self):
        c=check();e=evaluate(c,complete=249,failure=Outcome.UNVERIFIED);p=publish(c,e)
        self.assertEqual(p.state,"UNVERIFIED");self.assertIsNone(p.lease);self.assertFalse(effective(p,251))
    def test_abandoned_check_no_ordinary_recovery(self):
        c=check();self.assertIsNone(begin(c,400,"another"));self.assertFalse(effective(c,400));self.assertFalse(may_call(c,400))
    def test_late_result_fenced_on_reanchor(self):
        c=check();s=submit(c,success(c),250)
        new=lock_for_reanchor(c,"epoch-2","source-2","synthetic-new")
        self.assertEqual(commit(new,s,confirmed=True,finished=251),new);self.assertFalse(effective(new,251))
    def test_old_result_fenced_on_same_source_next_observation(self):
        c=check();s=submit(c,success(c),250);p=commit(c,s,confirmed=True,finished=251)
        newer=begin(p,490,"observation-11");self.assertEqual(commit(newer,s,confirmed=True,finished=491),newer)
    def test_final_disclosure_requires_current_context(self):
        c=check();p=publish(c,success(c));self.assertFalse(effective(p,252,matching=False))
        self.assertFalse(effective(p,252,confirmed=False));self.assertFalse(effective(p,252,clock_ok=False))
    def test_reanchor_cannot_recycle_identity(self):
        with self.assertRaises(ValueError):lock_for_reanchor(check(),"epoch-1","source-2","new")
if __name__=="__main__":unittest.main()
