"""Validate explicit external approvals and exact inventory for a single synthetic run.
Pure planning only; no cloud access, creation, deletion or inferred authorization.
"""
from dataclasses import dataclass
from decimal import Decimal
import re
from .providers import Permit,Stop
from .store import hexhash

@dataclass(frozen=True)
class Scope:
    permit:Permit
    project_number:str
    region:str
    database:str
    restore_database:str
    service:str
    bucket:str
    runtime_email:str
    reader_email:str
    synthetic_file:str
    artifact_repo:str
    source_commit:str
    image_digest:str|None
    secret:str
    key_sha256:str
    baseline_digest:str
    epoch:str
    source_generation:str
    cleanup_deadline:int
    approval_reference:str
    approved_ops:frozenset
    gross_verified:str
    gross_projected_additional:str
    gross_observed_at:int
    alert_fired:bool
    alert_reviewed:bool
    project_active:bool
    billing_enabled:bool
    independently_verified:bool
    original_fixture_id:str|None=None

# No wildcard or project creation, no collector or genuine file operation.
CORE=frozenset({'mint-read-only-reader','initialize-run-state','deploy-private-service','invoke-synthetic-service','cleanup-registered-resources'})
PROVISION=frozenset({'enable-specific-apis','create-named-database','create-dedicated-bucket','create-dedicated-registry','build-pinned-image','create-synthetic-key-secret','create-runtime-identity','create-reader-identity','grant-exact-runtime-roles','grant-exact-reader-file','create-one-synthetic-copy','update-registered-synthetic-copy','revoke-registered-reader-grant'})
OPTIONAL=frozenset({'create-backup-schedule','restore-exact-backup','restore-point-in-time-clone',
                   'fence-old-runtime','initialize-recovery-epoch','copy-verified-cache','reopen-recovery'})

def money(s):
    if type(s)is not str or not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,6})?',s):raise Stop('gross evidence shape')
    return Decimal(s)

def validate(s,now,*,for_deploy=False):
    if type(now)is not int or not 0<s.permit.expires-now<=3600 or type(s.cleanup_deadline)is not int or not s.permit.expires+300<=s.cleanup_deadline<=now+72*3600:raise Stop('finite runtime and cleanup windows')
    if type(s.approval_reference)is not str or not s.approval_reference or any(v is not True for v in (s.independently_verified,s.project_active,s.billing_enabled)):raise Stop('approval/preflight incomplete')
    if type(s.gross_observed_at)is not int or not 0<=now-s.gross_observed_at<=900:raise Stop('gross evidence stale')
    gross,additional=money(s.gross_verified),money(s.gross_projected_additional)
    if (type(s.alert_fired)is not bool or type(s.alert_reviewed)is not bool or gross+additional>Decimal('3')
        or (gross+additional>=Decimal('1') or s.alert_fired) and not s.alert_reviewed):raise Stop('spend threshold')
    p=s.permit.project;r=s.permit.run
    if (not re.fullmatch('[0-9]{6,20}',s.project_number) or not re.fullmatch('[a-z]+-[a-z]+[0-9]',s.region)
        or s.database!=r or s.service!=r or not re.fullmatch(r'pulse-feas-[a-f0-9]{16}',s.restore_database)
        or s.restore_database==s.database or s.bucket!=p+'-'+r[-16:] or s.artifact_repo!=r or s.secret!=r
        or not re.fullmatch(r'[a-f0-9]{40}',s.source_commit)
        or (s.image_digest is not None and not re.fullmatch(r'sha256:[a-f0-9]{64}',s.image_digest))
        or for_deploy and s.image_digest is None
        or not all(hexhash(h) for h in (s.key_sha256,s.baseline_digest))
        or not all(re.fullmatch('[a-f0-9]{32}',x) for x in (s.epoch,s.source_generation))
        or not re.fullmatch('[A-Za-z0-9_-]{10,200}',s.synthetic_file)):
        raise Stop('exact isolated resource names')
    for email in (s.runtime_email,s.reader_email):
        if not re.fullmatch(r'[a-z][a-z0-9-]{4,29}@'+re.escape(p)+r'\.iam\.gserviceaccount\.com',email):raise Stop('identity outside project')
    if s.runtime_email==s.reader_email or not isinstance(s.approved_ops,frozenset) or not CORE<=s.approved_ops<=CORE|PROVISION|OPTIONAL:raise Stop('scope mismatch')
    if s.image_digest is None and 'build-pinned-image' not in s.approved_ops:raise Stop('image source unspecified')
    if 'update-registered-synthetic-copy' in s.approved_ops and 'create-one-synthetic-copy' not in s.approved_ops:raise Stop('synthetic copy not registered')
    if 'create-one-synthetic-copy' in s.approved_ops and (type(s.original_fixture_id)is not str or not re.fullmatch('[A-Za-z0-9_-]{10,200}',s.original_fixture_id) or s.original_fixture_id==s.synthetic_file):raise Stop('original fixture must stay untouched')
    if 'revoke-registered-reader-grant' in s.approved_ops and not {'create-one-synthetic-copy','grant-exact-reader-file'}<=s.approved_ops:raise Stop('revocation requires registered disposable-copy grant')
    # No executable shell or provider mutator returned.
    return {'run':r,'runtime_cutoff':s.permit.expires,'cleanup_deadline':s.cleanup_deadline,
            'gross_projected_total':str(gross+additional),'approved_ops':sorted(s.approved_ops)}
