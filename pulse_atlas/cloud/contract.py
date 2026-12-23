"""Executable planning specification, not a cloud client or production adapter."""
from dataclasses import dataclass, replace
from enum import Enum
import hashlib
import re

LEASE_SECONDS = 295  # proposed 5-second margin within maximum 300 seconds
ATTEMPT_SECONDS = 40 # proposed; measure before release
SUBMIT_MARGIN = 2
MAX_BYTES = 8 * 1024 * 1024
INT64_MAX = (1 << 63) - 1

class Outcome(str, Enum):
    SUCCESS = "SUCCESS"
    TRANSIENT = "TRANSIENT"
    UNVERIFIED = "UNVERIFIED"
    DENIED = "DENIED"
    RENEW = "RENEW"

RATES = frozenset({"rateLimitExceeded", "userRateLimitExceeded"})
DENIALS = frozenset({"appNotAuthorizedToFile", "domainPolicy"})
SERVERS = frozenset({500, 502, 503, 504})

def classify(status, reasons=(), *, proven_endpoint=True, structured=True,
             renewed=False, budget=True):
    """status and sanitized reason codes from exact authenticated Drive GET.
    No message-text heuristic. Unknown/mixed reason cannot preserve a lease.
    Metadata/file identity denials are handled separately.
    """
    if not proven_endpoint or not structured or type(status) is not int:
        return Outcome.UNVERIFIED
    if not isinstance(reasons, (tuple,list)) or any(type(x) is not str for x in reasons):
        return Outcome.UNVERIFIED
    rs = frozenset(reasons)
    if status == 401 and rs <= {"authError"}:
        return Outcome.RENEW if not renewed and budget else Outcome.UNVERIFIED
    if status == 404 and rs <= {"notFound"}:
        return Outcome.DENIED
    if status == 403 and rs and rs <= DENIALS:
        return Outcome.DENIED
    if status == 403 and rs and rs <= RATES:
        return Outcome.TRANSIENT
    if status == 429 and rs <= RATES:
        return Outcome.TRANSIENT
    if status in SERVERS and rs <= {"backendError", "internalError"}:
        return Outcome.TRANSIENT
    return Outcome.UNVERIFIED

@dataclass(frozen=True)
class Meta:
    id: str
    version: str
    size: int
    modified: int  # synthetic UTC scalar; real parser must validate RFC3339
    mime: str = "text/csv"
    trashed: bool = False
    downloadable: bool = True
    sha256: str | None = None
    md5: str | None = None

def version(m):
    raw = m.version
    if type(raw) is not str or not re.fullmatch("[1-9][0-9]{0,18}", raw):
        return None
    n = int(raw)
    return n if n <= INT64_MAX else None

def trustworthy_meta(m):
    return (type(m.size) is int and 0 < m.size <= INT64_MAX
            and type(m.modified) is int and type(m.trashed) is bool
            and type(m.downloadable) is bool and isinstance(m.mime,str) and bool(m.mime)
            and all(x is None or isinstance(x,str) and re.fullmatch(p,x)
                    for x,p in [(m.sha256,"[a-f0-9]{64}"),(m.md5,"[a-f0-9]{32}")]))

def valid_meta(m):
    return trustworthy_meta(m) and m.size<=MAX_BYTES

def known_conflict(a,b):
    # Conflicting present trustworthy immutable evidence at the same version.
    # Absence of optional checksum isn't itself a contradiction.
    return any(x is not None and y is not None and x != y
               for x,y in [(a.size,b.size),(a.modified,b.modified),(a.mime,b.mime),
                           (a.sha256,b.sha256),(a.md5,b.md5)])

@dataclass(frozen=True)
class Control:
    epoch: str = "epoch-1"
    generation: str = "source-1"  # never reused, new exact identity requires admin baseline
    file_id: str = "synthetic-a"
    schema: int = 1
    revision: int = 0
    state: str = "UNVERIFIED"
    lease: int | None = None
    lease_origin: int | None = None # E that originally established this lease
    fence: str | None = None
    start: int | None = None
    deadline: int | None = None
    highest: int = 0
    high_meta: Meta | None = None
    high_digest: str | None = None
    accepted_version: int = 0
    accepted_name: str | None = None
    accepted_generation: int | None = None
    accepted_digest: str | None = None
    content_status: str = "NONE"
    result_fence: str | None = None
    prior_lease: int | None = None
    evidence_time: int | None = None
    media_completed: int | None = None
    classification: str | None = None
    reason: str | None = None

def effective(c, now, *, confirmed=True, matching=True, clock_ok=True):
    return bool(confirmed and matching and clock_ok and c.schema == 1
                and c.state == "AUTHORIZED" and c.lease is not None and now < c.lease)

def begin(c, now, fence):
    """Model a positively confirmed transaction. Never call Drive from an
    unconfirmed begin or reopen an abandoned CHECKING via ordinary traffic."""
    if c.schema != 1 or c.state not in {"AUTHORIZED", "UNVERIFIED"} or not fence or fence in {c.fence,c.result_fence}:
        return None
    return replace(c, state="CHECKING", fence=fence, revision=c.revision+1,
                   start=now, deadline=now+ATTEMPT_SECONDS, prior_lease=c.lease,
                   lease=None, content_status="CHECKING", result_fence=None,
                   evidence_time=None,media_completed=None,classification=None,reason=None)

def may_call(c, now, *, confirmed=True, clock_ok=True):
    return bool(confirmed and clock_ok and c.schema == 1 and c.state == "CHECKING"
                and c.start is not None and c.deadline is not None
                and c.start <= now and now+SUBMIT_MARGIN < c.deadline)

@dataclass(frozen=True)
class Evidence:
    outcome: Outcome
    reason: str
    highest: int
    high_meta: Meta | None
    high_digest: str | None
    complete: int
    media_time: int | None = None
    content_status: str = "REJECTED"

def evaluate(c, *, before=None, payload=None, after=None, media_time=None,
             complete, failure=None, content_valid=False):
    """Evaluate trusted metadata responses in observation order. On renewal
    retain earlier trusted observations in the real adapter; this model tests
    each evidence pair, not the credential or network path."""
    h,hm,hd = c.highest,c.high_meta,c.high_digest
    def result(o,why,success=False,status="REJECTED"):
        return Evidence(o,why,h,hm,hd,complete,media_time if success else None,status)
    if c.state != "CHECKING":
        return result(Outcome.UNVERIFIED,"NO_BARRIER")
    # Provider metadata can establish H even when content validation later fails.
    # Accumulate every trustworthy exact-ID version (including later metadata
    # following an earlier issue) before selecting the terminal category.
    dispute=False; invalid=False
    for m in (before,after):
        if m is None: continue
        if not isinstance(m.id,str) or not m.id:
            invalid=True;continue
        if m.id != c.file_id:
            dispute=True;continue
        n=version(m)
        if n is None: invalid=True;continue
        if n < h:dispute=True
        elif n > h:
            h,hm,hd=n, m if trustworthy_meta(m) else None, None
        elif trustworthy_meta(m):
            if hm is None:
                if hd and m.sha256 and m.sha256!=hd:dispute=True
                else:hm=m
            elif known_conflict(hm,m) or (hd and m.sha256 and m.sha256!=hd):dispute=True
            else:hm=replace(hm,sha256=hm.sha256 or m.sha256,md5=hm.md5 or m.md5)
        if hm and hd and hm.sha256 and hm.sha256!=hd:dispute=True
        if not valid_meta(m):invalid=True
        # Boolean false must be explicit, not missing.
        if (m.trashed is True or m.downloadable is False
                or (isinstance(m.mime,str) and m.mime and m.mime != "text/csv")):
            dispute=True
    if dispute or failure is Outcome.DENIED:return result(Outcome.DENIED,"SOURCE_DISPUTE_OR_DENIED")
    if invalid:return result(Outcome.UNVERIFIED,"INVALID_METADATA")
    digest=None
    if payload is not None:
        if type(payload) is not bytes or before is None:
            return result(Outcome.UNVERIFIED,"MISSING_MEDIA_EVIDENCE")
        if type(media_time) is not int or c.start is None or not(c.start <= media_time <= complete):
            return result(Outcome.UNVERIFIED,"INVALID_EVIDENCE_TIME")
        if len(payload)!=before.size or not 0<len(payload)<=MAX_BYTES:
            return result(Outcome.UNVERIFIED,"INCOMPLETE_MEDIA")
        digest=hashlib.sha256(payload).hexdigest()
        md5=hashlib.md5(payload).hexdigest()
        expected_meta=hm if version(before)==h and hm is not None else before
        if ((expected_meta.sha256 is not None and expected_meta.sha256!=digest)
            or (expected_meta.md5 is not None and expected_meta.md5!=md5)):
            return result(Outcome.UNVERIFIED,"CHECKSUM_MISMATCH")
        if after is not None and before != after:
            return result(Outcome.UNVERIFIED,"UNSTABLE_METADATA")
        if hd is not None and version(before)==h and hd!=digest:
            if after is not None and before == after:
                return result(Outcome.DENIED,"SAME_VERSION_DIGEST_DISPUTE")
            return result(Outcome.UNVERIFIED,"CHECKSUM_MISMATCH")
    if before is not None and after is not None and before != after:
        return result(Outcome.UNVERIFIED,"UNSTABLE_METADATA")
    if failure is not None:
        if failure not in {Outcome.DENIED,Outcome.TRANSIENT,Outcome.UNVERIFIED}:
            return result(Outcome.UNVERIFIED,"NO_TERMINAL_OUTCOME")
        return result(failure,"CLASSIFIED_FAILURE")
    if before is None or after is None or type(payload) is not bytes:
        return result(Outcome.UNVERIFIED,"MISSING_MEDIA_EVIDENCE")
    hd=digest
    return result(Outcome.SUCCESS,"FULL_MEDIA_VERIFIED",True,
                  "ELIGIBLE_FOR_SEPARATE_ACCEPTANCE" if content_valid else "CONTENT_REJECTED_AUTHORIZED")

@dataclass(frozen=True)
class Submission:
    key: tuple
    result: Evidence
    submitted: int
    original_prior: int | None
    deadline: int

def key(c):
    return (c.schema,c.epoch,c.generation,c.file_id,c.fence,c.revision,c.deadline)

def submit(c,e,now,*,confirmed=True,clock_ok=True):
    """Model a single admitted RPC. No registration on ambiguous/late result."""
    if not may_call(c,now,confirmed=confirmed,clock_ok=clock_ok):return None
    if type(e.complete) is not int or not(c.start<=e.complete<=now<c.deadline):return None
    if e.outcome==Outcome.SUCCESS and (e.media_time is None or not(c.start<=e.media_time<=e.complete)):return None
    if (not isinstance(e.outcome, Outcome) or e.outcome==Outcome.RENEW
            or type(e.highest) is not int or not c.highest<=e.highest<=INT64_MAX):return None
    return Submission(key(c),e,now,c.prior_lease,c.deadline)

def commit(c,s,*,confirmed,finished):
    """Pure model of a provider-confirmed serialized commit. The commit
    coordinator, SDK and real RPC retries remain empirical F07 work."""
    if not confirmed or s is None or c.state!="CHECKING" or key(c)!=s.key or finished<s.submitted:
        return c
    e=s.result
    state,lease,origin="UNVERIFIED",None,None
    if e.outcome==Outcome.DENIED:state="DENIED"
    elif e.outcome==Outcome.SUCCESS:state,lease,origin="AUTHORIZED",e.media_time+LEASE_SECONDS,e.media_time
    elif e.outcome==Outcome.TRANSIENT and s.original_prior is not None:
        state,lease,origin="AUTHORIZED",s.original_prior,c.lease_origin
    return replace(c,state=state,lease=lease,lease_origin=origin,revision=c.revision+1,
                   highest=e.highest,high_meta=e.high_meta,high_digest=e.high_digest,
                   content_status=e.content_status,result_fence=c.fence,
                   evidence_time=e.complete,media_completed=e.media_time,
                   classification=e.outcome.value,reason=e.reason,
                   prior_lease=None)

def lock_for_reanchor(c,new_epoch,new_generation,new_id):
    """Owner-authorized administrative fencing only, no baseline activation.
    The old record must be retained as lineage outside this model."""
    if not(new_epoch!=c.epoch and new_generation!=c.generation and new_id!=c.file_id):
        raise ValueError("fresh identity/epoch/generation required")
    return Control(epoch=new_epoch,generation=new_generation,file_id=new_id,
                   state="RECOVERY_LOCKED",revision=c.revision+1)
