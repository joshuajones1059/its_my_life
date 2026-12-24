"""Single synthetic Drive -> Firestore -> immutable GCS integration candidate.
No application serving, no provisioning, no import-time network, no genuine data.
"""
from dataclasses import replace
from datetime import datetime,timezone
from decimal import Decimal
from math import isfinite
from types import MappingProxyType
import hashlib,json,re,secrets,time
from pulse_atlas.engine import Revision,Reading,MeterHistory,LOCAL,aware,ExportError
from .contract import begin,evaluate,submit,commit,effective,Outcome,classify,may_call,valid_meta,version
from .providers import Stop,ApiError,Ambiguous,CACHE_CAP,json_object
from .store import Ref,hexhash
from .telemetry import elapsed_ms
from .validation import verified_revision,ROW_CAP,KNOWN
UTC=timezone.utc
def digest(b):return hashlib.sha256(b).hexdigest()

def encode(rev):
    rows=[[m,t.isoformat(),str(r.kwh),r.quality,r.collected.isoformat()] for (m,t),r in sorted(rev.readings.items())]
    raw=json.dumps({'schema':1,'raw_digest':rev.digest,'imported':rev.imported_at.isoformat(),'rows':rows},separators=(',',':')).encode()
    if len(raw)>CACHE_CAP:raise Stop('normalized size')
    return raw

def decode_revision(raw,expected,meters):
    if len(raw)>CACHE_CAP or digest(raw)!=expected.digest:raise Stop('cache digest')
    d=json_object(raw)
    if set(d)!= {'schema','raw_digest','imported','rows'} or type(d['schema']) is not int or d['schema']!=1 or d['raw_digest']!=expected.raw_digest or not isinstance(d['rows'],list) or not 0<len(d['rows'])<=ROW_CAP:raise Stop('cache schema')
    out={};hist={}
    try:
        imported=aware(d['imported'])
        for row in d['rows']:
            if not isinstance(row,list) or len(row)!=5 or any(type(v)is not str for v in row):raise Stop('normalized row')
            m,t,k,q,col=row;a=aware(t);b=aware(col);kwh=Decimal(k)
            if (m not in meters or a.isoformat()!=t or b.isoformat()!=col or a.minute%15 or a.second or a.microsecond
                or not kwh.is_finite() or kwh.is_signed() or not isfinite(float(kwh)) or kwh!=0 and float(kwh)==0
                or q not in KNOWN or (m,a) in out):raise Stop('normalized row')
            out[m,a]=Reading(kwh,q,b)
            day=a.astimezone(LOCAL).date()
            h=hist.get(m)
            hist[m]=MeterHistory(min(day,h.oldest) if h else day,max(b,h.latest_collected) if h else b)
    except (ValueError,TypeError,ArithmeticError):raise Stop('normalized value') from None
    if set(hist)!=meters:raise Stop('meter inventory')
    return Revision(d['raw_digest'],imported,MappingProxyType(out),MappingProxyType(hist))

class Coordinator:
    def __init__(self,store,reader,objects,*,key,expected_key_hash,baseline_digest,approved_meters,telemetry=None):
        if (reader.http.clock is not store.clock or objects.http.clock is not store.clock or reader.file!=store.file_id
            or type(key)is not bytes or len(key)!=32 or not hexhash(expected_key_hash) or digest(key)!=expected_key_hash
            or not hexhash(baseline_digest) or not approved_meters or any(not re.fullmatch('[0-9a-f]{24}',m) for m in approved_meters)):
            raise Stop('fixture contract')
        self.store=store;self.reader=reader;self.objects=objects;self.key=key
        self.baseline=baseline_digest;self.meters=frozenset(approved_meters);self.clock=store.clock;self.telemetry=telemetry
    def _emit(self,op,started,outcome):
        if self.telemetry is not None:self.telemetry.record(op,duration_ms=elapsed_ms(started),outcome=outcome)
    def read(self,cutoff):return self.store.read(cutoff)[0]
    def change(self,s,cutoff,**kw):
        new=replace(s,serial=s.serial+1,**kw)
        if not self.store.update(s,new,cutoff):raise Stop('superseded or cutoff')
        return new
    def current(self,s,cutoff):
        if self.read(cutoff)!=s or not effective(s.control,self.clock.now()):raise Stop('authority changed')
    def refresh(self):
        started=time.monotonic()
        runend=self.clock.permit.expires
        s=self.read(runend);c=begin(s.control,self.clock.now(),secrets.token_hex(16))
        if c is None:
            self._emit('refresh_rejected',started,'blocked');return 'BLOCKED'
        retired=s.retired+((s.active.name,) if s.active else ())
        if len(retired)>8:
            self._emit('refresh_rejected',started,'blocked');return 'CLEANUP_REQUIRED'
        s=self.change(s,c.deadline,control=c,active=None,retired=retired)
        # Begin CHECKING positively confirmed before token or Drive call.
        work=c;renewed=False;payload=None
        try:self.reader.mint(c.deadline)
        except Stop:
            failure=Outcome.UNVERIFIED
            e=evaluate(work,complete=self.clock.now(),failure=failure)
        else:
            while True:
                before=after=payload=E=failure=None
                for stage in ('pre','media','post'):
                    if self.read(c.deadline)!=s or not may_call(c,self.clock.now()):raise Stop('stale fence')
                    try:
                        if stage=='pre':
                            before=self.reader.metadata(c.deadline)
                            probe=evaluate(work,before=before,complete=self.clock.now())
                            if before.id!=c.file_id or not valid_meta(before) or not version(before) or probe.outcome==Outcome.DENIED:
                                failure=probe.outcome;break
                        elif stage=='media':
                            payload=self.reader.media(c.deadline);E=self.clock.now()
                        else:after=self.reader.metadata(c.deadline)
                    except ApiError as err:
                        failure=classify(err.status,err.reasons,structured=err.structured,
                                         renewed=renewed,budget=may_call(c,self.clock.now()))
                        break
                    except Stop:
                        failure=Outcome.UNVERIFIED;break
                e=evaluate(work,before=before,payload=payload,after=after,media_time=E,
                           complete=self.clock.now(),failure=failure)
                if failure!=Outcome.RENEW or e.reason!='NO_TERMINAL_OUTCOME':break
                work=replace(work,highest=e.highest,high_meta=e.high_meta,high_digest=e.high_digest)
                if self.read(c.deadline)!=s or not may_call(c,self.clock.now()):raise Stop('stale fence')
                try:self.reader.mint(c.deadline)
                except Stop:
                    e=replace(e,outcome=Outcome.UNVERIFIED,reason='RENEW_FAILED',complete=self.clock.now());break
                renewed=True
        admission=submit(c,e,self.clock.now())
        if admission is None:
            self._emit('refresh_rejected',started,'error');return 'CHECKING'
        next_c=commit(c,admission,confirmed=True,finished=self.clock.now())
        if e.outcome==Outcome.SUCCESS:next_c=replace(next_c,content_status='PENDING_VALIDATION')
        s=self.change(s,c.deadline,control=next_c)
        if e.outcome!=Outcome.SUCCESS:
            self._emit('refresh_rejected',started,{'AUTHORIZED':'authorized','DENIED':'denied','UNVERIFIED':'unverified'}.get(next_c.state,'error'))
            return next_c.state
        self.current(s,next_c.lease)
        return self.accept(s,payload,started=started)
    def accept(self,s,payload,*,started=None):
        t0=time.monotonic() if started is None else started
        c=s.control;deadline=min(c.lease,self.clock.permit.expires)
        if c.content_status!='PENDING_VALIDATION' or digest(payload)!=c.high_digest:raise Stop('unbound evidence')
        self.current(s,deadline)
        prior=None
        if s.current:
            prior=decode_revision(self.objects.read(s.current.name,s.current.generation,deadline),s.current,self.meters)
        try:
            if prior is None and digest(payload)!=self.baseline:raise ExportError('independent baseline mismatch')
            rev=verified_revision(payload,self.key,datetime.fromtimestamp(c.media_completed,UTC),self.meters,prior)
            if set(rev.meters)!=self.meters:raise ExportError('incomplete meter inventory')
        except ExportError:
            self.change(s,deadline,control=replace(c,content_status='CONTENT_REJECTED_AUTHORIZED',revision=c.revision+1))
            self._emit('refresh_rejected',t0,'rejected')
            return 'CONTENT_REJECTED'
        self.current(s,deadline)
        if s.current and rev.digest==s.current.raw_digest:
            ref=replace(s.current,version=c.highest)
            self.change(s,deadline,current=ref,control=replace(c,accepted_version=c.highest,content_status='METADATA_ONLY',revision=c.revision+1))
            self._emit('refresh_unchanged',t0,'unchanged')
            return 'UNCHANGED_CONTENT'
        if s.active or c.highest<=c.accepted_version or len(s.retired)>=8:raise Stop('candidate unavailable')
        normalized=encode(rev)
        ref=Ref(s.run+'/'+c.epoch+'/'+str(s.seq+1),c.highest,rev.digest,digest(normalized),None,c.result_fence,min(deadline,self.clock.now()+30))
        s=self.change(s,ref.end,seq=s.seq+1,active=ref)
        self.current(s,ref.end)
        try:g=self.objects.create(ref.name,normalized,ref.end)
        except Ambiguous:
            # Reconcile exact reserved name only; no upload retry.
            g,_=self.objects.metadata(ref.name,ref.end)
        self.current(s,ref.end)
        found=self.objects.read(ref.name,g,ref.end)
        if digest(found)!=ref.digest or found!=normalized:raise Stop('candidate mismatch')
        registered=replace(ref,generation=g)
        s=self.change(s,ref.end,active=registered)
        self.current(s,ref.end)
        # Protected exact reference verified before promotion; no permission escalation.
        retired=s.retired+((s.previous.name,) if s.previous else ())
        new_c=replace(c,accepted_version=ref.version,accepted_name=ref.name,accepted_generation=g,
                      accepted_digest=ref.digest,revision=c.revision+1,content_status='ACCEPTED')
        s=self.change(s,ref.end,current=registered,previous=s.current,active=None,control=new_c,retired=retired)
        self.current(s,deadline)
        self._emit('refresh_import' if prior is None else 'refresh_changed',t0,'accepted')
        return 'ACCEPTED'
    def sweep(self,page_token=None):
        """One bounded page, no unrecognized-name deletion, exact generation only.
        No cross-epoch cleanup; call again from beginning to discover late arrivals."""
        end=self.clock.permit.expires;s=self.read(end);c=s.control
        if not effective(c,self.clock.now()):raise Stop('cleanup blocked')
        end=min(end,c.lease);items,next_token=self.objects.list_page(c.epoch,end,page_token)
        removed=unknown=0
        for name,g in items:
            s=self.read(end);self.current(s,end)
            if not name.startswith(s.run+'/'+c.epoch+'/'):raise Stop('foreign epoch')
            seq=int(name.rsplit('/',1)[1])
            if seq>s.seq:unknown+=1;continue
            if name in {r.name for r in (s.current,s.previous,s.active) if r}:continue
            # Names at/below allocation high water never reused.
            try:self.objects.delete(name,g,end)
            except ApiError as err:
                if err.status not in (404,412):raise
            except Ambiguous:
                # No implicit retry. Exact name inspection determines absence only.
                pass
            try:self.objects.metadata(name,end)
            except ApiError as err:
                if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
                removed+=1
                if name in s.retired:self.change(s,end,retired=tuple(n for n in s.retired if n!=name))
                continue
        # Check bounded retired names that may never have been uploaded.
        s=self.read(end)
        for name in s.retired[:8]:
            self.current(s,end)
            try:self.objects.metadata(name,end)
            except ApiError as err:
                if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
                s=self.change(s,end,retired=tuple(n for n in s.retired if n!=name))
        return dict(removed=removed,unknown=unknown,next_page_token=next_token)
