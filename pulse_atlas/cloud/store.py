"""One isolated control document, native Firestore transactions; no DB/doc creation."""
from dataclasses import dataclass,asdict,fields
from contextvars import ContextVar
import collections,json,re
import grpc
from google.api_core import exceptions as exc
from google.cloud.firestore_v1.types import Document,Value,Write,Precondition,CommitRequest
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
from google.auth.transport.grpc import secure_authorized_channel
from google.auth.transport.requests import Request
from .contract import Control,Meta,LEASE_SECONDS,ATTEMPT_SECONDS,trustworthy_meta,valid_meta,version
from .providers import Stop,Ambiguous,json_object
TICKET=ContextVar('pulse_commit_ticket',default=None)
class Cutoff(Stop):pass

class _CallDetails(
    collections.namedtuple(
        '_CallDetails',
        ('method','timeout','metadata','credentials','wait_for_ready','compression'),
    ),
    grpc.ClientCallDetails,
):
    pass

class DispatchGuard(grpc.UnaryUnaryClientInterceptor):
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit'):
            ticket=TICKET.get()
            if ticket is None:raise Cutoff('unadmitted commit')
            clock,cutoff=ticket
            try:rem=clock.remaining(cutoff)
            except Stop:raise Cutoff('dispatch cutoff') from None
            timeout=rem if details.timeout is None else min(details.timeout,rem)
            details=_CallDetails(details.method,timeout,details.metadata,details.credentials,
                                 getattr(details,'wait_for_ready',None),getattr(details,'compression',None))
        return continuation(details,request)

def sdk_client(credentials,auth_request=None):
    """Explicit supplied runtime credentials; no ADC lookup on import or construction."""
    channel=secure_authorized_channel(credentials,auth_request or Request(),'firestore.googleapis.com:443',
                options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
    guarded=grpc.intercept_channel(channel,DispatchGuard())
    return FirestoreClient(transport=FirestoreGrpcTransport(channel=guarded))

@dataclass(frozen=True)
class Ref:
    name:str
    version:int
    raw_digest:str
    digest:str
    generation:int|None
    fence:str
    end:int

@dataclass(frozen=True)
class State:
    run:str
    serial:int
    control:Control
    seq:int=0
    current:Ref|None=None
    previous:Ref|None=None
    active:Ref|None=None
    retired:tuple=()

def hexhash(s):return type(s) is str and bool(re.fullmatch('[0-9a-f]{64}',s))
def eligible_meta(m):
    return valid_meta(m) and m.trashed is False and m.downloadable is True and m.mime=='text/csv'
def ref_valid(r,run,epoch,seq):
    if not isinstance(r,Ref):return False
    m=re.fullmatch(re.escape(run+'/'+epoch+'/')+r'([1-9][0-9]{0,18})',r.name) if isinstance(r.name,str) else None
    return bool(m and int(m[1])<=seq and type(r.version) is int and r.version>0 and hexhash(r.raw_digest)
                and hexhash(r.digest) and (r.generation is None or type(r.generation)is int and r.generation>0)
                and type(r.end)is int and type(r.fence)is str and r.fence)

def check(s,permit,file_id,epoch,generation,now=None):
    c=s.control
    if (s.run!=permit.run or c.file_id!=file_id or c.epoch!=epoch or c.generation!=generation
        or type(c.schema)is not int or c.schema!=1 or type(s.serial)is not int or s.serial<0
        or type(s.seq)is not int or not 0<=s.seq<2**63
        or type(c.revision)is not int or c.revision<0 or type(c.highest)is not int or type(c.accepted_version)is not int
        or not 0<=c.accepted_version<=c.highest<2**63 or c.state not in ('AUTHORIZED','UNVERIFIED','CHECKING','DENIED','RECOVERY_LOCKED')
        or c.content_status not in ('NONE','CHECKING','REJECTED','CONTENT_REJECTED_AUTHORIZED','PENDING_VALIDATION','ACCEPTED','METADATA_ONLY','ELIGIBLE_FOR_SEPARATE_ACCEPTANCE')
        or c.classification not in (None,'SUCCESS','TRANSIENT','UNVERIFIED','DENIED')
        or c.high_digest is not None and (c.highest==0 or c.high_meta is None or not hexhash(c.high_digest))
        or c.high_meta is not None and c.high_digest is not None and c.high_meta.sha256 is not None and c.high_meta.sha256!=c.high_digest
        or c.lease is not None and type(c.lease)is not int
        or c.state=='AUTHORIZED' and c.lease is None
        or c.state!='AUTHORIZED' and c.lease is not None
        or c.state=='CHECKING' and (not c.fence or type(c.start)is not int or type(c.deadline)is not int or c.deadline!=c.start+40)
        or c.high_meta is not None and (c.high_meta.id!=file_id or version(c.high_meta)!=c.highest or not trustworthy_meta(c.high_meta))
        or not isinstance(s.retired,tuple) or len(s.retired)>16):raise Stop('incompatible control')
    if c.state=='AUTHORIZED':
        if c.highest<=0 or c.high_meta is None or not eligible_meta(c.high_meta):
            raise Stop('invalid source evidence')
        if (any(type(v)is not int for v in (c.lease_origin,c.start,c.deadline,c.evidence_time))
            or c.lease!=c.lease_origin+LEASE_SECONDS or c.deadline!=c.start+ATTEMPT_SECONDS
            or not c.start<=c.evidence_time<c.deadline or c.prior_lease is not None
            or type(c.fence)is not str or not re.fullmatch('[a-f0-9]{32}',c.fence)
            or c.result_fence!=c.fence or c.classification not in ('SUCCESS','TRANSIENT')
            or now is not None and (c.evidence_time>now or c.lease_origin>now)):
            raise Stop('invalid lease provenance')
        if c.classification=='SUCCESS' and (c.media_completed!=c.lease_origin or not c.start<=c.lease_origin<=c.evidence_time
                                          or c.high_digest is None
                                          or c.content_status not in ('PENDING_VALIDATION','ACCEPTED','METADATA_ONLY','CONTENT_REJECTED_AUTHORIZED','ELIGIBLE_FOR_SEPARATE_ACCEPTANCE')):
            raise Stop('invalid lease origin')
        if c.classification=='TRANSIENT' and (c.media_completed is not None or c.lease_origin>c.start or c.content_status!='REJECTED'):
            raise Stop('invalid retained lease')
    elif c.state=='CHECKING':
        if (c.prior_lease is None)!=(c.lease_origin is None) or c.lease_origin is not None and (type(c.lease_origin)is not int or c.prior_lease!=c.lease_origin+LEASE_SECONDS or c.lease_origin>c.start):
            raise Stop('invalid prior lease')
    elif c.lease_origin is not None or c.prior_lease is not None:raise Stop('inactive lease provenance')
    refs=[r for r in (s.current,s.previous,s.active) if r is not None]
    if any(not ref_valid(r,s.run,epoch,s.seq) for r in refs):raise Stop('incompatible reference')
    names=[r.name for r in refs]
    for n in s.retired:
        m=re.fullmatch(re.escape(s.run+'/'+epoch+'/')+r'([1-9][0-9]{0,18})',n) if isinstance(n,str) else None
        if not m or int(m[1])>s.seq:raise Stop('incompatible retirement')
    if len(set(names+list(s.retired)))!=len(names)+len(s.retired):raise Stop('overlap')
    if s.active and (c.state!='AUTHORIZED' or c.content_status!='PENDING_VALIDATION' or s.active.fence!=c.result_fence
                       or s.active.version!=c.highest or s.active.raw_digest!=c.high_digest or s.active.end>c.lease):raise Stop('candidate binding')
    if s.previous and (s.previous.generation is None or not s.current or s.previous.version>=s.current.version):raise Stop('previous reference')
    if s.current:
        r=s.current
        if (r.generation is None or r.version!=c.accepted_version or
            (r.name,r.generation,r.digest)!=(c.accepted_name,c.accepted_generation,c.accepted_digest) or
            c.content_status in ('ACCEPTED','METADATA_ONLY') and r.version!=c.highest or
            r.version==c.highest and (c.high_digest!=r.raw_digest or c.high_meta is None or
                                      c.high_meta.sha256 is not None and c.high_meta.sha256!=r.raw_digest)):raise Stop('accepted reference')
    elif c.accepted_version!=0 or any(x is not None for x in (c.accepted_name,c.accepted_generation,c.accepted_digest)) or c.content_status in ('ACCEPTED','METADATA_ONLY'):
        raise Stop('missing accepted reference')
    return s

def decode(raw):
    def exact(cls,value):
        if not isinstance(value,dict) or set(value)!={f.name for f in fields(cls)}:raise Stop('incomplete schema')
    v=json_object(raw);exact(State,v);cv=v['control'];exact(Control,cv)
    if cv['high_meta'] is not None:exact(Meta,cv['high_meta']);cv['high_meta']=Meta(**cv['high_meta'])
    v['control']=Control(**cv)
    for k in ('current','previous','active'):
        if v[k] is not None:exact(Ref,v[k]);v[k]=Ref(**v[k])
    if not isinstance(v['retired'],list):raise Stop('invalid retirement')
    v['retired']=tuple(v['retired'])
    return State(**v)

class Firestore:
    def __init__(self,client,clock,database,file_id,epoch,generation):
        if not re.fullmatch(r'pulse-feas-[a-f0-9]{16}',database) or not re.fullmatch('[a-f0-9]{32}',epoch) or not re.fullmatch('[a-f0-9]{32}',generation):raise Stop('isolated database/epoch required')
        self.client=client;self.clock=clock;self.file_id=file_id;self.epoch=epoch;self.generation=generation
        self.db='projects/'+clock.permit.project+'/databases/'+database
        self.name=self.db+'/documents/pulse_feasibility_runs/'+clock.permit.run
    def validate(self,s):return check(s,self.clock.permit,self.file_id,self.epoch,self.generation,self.clock.now())
    def read(self,cutoff,transaction=b''):
        req={'name':self.name}
        if transaction:req['transaction']=transaction
        try:d=self.client.get_document(request=req,retry=None,timeout=self.clock.remaining(cutoff))
        except exc.GoogleAPICallError:raise Stop('control unavailable') from None
        if d.name!=self.name or set(d.fields)!= {'v'} or not d.update_time:raise Stop('control identity')
        raw=d.fields['v'].string_value.encode()
        if len(raw)>65536:raise Stop('control size')
        return self.validate(decode(raw)),d.update_time
    def update(self,old,new,cutoff):
        self.validate(old);self.validate(new)
        if new.serial!=old.serial+1:raise Stop('serial')
        tx=None;submitted=False;unknown=False
        try:
            tx=self.client.begin_transaction(request={'database':self.db},retry=None,timeout=self.clock.remaining(cutoff)).transaction
            if not tx:raise Stop('transaction unavailable')
            check_state,stamp=self.read(cutoff,tx)
            if check_state!=old:return False
            raw=json.dumps(asdict(new),sort_keys=True,separators=(',',':'))
            if len(raw.encode())>65536:raise Stop('control size')
            w=Write(update=Document(name=self.name,fields={'v':Value(string_value=raw)}),current_document=Precondition(update_time=stamp))
            request=CommitRequest(database=self.db,writes=[w],transaction=tx)
            timeout=self.clock.remaining(cutoff);ctx=TICKET.set((self.clock,cutoff))
            try:
                submitted=True
                self.client.commit(request=request,retry=None,timeout=timeout)
            except Cutoff:
                submitted=False;return False
            except (exc.Aborted,exc.FailedPrecondition):return False
            except exc.GoogleAPICallError:unknown=True
            finally:TICKET.reset(ctx)
        except exc.GoogleAPICallError:raise Stop('transaction unavailable') from None
        finally:
            if tx and not submitted:
                try:self.client.rollback(request={'database':self.db,'transaction':tx},retry=None,timeout=self.clock.remaining(cutoff))
                except (Stop,exc.GoogleAPICallError):pass
        # exact read-only confirmation; original cutoff never extended; ambiguity remains closed
        try:found,_=self.read(cutoff)
        except Stop:raise Ambiguous('commit outcome unavailable') from None
        if found!=new:
            if unknown:raise Ambiguous('commit outcome unresolved')
            return False
        return True
