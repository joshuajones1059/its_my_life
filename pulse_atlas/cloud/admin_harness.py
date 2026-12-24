"""Separate administrator-operated synthetic fault and sweep harness (F06/F07).
Never imported by app.py or serve.py. No public routes, fault headers, or debug toggles.
All mutating drills require a validated HarnessAuthorization bound to exact client
destinations and a verified shared clock constrained by Clock.bounded(auth.expires).
"""
from __future__ import annotations
from dataclasses import dataclass,replace
import hashlib,json,math,secrets,time
import grpc,requests
from google.api_core import exceptions as exc
from google.auth.transport.grpc import secure_authorized_channel
from google.auth.transport.requests import Request
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
from pulse_atlas.engine import LOCAL
from .contract import effective
from .pins import Pins,Mutation,hashtext,anchor
from .providers import Stop,ApiError,Ambiguous,segment
from .run_manifest import validate as validate_scope
from .store import DispatchGuard,Firestore

class UnresolvedCleanupError(Stop):
    """Raised when probe ownership or cleanup cannot be confirmed."""
    def __init__(self,message:str,checkpoint:dict):
        super().__init__(message)
        self.checkpoint=dict(checkpoint)

class InsufficientBudgetError(Stop):
    """Raised when effective lease, permit, and fallback-drain budget is insufficient (reports BLOCKED)."""
    def __init__(self,message:str,report:dict):
        super().__init__(message)
        self.status='BLOCKED'
        self.report=dict(report)

def _uncertain_http(err:ApiError)->bool:
    return err.status in (408,499) or 500<=err.status<600

@dataclass(frozen=True)
class HarnessAuthorization:
    project:str
    run:str
    database:str
    bucket:str
    file_id:str
    epoch:str
    source_generation:str
    runtime_email:str
    reader_email:str
    admin_harness_email:str
    expires:int
    approved_ops:frozenset
    mode:str
    build_service_account:str|None=None

def verify_harness_scope(scope,now:int)->HarnessAuthorization:
    info=validate_scope(scope,now)
    if 'run-admin-harness' not in scope.approved_ops or not scope.admin_harness_email:
        raise Stop('admin harness operation not approved')
    disallowed={scope.runtime_email.lower(),scope.reader_email.lower()}
    if scope.build_service_account:
        disallowed.add(scope.build_service_account.lower())
    if scope.admin_harness_email.lower() in disallowed:
        raise Stop('admin harness identity must be distinct from runtime, reader, and build identities')
    return HarnessAuthorization(
        project=scope.permit.project,
        run=scope.permit.run,
        database=scope.database,
        bucket=scope.bucket,
        file_id=scope.synthetic_file,
        epoch=scope.epoch,
        source_generation=scope.source_generation,
        runtime_email=scope.runtime_email,
        reader_email=scope.reader_email,
        admin_harness_email=scope.admin_harness_email,
        expires=scope.permit.expires,
        approved_ops=scope.approved_ops,
        mode=info['mode'],
        build_service_account=scope.build_service_account,
    )

def _bind_auth(auth:HarnessAuthorization,*,store,objects=None,reader=None,clock=None)->None:
    if (not isinstance(auth,HarnessAuthorization)
        or 'run-admin-harness' not in auth.approved_ops
        or not auth.admin_harness_email):
        raise Stop('harness authorization required')
    if clock is not None and clock is not store.clock:
        raise Stop('harness clock binding mismatch')
    try:
        store.clock.remaining(auth.expires)
    except Stop:
        raise Stop('harness authorization expired') from None
    expected_db=f'projects/{auth.project}/databases/{auth.database}'
    expected_name=expected_db+'/documents/pulse_feasibility_runs/'+auth.run
    if (store.clock.permit.project!=auth.project
        or store.clock.permit.run!=auth.run
        or store.db!=expected_db
        or store.name!=expected_name
        or store.file_id!=auth.file_id
        or store.epoch!=auth.epoch
        or store.generation!=auth.source_generation):
        raise Stop('harness store binding mismatch')
    if objects is not None:
        expected_obj_path='/storage/v1/b/'+segment(auth.bucket)+'/o'
        if (objects.http.clock is not store.clock
            or objects.bucket!=auth.bucket
            or objects.prefix!=auth.run+'/'
            or objects.path!=expected_obj_path):
            raise Stop('harness bucket binding mismatch')
    if reader is not None:
        expected_drive_path='/drive/v3/files/'+segment(auth.file_id)
        if (reader.http.clock is not store.clock
            or reader.file!=auth.file_id
            or reader.reader!=auth.reader_email
            or reader.path!=expected_drive_path):
            raise Stop('harness reader binding mismatch')

def _list_epoch_objects(objects,epoch:str,end:int,*,max_pages:int=16)->list[tuple[str,int]]:
    items:list[tuple[str,int]]=[]
    token=None
    for _ in range(max_pages):
        page,token=objects.list_page(epoch,end,token)
        items.extend(page)
        if not token:
            return items
    raise Stop('epoch object listing exceeded bound')

def run_sweep_drill(co,*,auth:HarnessAuthorization,unknown_seq_offset:int=100,page_token:str|None=None,require_clean_inventory:bool=False)->dict:
    """Verify bounded sweep protects current/previous/unknown objects and removes retired objects.
    Never deletes pre-existing objects on definitive rejection (e.g. HTTP 412) or ownership mismatch.
    Handles malformed/invalid upload responses as potentially applied creates with ownership readback,
    and reports UnresolvedCleanupError without further unauthorized writes if authorization expires.
    """
    _bind_auth(auth,store=co.store,objects=co.objects,reader=co.reader,clock=co.clock)
    if type(unknown_seq_offset) is not int or unknown_seq_offset<2:
        raise Stop('invalid unknown sequence offset')
    clock=co.store.clock
    with clock.bounded(auth.expires):
        end=min(clock.permit.expires,auth.expires)
        s=co.read(end)
        if not effective(s.control,clock.now()) or s.current is None:
            raise Stop('sweep drill requires authorized snapshot')
        end=min(end,s.control.lease)
        unknown_name=f'{s.run}/{s.control.epoch}/{s.seq+unknown_seq_offset}'
        probe_payload=json.dumps({'pulse_sweep_probe':secrets.token_hex(16)},separators=(',',':')).encode('ascii')
        probe_sha=hashlib.sha256(probe_payload).hexdigest()
        owned_gen:int|None=None
        ambiguous_create=False
        reconciled_unknown_create=False
        reconciled_unknown_cleanup=False
        retired_before=tuple(s.retired)
        protected=[r for r in (s.current,s.previous) if r is not None]
        retired_gens:dict[str,int]={}
        if require_clean_inventory:
            if s.active is not None:
                raise Stop('sweep drill requires no active candidate')
            if s.current is None or s.previous is None or len(retired_before)<1:
                raise Stop('sweep drill requires current, previous, and at least one retired object')
            pre_items=_list_epoch_objects(co.objects,s.control.epoch,end)
            expected_names={r.name for r in protected}|set(retired_before)
            if {name for name,_ in pre_items}!=expected_names or len(pre_items)!=len(expected_names):
                raise Stop('unexpected objects present before sweep drill')
            for ref in protected:
                if (ref.name,ref.generation) not in pre_items:
                    raise Stop('protected object missing before sweep drill')
            for name,gen in pre_items:
                if name in retired_before:
                    retired_gens[name]=gen
            if set(retired_gens)!=set(retired_before):
                raise Stop('retired object missing before sweep drill')
        try:
            # Verify budget before dispatching create so pre-dispatch expiry never implies an applied create.
            clock.remaining(end)
            try:
                owned_gen=co.objects.create(unknown_name,probe_payload,end)
            except (ApiError,Ambiguous,Stop) as err:
                if isinstance(err,ApiError) and not _uncertain_http(err):
                    # Definitive rejection (including HTTP 412 pre-existing collision): never delete pre-existing object.
                    if err.status==412:
                        raise Stop('unknown probe slot already occupied') from err
                    raise
                # Transport ambiguity, uncertain HTTP 5xx/timeout, or malformed/expired reply: upload may have applied.
                ambiguous_create=True
                try:
                    clock.remaining(end)
                except Stop as exp_err:
                    ambiguous_create=False
                    raise UnresolvedCleanupError('authorization expired after uncertain sweep probe upload',{
                        'object_name':unknown_name,
                        'owned_generation':None,
                        'ownership_confirmed':False,
                        'cleanup_status':'unresolved_expired',
                    }) from exp_err
                try:
                    cand_gen,_=co.objects.metadata(unknown_name,end)
                except ApiError as meta_err:
                    if meta_err.status==404 and meta_err.structured and meta_err.reasons==('notFound',):
                        ambiguous_create=False
                        raise err
                    ambiguous_create=False
                    raise UnresolvedCleanupError('sweep probe metadata readback failed after uncertain upload',{
                        'object_name':unknown_name,
                        'owned_generation':None,
                        'ownership_confirmed':False,
                        'cleanup_status':'unresolved_readback',
                    }) from meta_err
                except Stop as meta_err:
                    ambiguous_create=False
                    expired=False
                    try:clock.remaining(end)
                    except Stop:expired=True
                    raise UnresolvedCleanupError('sweep probe metadata readback unavailable',{
                        'object_name':unknown_name,
                        'owned_generation':None,
                        'ownership_confirmed':False,
                        'cleanup_status':'unresolved_expired' if expired else 'unresolved_readback',
                    }) from meta_err
                try:
                    found_bytes=co.objects.read(unknown_name,cand_gen,end)
                except Stop as read_err:
                    ambiguous_create=False
                    expired=False
                    try:clock.remaining(end)
                    except Stop:expired=True
                    raise UnresolvedCleanupError('sweep probe ownership readback unavailable',{
                        'object_name':unknown_name,
                        'owned_generation':None,
                        'ownership_confirmed':False,
                        'cleanup_status':'unresolved_expired' if expired else 'unresolved_readback',
                    }) from read_err
                if found_bytes!=probe_payload or hashlib.sha256(found_bytes).hexdigest()!=probe_sha:
                    ambiguous_create=False
                    raise Stop('unknown probe ownership mismatch')
                owned_gen=cand_gen
                if isinstance(err,Ambiguous):
                    reconciled_unknown_create=True
                elif isinstance(err,ApiError):
                    # Proven-owned probe applied despite uncertain HTTP 5xx/timeout: abort drill; finally cleans up owned_gen.
                    raise Stop('unknown probe create uncertain HTTP failure') from err
                else:
                    # Proven-owned probe created despite malformed response: abort drill; finally cleans up owned_gen.
                    raise Stop('unknown probe create response invalid') from err
            first=co.sweep(page_token)
            second=co.sweep(page_token)
            after=co.read(end)
            for ref in protected:
                g,_=co.objects.metadata(ref.name,end,ref.generation)
                if g!=ref.generation:raise Stop('protected object generation mismatch')
            ug,_=co.objects.metadata(unknown_name,end,owned_gen)
            if ug!=owned_gen:raise Stop('unknown object missing after sweep')
            retired_absent=0
            for name in retired_before:
                try:co.objects.metadata(name,end)
                except ApiError as err:
                    if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
                else:
                    raise Stop('retired object still present after sweep')
                if name in retired_gens:
                    try:co.objects.metadata(name,end,retired_gens[name])
                    except ApiError as err:
                        if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
                    else:
                        raise Stop('retired object generation still present after sweep')
                retired_absent+=1
            if any(name in after.retired for name in retired_before):
                raise Stop('retired metadata not cleared after sweep')
            if require_clean_inventory and first['removed']!=len(retired_before):
                raise Stop('sweep did not remove expected retired count')
            if first['unknown']<1 or second['removed']!=0:
                raise Stop('sweep invariants not met')
        finally:
            cleanup_end=min(clock.permit.expires,auth.expires)
            needs_cleanup=(owned_gen is not None) or ambiguous_create
            if needs_cleanup:
                try:
                    clock.remaining(cleanup_end)
                except Stop as exp_err:
                    raise UnresolvedCleanupError('authorization expired before sweep probe cleanup',{
                        'object_name':unknown_name,
                        'owned_generation':owned_gen,
                        'ownership_confirmed':owned_gen is not None,
                        'cleanup_status':'unresolved_expired',
                    }) from exp_err
                if owned_gen is None and ambiguous_create:
                    try:
                        cand_gen,_=co.objects.metadata(unknown_name,cleanup_end)
                    except ApiError as err:
                        if err.status==404 and err.structured and err.reasons==('notFound',):
                            cand_gen=None
                        else:
                            raise UnresolvedCleanupError('sweep probe ownership metadata failed during cleanup',{
                                'object_name':unknown_name,
                                'owned_generation':None,
                                'ownership_confirmed':False,
                                'cleanup_status':'unresolved_readback',
                            }) from err
                    except Stop as err:
                        expired=False
                        try:clock.remaining(cleanup_end)
                        except Stop:expired=True
                        raise UnresolvedCleanupError('sweep probe ownership unresolved during cleanup',{
                            'object_name':unknown_name,
                            'owned_generation':None,
                            'ownership_confirmed':False,
                            'cleanup_status':'unresolved_expired' if expired else 'unresolved_readback',
                        }) from err
                    if cand_gen is not None:
                        try:
                            found_bytes=co.objects.read(unknown_name,cand_gen,cleanup_end)
                        except Stop as err:
                            expired=False
                            try:clock.remaining(cleanup_end)
                            except Stop:expired=True
                            raise UnresolvedCleanupError('sweep probe readback failed during cleanup',{
                                'object_name':unknown_name,
                                'owned_generation':None,
                                'ownership_confirmed':False,
                                'cleanup_status':'unresolved_expired' if expired else 'unresolved_readback',
                            }) from err
                        if found_bytes==probe_payload and hashlib.sha256(found_bytes).hexdigest()==probe_sha:
                            owned_gen=cand_gen
                if owned_gen is not None:
                    delete_rejected=None
                    try:
                        co.objects.delete(unknown_name,owned_gen,cleanup_end)
                    except ApiError as err:
                        if err.status in (404,412):
                            reconciled_unknown_cleanup=True
                        elif _uncertain_http(err):
                            reconciled_unknown_cleanup=True
                        else:
                            delete_rejected=err
                    except (Ambiguous,Stop):
                        reconciled_unknown_cleanup=True
                    if delete_rejected is not None:
                        raise UnresolvedCleanupError('sweep probe delete rejected during cleanup',{
                            'object_name':unknown_name,
                            'owned_generation':owned_gen,
                            'ownership_confirmed':True,
                            'cleanup_status':'delete_rejected',
                        }) from delete_rejected
                    try:
                        clock.remaining(cleanup_end)
                    except Stop as exp_err:
                        raise UnresolvedCleanupError('authorization expired during sweep probe cleanup verification',{
                            'object_name':unknown_name,
                            'owned_generation':owned_gen,
                            'ownership_confirmed':True,
                            'cleanup_status':'unresolved_expired',
                        }) from exp_err
                    try:
                        observed_gen,_=co.objects.metadata(unknown_name,cleanup_end,owned_gen)
                    except ApiError as err:
                        if err.status==404 and err.structured and err.reasons==('notFound',):
                            pass  # Confirmed owned_gen absent (live and noncurrent) via strict structured 404/notFound.
                        else:
                            raise UnresolvedCleanupError('sweep probe cleanup verification failed',{
                                'object_name':unknown_name,
                                'owned_generation':owned_gen,
                                'ownership_confirmed':True,
                                'cleanup_status':'unresolved_verification',
                            }) from err
                    except Stop as err:
                        expired=False
                        try:clock.remaining(cleanup_end)
                        except Stop:expired=True
                        raise UnresolvedCleanupError('sweep probe cleanup verification unavailable',{
                            'object_name':unknown_name,
                            'owned_generation':owned_gen,
                            'ownership_confirmed':True,
                            'cleanup_status':'unresolved_expired' if expired else 'unresolved_verification',
                        }) from err
                    else:
                        raise UnresolvedCleanupError('sweep probe still present after cleanup',{
                            'object_name':unknown_name,
                            'owned_generation':owned_gen,
                            'observed_generation':observed_gen,
                            'ownership_confirmed':True,
                            'cleanup_status':'still_present',
                        })
        final_inventory_verified=False
        if require_clean_inventory:
            post_items=_list_epoch_objects(co.objects,s.control.epoch,min(clock.permit.expires,auth.expires))
            expected_final={(r.name,r.generation) for r in protected}
            if set(post_items)!=expected_final or len(post_items)!=len(expected_final):
                raise Stop('unexpected objects remaining after sweep drill')
            final_inventory_verified=True
    return {
        'removed':first['removed'],
        'second_removed':second['removed'],
        'unknown':first['unknown'],
        'protected_verified':len(protected),
        'retired_absent':retired_absent,
        'unknown_cleaned':True,
        'reconciled_unknown_create':reconciled_unknown_create,
        'reconciled_unknown_cleanup':reconciled_unknown_cleanup,
        'retired_generations_verified':len(retired_gens),
        'final_inventory_verified':final_inventory_verified,
    }

def run_lost_upload_ack_drill(co,*,auth:HarnessAuthorization)->dict:
    """Let one real create-only GCS upload succeed, discard its reply, and verify single-upload reconciliation."""
    _bind_auth(auth,store=co.store,objects=co.objects,reader=co.reader,clock=co.clock)
    session=co.objects.http.session
    orig=session.request
    posts={'count':0,'dropped':False}
    def wrapped(method,url,**kw):
        params=kw.get('params') or {}
        is_create=(method=='POST' and 'storage.googleapis.com' in url
                   and '/upload/storage/v1/' in url and params.get('ifGenerationMatch')=='0')
        if is_create:
            posts['count']+=1
        resp=orig(method,url,**kw)
        if is_create and not posts['dropped'] and getattr(resp,'status_code',None)==200:
            posts['dropped']=True
            try:resp.close()
            except Exception:pass
            raise requests.ConnectionError('simulated lost upload ack')
        return resp
    clock=co.store.clock
    with clock.bounded(auth.expires):
        session.request=wrapped
        try:
            result=co.refresh()
        finally:
            session.request=orig
        end=min(clock.permit.expires,auth.expires)
        s=co.read(end)
        if result!='ACCEPTED' or posts['count']!=1 or not posts['dropped'] or s.current is None:
            raise Stop('lost upload ack reconciliation failed')
        g,_=co.objects.metadata(s.current.name,end,s.current.generation)
        if g!=s.current.generation:
            raise Stop('reconciled object generation mismatch')
    return {
        'result':result,
        'upload_posts':posts['count'],
        'accepted_version':s.control.accepted_version,
        'generation':s.current.generation,
    }

class DownstreamCommitObserver(grpc.UnaryUnaryClientInterceptor):
    """Innermost gRPC observer proving exact downstream Commit and Rollback dispatches."""
    def __init__(self):
        self.downstream_commits:int=0
        self.rollback_calls:int=0
        self.last_begun_tx:bytes|None=None
        self.attached_channel=None
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit'):
            self.downstream_commits+=1
        elif details.method.endswith('/Rollback'):
            self.rollback_calls+=1
        elif details.method.endswith('/BeginTransaction'):
            future=continuation(details,request)
            try:
                resp=future.result()
                tx=getattr(resp,'transaction',b'')
                if tx:self.last_begun_tx=bytes(tx)
            except Exception:
                pass
            return future
        return continuation(details,request)

class CommitDelayInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Outermost gRPC Commit delay injector placed BEFORE DispatchGuard for F07 cutoff drills.
    Fails closed without forwarding if the configured delay fails to cross the 2s DispatchGuard cutoff.
    """
    def __init__(self,*,sleep_fn=time.sleep):
        self._sleep=sleep_fn
        self._target=None
        self.fired:int=0
        self.last_transaction:bytes|None=None
        self.attached_channel=None
    def arm_past(self,clock,cutoff:int,*,margin:float=1.75):
        if type(cutoff) is not int or not (0.0<margin<2.0) or not math.isfinite(margin):
            raise ValueError('invalid cutoff delay target')
        self._target=(clock,cutoff,margin)
    def disarm(self):
        self._target=None
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit') and self._target is not None:
            clock,target_cutoff,margin=self._target
            self._target=None
            tx=getattr(request,'transaction',b'')
            self.last_transaction=bytes(tx) if tx else None
            self.fired+=1
            now_f=max(clock.wall(),clock.w0+clock.mono()-clock.m0)
            delay=(target_cutoff-margin)-now_f
            if delay>15.0:
                raise Stop('dispatch cutoff delay exceeds safe bound')
            if delay>0.0:
                self._sleep(delay)
            now_f=max(clock.wall(),clock.w0+clock.mono()-clock.m0)
            if target_cutoff-now_f>2.0:
                extra=(target_cutoff-margin)-now_f
                if 0.0<extra<=0.5:
                    self._sleep(extra)
                    now_f=max(clock.wall(),clock.w0+clock.mono()-clock.m0)
            if target_cutoff-now_f>2.0:
                raise Stop('delay interceptor failed to cross cutoff')
        return continuation(details,request)

class AmbiguousCommitInterceptor(grpc.UnaryUnaryClientInterceptor):
    """One-shot gRPC Commit fault injector for admin F07 drills."""
    def __init__(self):
        self.mode:str|None=None
        self.commit_calls:int=0
        self.last_transaction:bytes|None=None
        self.attached_channel=None
    def arm(self,mode:str):
        if mode not in ('before','after'):
            raise ValueError('mode must be before or after')
        self.mode=mode
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit'):
            self.commit_calls+=1
            tx=getattr(request,'transaction',b'')
            self.last_transaction=bytes(tx) if tx else None
            mode,self.mode=self.mode,None
            if mode=='before':
                raise exc.ServiceUnavailable('simulated pre-apply commit failure')
            if mode=='after':
                future=continuation(details,request)
                future.result()
                raise exc.ServiceUnavailable('simulated lost commit reply')
        return continuation(details,request)

def _rollback_undispatched(store,tx:bytes|None,cutoff:int,*,drain_sleep=time.sleep,drain_seconds:float=65.0)->tuple[bool,float]:
    """Explicitly roll back a provably undispatched Firestore transaction; fall back to bounded lock drain."""
    rolled_back=False
    if tx:
        try:
            timeout=min(10.0,store.clock.remaining(cutoff))
            store.client.rollback(request={'database':store.db,'transaction':tx},retry=None,timeout=timeout)
            rolled_back=True
        except (Stop,exc.GoogleAPICallError):
            rolled_back=False
    drained=0.0
    if not rolled_back and drain_seconds>0:
        remaining=min(store.clock.permit.expires,cutoff)-store.clock.now()
        required=int(math.ceil(drain_seconds+5))
        if remaining<required:
            raise InsufficientBudgetError('insufficient remaining permit/auth budget for fallback lock drain',{
                'status':'BLOCKED',
                'stage':'lock_drain',
                'effective_remaining':remaining,
                'required_seconds':required,
            })
        drain_sleep(drain_seconds)
        drained=float(drain_seconds)
    return rolled_back,drained

class _BoundedAuthRequest:
    """Wrap a google-auth Request so credential refresh cannot run past cutoff and stays timeout-bounded."""
    def __init__(self,clock,cutoff:int,inner):
        self._clock=clock
        self._cutoff=cutoff
        self._inner=inner
    def __call__(self,url,method='GET',body=None,headers=None,timeout=None,**kwargs):
        rem=self._clock.remaining(self._cutoff)
        bound=rem if timeout is None else min(timeout,rem)
        return self._inner(url,method=method,body=body,headers=headers,timeout=bound,**kwargs)

def _resolve_tokeninfo_principal(credentials,*,clock,cutoff:int,auth_request=None)->str:
    """Resolve authenticated principal email from Google tokeninfo for live credentials under deadline."""
    clock.remaining(cutoff)
    if not getattr(credentials,'valid',False) or not getattr(credentials,'token',None):
        refresh=getattr(credentials,'refresh',None)
        if not callable(refresh):
            raise Stop('admin credentials cannot be refreshed')
        bounded_req=_BoundedAuthRequest(clock,cutoff,auth_request or Request())
        refresh(bounded_req)
    token=getattr(credentials,'token',None)
    if not isinstance(token,str) or not token.strip():
        raise Stop('admin credential token unavailable')
    timeout=clock.remaining(cutoff)
    session=requests.Session()
    session.trust_env=False
    session.mount('https://',requests.adapters.HTTPAdapter(max_retries=0))
    try:
        resp=session.get(
            'https://oauth2.googleapis.com/tokeninfo',
            headers={'Authorization':'Bearer '+token,'Accept-Encoding':'identity'},
            allow_redirects=False,
            timeout=(timeout,timeout),
        )
        if resp.status_code!=200:
            raise Stop('admin tokeninfo verification failed')
        payload=resp.json()
    except Stop:
        raise
    except Exception as err:
        raise Stop('admin tokeninfo verification failed') from err
    finally:
        session.close()
    clock.remaining(cutoff)
    if not isinstance(payload,dict):
        raise Stop('admin tokeninfo payload invalid')
    email=payload.get('email')
    verified=payload.get('email_verified')
    if not isinstance(email,str) or not email.strip() or verified not in (True,'true','True'):
        raise Stop('admin principal email not verified')
    sa_email=getattr(credentials,'service_account_email',None)
    if isinstance(sa_email,str) and sa_email and sa_email.lower()!=email.lower():
        raise Stop('admin credential principal mismatch')
    return email.strip()

def _disallowed_admin_principals(auth:HarnessAuthorization)->set[str]:
    out={auth.runtime_email.lower(),auth.reader_email.lower()}
    if auth.build_service_account:
        out.add(auth.build_service_account.lower())
    return out

def verify_admin_credentials(auth:HarnessAuthorization,credentials,*,clock,auth_request=None)->str:
    """Verify the effective authenticated principal behind admin credentials matches auth.admin_harness_email
    under the active permit/authorization deadline. No caller-supplied principal override is accepted."""
    if (not isinstance(auth,HarnessAuthorization)
        or 'run-admin-harness' not in auth.approved_ops
        or not auth.admin_harness_email
        or auth.admin_harness_email.lower() in _disallowed_admin_principals(auth)):
        raise Stop('invalid harness admin identity')
    if clock is None or clock.permit.project!=auth.project or clock.permit.run!=auth.run:
        raise Stop('admin verification clock binding mismatch')
    if credentials is None:
        raise Stop('explicit admin credentials required')
    cutoff=min(clock.permit.expires,auth.expires)
    with clock.bounded(auth.expires):
        clock.remaining(cutoff)
        principal=_resolve_tokeninfo_principal(credentials,clock=clock,cutoff=cutoff,auth_request=auth_request)
        clock.remaining(cutoff)
    if (not isinstance(principal,str) or not principal.strip()
        or principal.strip().lower()!=auth.admin_harness_email.lower()
        or principal.strip().lower() in _disallowed_admin_principals(auth)):
        raise Stop('effective admin principal does not match authorized admin identity')
    return principal.strip()

class F07AdminContext:
    """Scoped administrator Firestore client with CommitDelay -> DispatchGuard -> AmbiguousCommit -> DownstreamObserver."""
    def __init__(self,*,store:Firestore,pins:Pins,delay_interceptor:CommitDelayInterceptor,
                 ambiguous_interceptor:AmbiguousCommitInterceptor,downstream_observer:DownstreamCommitObserver,
                 verified_principal:str,channel,owns_channel:bool):
        self.store=store
        self.pins=pins
        self.delay_interceptor=delay_interceptor
        self.ambiguous_interceptor=ambiguous_interceptor
        self.downstream_observer=downstream_observer
        self.verified_principal=verified_principal
        self._channel=channel
        self._owns_channel=owns_channel
    def close(self):
        if self._owns_channel and self._channel is not None:
            self._channel.close()
            self._channel=None
    def __enter__(self)->F07AdminContext:
        return self
    def __exit__(self,exc_type,exc_val,exc_tb):
        self.close()
        return False

def _assemble_f07_context(*,auth:HarnessAuthorization,clock,channel,owns_channel:bool,
                          verified_principal:str,sleep_fn=time.sleep)->F07AdminContext:
    try:
        delay_interceptor=CommitDelayInterceptor(sleep_fn=sleep_fn)
        ambiguous_interceptor=AmbiguousCommitInterceptor()
        downstream_observer=DownstreamCommitObserver()
        guarded=grpc.intercept_channel(
            channel,
            delay_interceptor,
            DispatchGuard(),
            ambiguous_interceptor,
            downstream_observer,
        )
        delay_interceptor.attached_channel=guarded
        ambiguous_interceptor.attached_channel=guarded
        downstream_observer.attached_channel=guarded
        client=FirestoreClient(transport=FirestoreGrpcTransport(channel=guarded))
        store=Firestore(client,clock,auth.database,auth.file_id,auth.epoch,auth.source_generation)
        pins=Pins(store)
        _bind_auth(auth,store=store,clock=clock)
        return F07AdminContext(
            store=store,
            pins=pins,
            delay_interceptor=delay_interceptor,
            ambiguous_interceptor=ambiguous_interceptor,
            downstream_observer=downstream_observer,
            verified_principal=verified_principal,
            channel=channel,
            owns_channel=owns_channel,
        )
    except BaseException:
        if owns_channel:
            channel.close()
        raise

def build_f07_admin_clients(*,auth:HarnessAuthorization,clock,credentials,auth_request=None,
                            sleep_fn=time.sleep)->F07AdminContext:
    """Build dedicated live TLS admin Firestore clients after verifying effective admin principal identity."""
    principal=verify_admin_credentials(auth,credentials,clock=clock,auth_request=auth_request)
    cutoff=min(clock.permit.expires,auth.expires)
    clock.remaining(cutoff)
    bounded_req=_BoundedAuthRequest(clock,cutoff,auth_request or Request())
    channel=secure_authorized_channel(
        credentials,
        bounded_req,
        'firestore.googleapis.com:443',
        options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)],
    )
    return _assemble_f07_context(
        auth=auth,clock=clock,channel=channel,owns_channel=True,
        verified_principal=principal,sleep_fn=sleep_fn,
    )

def _build_f07_loopback_clients(*,auth:HarnessAuthorization,clock,base_channel,
                                verified_principal:str,sleep_fn=time.sleep)->F07AdminContext:
    """Test-only loopback constructor isolated from production TLS build_f07_admin_clients."""
    if (not isinstance(verified_principal,str) or not verified_principal.strip()
        or verified_principal.strip().lower()!=auth.admin_harness_email.lower()
        or verified_principal.strip().lower() in _disallowed_admin_principals(auth)):
        raise Stop('loopback admin principal does not match authorized admin identity')
    return _assemble_f07_context(
        auth=auth,clock=clock,channel=base_channel,owns_channel=False,
        verified_principal=verified_principal.strip(),sleep_fn=sleep_fn,
    )

def run_ambiguous_commit_drill(store,*,auth:HarnessAuthorization,old_state,new_state,cutoff:int,
                               interceptor:AmbiguousCommitInterceptor,mode:str='after',
                               downstream_observer:DownstreamCommitObserver|None=None,
                               drain_sleep=time.sleep,drain_seconds:float=65.0)->dict:
    """Inject a single before/after Commit transport error and verify no blind retry + exact readback."""
    _bind_auth(auth,store=store)
    if interceptor.attached_channel is not None and interceptor.attached_channel is not store.client.transport.grpc_channel:
        raise Stop('ambiguous interceptor channel binding mismatch')
    if downstream_observer is not None and downstream_observer.attached_channel is not store.client.transport.grpc_channel:
        raise Stop('downstream observer channel binding mismatch')
    with store.clock.bounded(auth.expires):
        bound_cutoff=min(cutoff,auth.expires)
        read_cutoff=min(store.clock.permit.expires,auth.expires)
        before_calls=interceptor.commit_calls
        before_downstream=downstream_observer.downstream_commits if downstream_observer is not None else None
        interceptor.last_transaction=None
        interceptor.arm(mode)
        ambiguous=False
        ok=False
        try:
            ok=store.update(old_state,new_state,bound_cutoff)
        except Ambiguous:
            ambiguous=True
        calls=interceptor.commit_calls-before_calls
        if calls!=1:
            raise Stop('unexpected commit retry count')
        downstream_delta=(downstream_observer.downstream_commits-before_downstream) if downstream_observer is not None else None
        if downstream_delta is not None:
            if mode=='before' and downstream_delta!=0:
                raise Stop('pre-apply drill unexpectedly dispatched commit')
            if mode=='after' and downstream_delta!=1:
                raise Stop('post-apply drill missing downstream commit')
        rolled_back=False
        drained=0.0
        if mode=='before' and (downstream_delta is None or downstream_delta==0):
            rolled_back,drained=_rollback_undispatched(
                store,interceptor.last_transaction,read_cutoff,drain_sleep=drain_sleep,drain_seconds=drain_seconds
            )
        found,_=store.read(read_cutoff)
    return {
        'mode':mode,
        'commit_calls':calls,
        'downstream_commits':downstream_delta,
        'update_ok':ok,
        'ambiguous':ambiguous,
        'rolled_back':rolled_back,
        'drained_seconds':drained,
        'state_matches_new':found==new_state,
        'state_matches_old':found==old_state,
    }

def run_dispatch_cutoff_drill(store,pins:Pins,*,auth:HarnessAuthorization,state,mutation,cutoff:int,
                              delay_interceptor:CommitDelayInterceptor,
                              downstream_observer:DownstreamCommitObserver,
                              eligible:bool=True,drain_sleep=time.sleep,drain_seconds:float=65.0)->dict:
    """Verify wired CommitDelayInterceptor + DispatchGuard reject a delayed Commit with zero downstream dispatches."""
    _bind_auth(auth,store=store)
    if pins.store is not store:
        raise Stop('harness pins binding mismatch')
    if (not isinstance(delay_interceptor,CommitDelayInterceptor)
        or not isinstance(downstream_observer,DownstreamCommitObserver)):
        raise Stop('dispatch cutoff drill requires wired delay and observer interceptors')
    active_channel=store.client.transport.grpc_channel
    if delay_interceptor.attached_channel is not active_channel or downstream_observer.attached_channel is not active_channel:
        raise Stop('dispatch cutoff interceptors not bound to active client channel')
    mutation.validate()
    if mutation.epoch!=store.epoch or not eligible:
        raise Stop('dispatch cutoff drill requires valid eligible mutation')
    with store.clock.bounded(auth.expires):
        bound_cutoff=min(cutoff,auth.expires)
        read_cutoff=min(store.clock.permit.expires,auth.expires)
        if bound_cutoff-store.clock.now()<3:
            raise Stop('dispatch cutoff drill requires live pre-commit budget')
        current,_=store.read(read_cutoff)
        if current!=state or not effective(current.control,store.clock.now()):
            raise Stop('dispatch cutoff drill requires matching authorized baseline')
        day_str=anchor(mutation.utc).astimezone(LOCAL).date().isoformat()
        receipt_name=pins.path('receipts',hashtext(mutation.epoch,mutation.operation))
        if pins.read(receipt_name,read_cutoff)[0] is not None:
            raise Stop('dispatch cutoff drill requires fresh operation id')
        _,day_before,_=pins.day(mutation.meter,day_str,read_cutoff)
        before_fired=delay_interceptor.fired
        before_downstream=downstream_observer.downstream_commits
        delay_interceptor.last_transaction=None
        downstream_observer.last_begun_tx=None
        delay_interceptor.arm_past(store.clock,bound_cutoff)
        reason=None
        try:
            pins.mutate(state,mutation,bound_cutoff,eligible=True)
        except Stop as err:
            if err.args!=('pin dispatch cutoff',):
                tx_to_rb=delay_interceptor.last_transaction or downstream_observer.last_begun_tx
                if tx_to_rb and downstream_observer.downstream_commits==before_downstream:
                    _rollback_undispatched(
                        store,tx_to_rb,read_cutoff,
                        drain_sleep=drain_sleep,drain_seconds=drain_seconds,
                    )
                raise Stop('unexpected rejection mechanism in dispatch cutoff drill') from err
            reason=err.args[0]
        finally:
            delay_interceptor.disarm()
        fired_delta=delay_interceptor.fired-before_fired
        downstream_delta=downstream_observer.downstream_commits-before_downstream
        if reason!='pin dispatch cutoff' or fired_delta!=1 or downstream_delta!=0:
            raise Stop('dispatch cutoff invariants not met')
        rolled_back,drained=_rollback_undispatched(
            store,delay_interceptor.last_transaction,read_cutoff,drain_sleep=drain_sleep,drain_seconds=drain_seconds
        )
        found_state,_=store.read(read_cutoff)
        found_receipt,_=pins.read(receipt_name,read_cutoff)
        _,day_after,_=pins.day(mutation.meter,day_str,read_cutoff)
        if found_receipt is not None or day_after!=day_before or found_state!=state:
            raise Stop('unexpected write observed after dispatch cutoff')
    return {
        'blocked':True,
        'reason':reason,
        'delay_fired':fired_delta,
        'downstream_commits':downstream_delta,
        'rolled_back':rolled_back,
        'drained_seconds':drained,
        'receipt_absent':True,
        'day_unchanged':True,
        'state_unchanged':True,
    }

def run_authority_change_drill(store,pins:Pins,*,auth:HarnessAuthorization,state,updated_state,mutation,cutoff:int,eligible:bool=True)->dict:
    """Commit an intervening control authority change and verify stale pin mutation specifically fails with authority changed."""
    _bind_auth(auth,store=store)
    if pins.store is not store:
        raise Stop('harness pins binding mismatch')
    mutation.validate()
    if mutation.epoch!=store.epoch or not eligible or updated_state.serial!=state.serial+1 or updated_state==state:
        raise Stop('authority change drill requires valid mutation and serial bump')
    with store.clock.bounded(auth.expires):
        bound_cutoff=min(cutoff,auth.expires)
        current,_=store.read(bound_cutoff)
        if current!=state or not effective(current.control,store.clock.now()):
            raise Stop('authority change drill requires matching authorized baseline')
        day_str=anchor(mutation.utc).astimezone(LOCAL).date().isoformat()
        receipt_name=pins.path('receipts',hashtext(mutation.epoch,mutation.operation))
        if pins.read(receipt_name,bound_cutoff)[0] is not None:
            raise Stop('authority change drill requires fresh operation id')
        _,day_before,_=pins.day(mutation.meter,day_str,bound_cutoff)
        if not store.update(state,updated_state,bound_cutoff):
            raise Stop('failed to apply intervening authority update')
        reason=None
        try:
            pins.mutate(state,mutation,bound_cutoff,eligible=True)
        except Stop as err:
            if err.args!=('authority changed',):
                raise Stop('unexpected rejection mechanism in authority change drill') from err
            reason=err.args[0]
        if reason!='authority changed':
            raise Stop('stale authority mutation was not rejected')
        found_receipt,_=pins.read(receipt_name,bound_cutoff)
        _,day_after,_=pins.day(mutation.meter,day_str,bound_cutoff)
        found_state,_=store.read(bound_cutoff)
        if found_receipt is not None or day_after!=day_before or found_state!=updated_state:
            raise Stop('stale authority wrote unexpected state')
    return {
        'rejected':True,
        'reason':reason,
        'receipt_absent':True,
        'day_unchanged':True,
        'authority_serial':found_state.serial,
    }

def _effective_remaining(clock,auth:HarnessAuthorization,state)->int:
    return min(state.control.lease,clock.permit.expires,auth.expires)-clock.now()

def run_f07_drill_sequence(ctx:F07AdminContext,*,auth:HarnessAuthorization,meter:str,anchor_utc:str,
                           min_lease_remaining:int|None=None,cutoff_window_seconds:int=8,
                           drain_sleep=time.sleep,drain_seconds:float=65.0)->dict:
    """Execute the ordered H04/H03 F07 administrator drill sequence:
    1. Authority change -> 2. Ambiguous after apply -> 3. Ambiguous before apply (rollback/drain) ->
    4. Dispatch cutoff with wired CommitDelayInterceptor + zero downstream Commit proof (rollback/drain).
    Enforces a hard effective lease+permit+drain reserve and rechecks before each mutation stage (raises
    InsufficientBudgetError with status='BLOCKED' if insufficient; zero retries).
    """
    store=ctx.store;pins=ctx.pins;clock=store.clock
    _bind_auth(auth,store=store,clock=clock)
    if (not isinstance(ctx.verified_principal,str)
        or ctx.verified_principal.lower()!=auth.admin_harness_email.lower()
        or ctx.verified_principal.lower() in _disallowed_admin_principals(auth)):
        raise Stop('f07 context admin principal mismatch')
    if type(cutoff_window_seconds) is not int or not 5<=cutoff_window_seconds<=15:
        raise Stop('invalid cutoff window')
    if not isinstance(drain_seconds,(int,float)) or not math.isfinite(drain_seconds) or drain_seconds<65.0:
        raise Stop('fallback lock drain must be at least 65 seconds')
    required_initial=max(120,int(math.ceil(2*drain_seconds+cutoff_window_seconds+20)))
    if min_lease_remaining is None:
        effective_min=required_initial
    else:
        if type(min_lease_remaining) is not int or min_lease_remaining<required_initial:
            raise Stop('minimum reserve below required lease+permit+drain floor')
        effective_min=min_lease_remaining
    completed:dict={}
    def require_budget(stage:str,state,needed:int)->None:
        rem=_effective_remaining(clock,auth,state)
        if rem<needed:
            raise InsufficientBudgetError(f'insufficient effective budget for {stage}',{
                'status':'BLOCKED',
                'stage':stage,
                'effective_remaining':rem,
                'required_seconds':needed,
                'completed':dict(completed),
            })
    with clock.bounded(auth.expires):
        end=min(clock.permit.expires,auth.expires)
        s0,_=store.read(end)
        if s0.active is not None or not effective(s0.control,clock.now()):
            raise Stop('f07 sequence requires stable authorized state with no active candidate')
        require_budget('authority_change',s0,effective_min)
        op_auth=secrets.token_hex(16)
        op_cutoff=secrets.token_hex(16)
        while op_cutoff==op_auth:
            op_cutoff=secrets.token_hex(16)
        m_auth=Mutation(meter,anchor_utc,'Cooking','synthetic-f07-authority',0,op_auth,store.epoch,False)
        s1=replace(s0,serial=s0.serial+1)
        res_auth=run_authority_change_drill(store,pins,auth=auth,state=s0,updated_state=s1,mutation=m_auth,cutoff=end,eligible=True)
        completed['authority_change']=res_auth
        require_budget('ambiguous_after',s1,int(math.ceil(2*drain_seconds+cutoff_window_seconds+15)))
        s2=replace(s1,serial=s1.serial+1)
        res_after=run_ambiguous_commit_drill(
            store,auth=auth,old_state=s1,new_state=s2,cutoff=end,
            interceptor=ctx.ambiguous_interceptor,mode='after',
            downstream_observer=ctx.downstream_observer,
            drain_sleep=drain_sleep,drain_seconds=drain_seconds,
        )
        if not (res_after['update_ok'] and res_after['state_matches_new'] and res_after['downstream_commits']==1):
            raise Stop('ambiguous after-apply drill did not establish expected state')
        completed['ambiguous_after']=res_after
        require_budget('ambiguous_before',s2,int(math.ceil(2*drain_seconds+cutoff_window_seconds+10)))
        s3=replace(s2,serial=s2.serial+1)
        res_before=run_ambiguous_commit_drill(
            store,auth=auth,old_state=s2,new_state=s3,cutoff=end,
            interceptor=ctx.ambiguous_interceptor,mode='before',
            downstream_observer=ctx.downstream_observer,
            drain_sleep=drain_sleep,drain_seconds=drain_seconds,
        )
        if not (not res_before['update_ok'] and res_before['ambiguous'] and res_before['state_matches_old'] and res_before['downstream_commits']==0):
            raise Stop('ambiguous before-apply drill did not establish expected state')
        completed['ambiguous_before']=res_before
        require_budget('dispatch_cutoff',s2,int(math.ceil(drain_seconds+cutoff_window_seconds+10)))
        cutoff=min(clock.now()+cutoff_window_seconds,auth.expires,s2.control.lease)
        if cutoff-clock.now()<5:
            raise InsufficientBudgetError('insufficient remaining budget for dispatch cutoff drill',{
                'status':'BLOCKED',
                'stage':'dispatch_cutoff',
                'effective_remaining':cutoff-clock.now(),
                'required_seconds':5,
                'completed':dict(completed),
            })
        m_cutoff=Mutation(meter,anchor_utc,'Cooking','synthetic-f07-cutoff',0,op_cutoff,store.epoch,False)
        res_cutoff=run_dispatch_cutoff_drill(
            store,pins,auth=auth,state=s2,mutation=m_cutoff,cutoff=cutoff,
            delay_interceptor=ctx.delay_interceptor,
            downstream_observer=ctx.downstream_observer,
            eligible=True,drain_sleep=drain_sleep,drain_seconds=drain_seconds,
        )
        completed['dispatch_cutoff']=res_cutoff
        final_state,_=store.read(end)
        if final_state!=s2:
            raise Stop('final control state drifted during f07 drill sequence')
    return {
        'status':'PASS',
        'verified_principal':ctx.verified_principal,
        'authority_change':res_auth,
        'ambiguous_after':res_after,
        'ambiguous_before':res_before,
        'dispatch_cutoff':res_cutoff,
        'final_serial':final_state.serial,
    }
