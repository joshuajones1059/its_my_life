"""Separate administrator-operated synthetic fault and sweep harness (F06/F07).
Never imported by app.py or serve.py. No public routes, fault headers, or debug toggles.
All mutating drills require a validated HarnessAuthorization bound to the exact clients.
"""
from __future__ import annotations
from dataclasses import dataclass
import grpc,requests
from google.api_core import exceptions as exc
from pulse_atlas.engine import LOCAL
from .contract import effective
from .pins import Pins,hashtext,anchor
from .providers import Stop,ApiError,Ambiguous
from .run_manifest import validate as validate_scope

@dataclass(frozen=True)
class HarnessAuthorization:
    project:str
    run:str
    database:str
    bucket:str
    file_id:str
    epoch:str
    source_generation:str
    reader_email:str
    admin_harness_email:str
    expires:int
    approved_ops:frozenset
    mode:str

def verify_harness_scope(scope,now:int)->HarnessAuthorization:
    info=validate_scope(scope,now)
    if 'run-admin-harness' not in scope.approved_ops or not scope.admin_harness_email:
        raise Stop('admin harness operation not approved')
    return HarnessAuthorization(
        project=scope.permit.project,
        run=scope.permit.run,
        database=scope.database,
        bucket=scope.bucket,
        file_id=scope.synthetic_file,
        epoch=scope.epoch,
        source_generation=scope.source_generation,
        reader_email=scope.reader_email,
        admin_harness_email=scope.admin_harness_email,
        expires=scope.permit.expires,
        approved_ops=scope.approved_ops,
        mode=info['mode'],
    )

def _bind_auth(auth:HarnessAuthorization,*,store,objects=None,reader=None)->None:
    if (not isinstance(auth,HarnessAuthorization)
        or 'run-admin-harness' not in auth.approved_ops
        or not auth.admin_harness_email):
        raise Stop('harness authorization required')
    if store.clock.now()>=auth.expires:
        raise Stop('harness authorization expired')
    expected_db=f'projects/{auth.project}/databases/{auth.database}'
    if (store.clock.permit.project!=auth.project
        or store.clock.permit.run!=auth.run
        or store.db!=expected_db
        or store.file_id!=auth.file_id
        or store.epoch!=auth.epoch
        or store.generation!=auth.source_generation):
        raise Stop('harness store binding mismatch')
    if objects is not None:
        if objects.bucket!=auth.bucket or objects.prefix!=auth.run+'/':
            raise Stop('harness bucket binding mismatch')
    if reader is not None:
        if reader.file!=auth.file_id or reader.reader!=auth.reader_email:
            raise Stop('harness reader binding mismatch')

def run_sweep_drill(co,*,auth:HarnessAuthorization,unknown_seq_offset:int=100,page_token:str|None=None)->dict:
    """Verify bounded sweep protects current/previous/unknown objects and removes retired objects."""
    _bind_auth(auth,store=co.store,objects=co.objects,reader=co.reader)
    if type(unknown_seq_offset) is not int or unknown_seq_offset<2:
        raise Stop('invalid unknown sequence offset')
    end=min(co.clock.permit.expires,auth.expires)
    s=co.read(end)
    if not effective(s.control,co.clock.now()) or s.current is None:
        raise Stop('sweep drill requires authorized snapshot')
    end=min(end,s.control.lease)
    unknown_name=f'{s.run}/{s.control.epoch}/{s.seq+unknown_seq_offset}'
    unknown_gen=None
    reconciled_unknown_create=False
    retired_before=tuple(s.retired)
    protected=[r for r in (s.current,s.previous) if r is not None]
    try:
        try:
            unknown_gen=co.objects.create(unknown_name,b'{}',end)
        except Ambiguous:
            # No blind upload retry: reconcile exact reserved name via read-only metadata.
            unknown_gen,_=co.objects.metadata(unknown_name,end)
            reconciled_unknown_create=True
        first=co.sweep(page_token)
        second=co.sweep(page_token)
        after=co.read(end)
        for ref in protected:
            g,_=co.objects.metadata(ref.name,end,ref.generation)
            if g!=ref.generation:raise Stop('protected object generation mismatch')
        ug,_=co.objects.metadata(unknown_name,end,unknown_gen)
        if ug!=unknown_gen:raise Stop('unknown object missing after sweep')
        retired_absent=0
        for name in retired_before:
            try:co.objects.metadata(name,end)
            except ApiError as err:
                if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
                retired_absent+=1
            else:
                raise Stop('retired object still present after sweep')
        if any(name in after.retired for name in retired_before):
            raise Stop('retired metadata not cleared after sweep')
        if first['unknown']<1 or second['removed']!=0:
            raise Stop('sweep invariants not met')
    finally:
        cleanup_end=min(co.clock.permit.expires,auth.expires)
        if unknown_gen is None:
            try:unknown_gen,_=co.objects.metadata(unknown_name,cleanup_end)
            except ApiError as err:
                if err.status==404 and err.structured and err.reasons==('notFound',):
                    unknown_gen=None
                else:raise
        if unknown_gen is not None:
            try:co.objects.delete(unknown_name,unknown_gen,cleanup_end)
            except ApiError as err:
                if err.status not in (404,412):raise
            except Ambiguous:
                pass
            try:co.objects.metadata(unknown_name,cleanup_end)
            except ApiError as err:
                if err.status!=404 or not err.structured or err.reasons!=('notFound',):raise
            else:
                raise Stop('injected unknown object cleanup failed')
    return {
        'removed':first['removed'],
        'second_removed':second['removed'],
        'unknown':first['unknown'],
        'protected_verified':len(protected),
        'retired_absent':retired_absent,
        'unknown_cleaned':True,
        'reconciled_unknown_create':reconciled_unknown_create,
    }

def run_lost_upload_ack_drill(co,*,auth:HarnessAuthorization)->dict:
    """Let one real create-only GCS upload succeed, discard its reply, and verify single-upload reconciliation."""
    _bind_auth(auth,store=co.store,objects=co.objects,reader=co.reader)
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
    session.request=wrapped
    try:
        result=co.refresh()
    finally:
        session.request=orig
    end=min(co.clock.permit.expires,auth.expires)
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

class AmbiguousCommitInterceptor(grpc.UnaryUnaryClientInterceptor):
    """One-shot gRPC Commit fault injector for admin F07 drills."""
    def __init__(self):
        self.mode:str|None=None
        self.commit_calls:int=0
    def arm(self,mode:str):
        if mode not in ('before','after'):
            raise ValueError('mode must be before or after')
        self.mode=mode
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit'):
            self.commit_calls+=1
            mode,self.mode=self.mode,None
            if mode=='before':
                raise exc.ServiceUnavailable('simulated pre-apply commit failure')
            if mode=='after':
                future=continuation(details,request)
                future.result()
                raise exc.ServiceUnavailable('simulated lost commit reply')
        return continuation(details,request)

def run_ambiguous_commit_drill(store,*,auth:HarnessAuthorization,old_state,new_state,cutoff:int,interceptor:AmbiguousCommitInterceptor,mode:str='after')->dict:
    """Inject a single before/after Commit transport error and verify no blind retry + exact readback."""
    _bind_auth(auth,store=store)
    before_calls=interceptor.commit_calls
    interceptor.arm(mode)
    ambiguous=False
    ok=False
    try:
        ok=store.update(old_state,new_state,min(cutoff,auth.expires))
    except Ambiguous:
        ambiguous=True
    calls=interceptor.commit_calls-before_calls
    if calls!=1:
        raise Stop('unexpected commit retry count')
    found,_=store.read(min(store.clock.permit.expires,auth.expires))
    return {
        'mode':mode,
        'commit_calls':calls,
        'update_ok':ok,
        'ambiguous':ambiguous,
        'state_matches_new':found==new_state,
        'state_matches_old':found==old_state,
    }

def run_dispatch_cutoff_drill(store,pins:Pins,*,auth:HarnessAuthorization,state,mutation,cutoff:int,eligible:bool=True)->dict:
    """Verify DispatchGuard specifically rejects a delayed Commit past cutoff and writes zero pin/receipt."""
    _bind_auth(auth,store=store)
    if pins.store is not store:
        raise Stop('harness pins binding mismatch')
    mutation.validate()
    if mutation.epoch!=store.epoch or not eligible:
        raise Stop('dispatch cutoff drill requires valid eligible mutation')
    read_cutoff=min(store.clock.permit.expires,auth.expires)
    current,_=store.read(read_cutoff)
    if current!=state or not effective(current.control,store.clock.now()):
        raise Stop('dispatch cutoff drill requires matching authorized baseline')
    day_str=anchor(mutation.utc).astimezone(LOCAL).date().isoformat()
    receipt_name=pins.path('receipts',hashtext(mutation.epoch,mutation.operation))
    if pins.read(receipt_name,read_cutoff)[0] is not None:
        raise Stop('dispatch cutoff drill requires fresh operation id')
    _,day_before,_=pins.day(mutation.meter,day_str,read_cutoff)
    reason=None
    try:
        pins.mutate(state,mutation,min(cutoff,auth.expires),eligible=True)
    except Stop as err:
        if err.args!=('pin dispatch cutoff',):
            raise Stop('unexpected rejection mechanism in dispatch cutoff drill') from err
        reason=err.args[0]
    if reason!='pin dispatch cutoff':
        raise Stop('dispatch cutoff did not block commit')
    found_state,_=store.read(read_cutoff)
    found_receipt,_=pins.read(receipt_name,read_cutoff)
    _,day_after,_=pins.day(mutation.meter,day_str,read_cutoff)
    if found_receipt is not None or day_after!=day_before or found_state!=state:
        raise Stop('unexpected write observed after dispatch cutoff')
    return {
        'blocked':True,
        'reason':reason,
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
