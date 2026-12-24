"""Separate administrator-operated synthetic fault and sweep harness (F06/F07).
Never imported by app.py or serve.py. No public routes, fault headers, or debug toggles.
"""
from __future__ import annotations
import grpc,requests
from google.api_core import exceptions as exc
from .contract import effective
from .pins import Pins,hashtext
from .providers import Stop,ApiError,Ambiguous
from .run_manifest import validate as validate_scope

def verify_harness_scope(scope,now:int)->dict:
    info=validate_scope(scope,now)
    if 'run-admin-harness' not in scope.approved_ops or not scope.admin_harness_email:
        raise Stop('admin harness operation not approved')
    return info

def run_sweep_drill(co,*,unknown_seq_offset:int=100,page_token:str|None=None)->dict:
    """Verify bounded sweep protects current/previous/unknown objects and removes retired objects."""
    if type(unknown_seq_offset) is not int or unknown_seq_offset<2:
        raise Stop('invalid unknown sequence offset')
    end=co.clock.permit.expires
    s=co.read(end)
    if not effective(s.control,co.clock.now()) or s.current is None:
        raise Stop('sweep drill requires authorized snapshot')
    end=min(end,s.control.lease)
    unknown_name=f'{s.run}/{s.control.epoch}/{s.seq+unknown_seq_offset}'
    unknown_gen=co.objects.create(unknown_name,b'{}',end)
    retired_before=tuple(s.retired)
    protected=[r for r in (s.current,s.previous) if r is not None]
    try:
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
        try:co.objects.delete(unknown_name,unknown_gen,co.clock.permit.expires)
        except ApiError as err:
            if err.status not in (404,412):raise
        try:co.objects.metadata(unknown_name,co.clock.permit.expires)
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
    }

def run_lost_upload_ack_drill(co)->dict:
    """Let one real create-only GCS upload succeed, discard its reply, and verify single-upload reconciliation."""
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
    s=co.read(co.clock.permit.expires)
    if result!='ACCEPTED' or posts['count']!=1 or not posts['dropped'] or s.current is None:
        raise Stop('lost upload ack reconciliation failed')
    g,_=co.objects.metadata(s.current.name,co.clock.permit.expires,s.current.generation)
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

def run_ambiguous_commit_drill(store,*,old_state,new_state,cutoff:int,interceptor:AmbiguousCommitInterceptor,mode:str='after')->dict:
    """Inject a single before/after Commit transport error and verify no blind retry + exact readback."""
    before_calls=interceptor.commit_calls
    interceptor.arm(mode)
    ambiguous=False
    ok=False
    try:
        ok=store.update(old_state,new_state,cutoff)
    except Ambiguous:
        ambiguous=True
    calls=interceptor.commit_calls-before_calls
    if calls!=1:
        raise Stop('unexpected commit retry count')
    found,_=store.read(store.clock.permit.expires)
    return {
        'mode':mode,
        'commit_calls':calls,
        'update_ok':ok,
        'ambiguous':ambiguous,
        'state_matches_new':found==new_state,
        'state_matches_old':found==old_state,
    }

def run_dispatch_cutoff_drill(store,pins:Pins,*,state,mutation,cutoff:int,eligible:bool=True)->dict:
    """Verify DispatchGuard blocks a delayed Commit past cutoff and confirms zero late write."""
    receipt_name=pins.path('receipts',hashtext(mutation.epoch,mutation.operation))
    blocked=False
    try:
        pins.mutate(state,mutation,cutoff,eligible=eligible)
    except Stop:
        blocked=True
    if not blocked:
        raise Stop('dispatch cutoff did not block commit')
    read_cutoff=store.clock.permit.expires
    found_state,_=store.read(read_cutoff)
    found_receipt,_=pins.read(receipt_name,read_cutoff)
    if found_receipt is not None:
        raise Stop('unexpected receipt written past dispatch cutoff')
    return {
        'blocked':True,
        'receipt_absent':True,
        'state_unchanged':found_state==state,
    }

def run_authority_change_drill(store,pins:Pins,*,state,updated_state,mutation,cutoff:int,eligible:bool=True)->dict:
    """Commit an intervening control authority change and verify stale pin mutation writes nothing."""
    if not store.update(state,updated_state,cutoff):
        raise Stop('failed to apply intervening authority update')
    receipt_name=pins.path('receipts',hashtext(mutation.epoch,mutation.operation))
    rejected=False
    try:
        pins.mutate(state,mutation,cutoff,eligible=eligible)
    except Stop:
        rejected=True
    if not rejected:
        raise Stop('stale authority mutation was not rejected')
    found_receipt,_=pins.read(receipt_name,cutoff)
    if found_receipt is not None:
        raise Stop('stale authority wrote receipt')
    found_state,_=store.read(cutoff)
    return {
        'rejected':True,
        'receipt_absent':True,
        'authority_serial':found_state.serial,
    }
