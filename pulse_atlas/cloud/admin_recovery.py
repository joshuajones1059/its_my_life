"""Administrator copy-forward recovery orchestration wrapping recovery.py (B06/F10).
Never imported by app.py or serve.py. Requires validated RecoveryAuthorization
bound strictly to both the exact authorized source database and the distinct
restore database, recomputes full inventory digests before any write, preserves
sanitized PartialRecoveryError checkpoints across every post-write failure,
and performs full destination reconciliation before reopen.
"""
from __future__ import annotations
from dataclasses import dataclass,asdict
import hashlib,json
from google.api_core import exceptions as exc
from google.cloud.firestore_v1.types import Document,Value,Write,Precondition,CommitRequest
from .contract import Control,effective
from .coordinator import digest,decode_revision
from .pins import Pins,canonical
from .providers import Stop,ApiError,Ambiguous,CACHE_CAP,json_object,segment
from .recovery import RecoveryEvidence,prepare_locked,reopen_locked
from .run_manifest import validate as validate_scope
from .store import Firestore,State,TICKET,Cutoff,decode

class PartialRecoveryError(Ambiguous):
    """Raised when a multi-step recovery operation fails after a potentially applied write."""
    def __init__(self,message:str,checkpoint:dict):
        super().__init__(message)
        self.checkpoint=dict(checkpoint)

def _uncertain_http(err:ApiError)->bool:
    return err.status in (408,499) or 500<=err.status<600

@dataclass(frozen=True)
class RecoveryAuthorization:
    project:str
    run:str
    source_database:str
    restore_database:str
    service:str
    bucket:str
    file_id:str
    epoch:str
    prior_epoch:str
    source_generation:str
    key_sha256:str
    expires:int
    approved_ops:frozenset

@dataclass(frozen=True)
class CapturedBaseline:
    source_db:str
    state:State
    cache_bytes:bytes
    day_docs:tuple
    note_inventory_digest:str

@dataclass(frozen=True)
class RecoveryResult:
    locked_state:State
    cache_name:str
    cache_generation:int
    copied_days:int
    note_inventory_digest:str
    reconciled_ambiguous:bool=False

def authorize_recovery(scope,now:int)->RecoveryAuthorization:
    info=validate_scope(scope,now)
    if info['mode']!='recovery' or scope.old_runtime_fenced is not True:
        raise Stop('validated recovery scope required')
    return RecoveryAuthorization(
        project=scope.permit.project,
        run=scope.permit.run,
        source_database=scope.permit.run,
        restore_database=scope.restore_database,
        service=scope.service,
        bucket=scope.bucket,
        file_id=scope.synthetic_file,
        epoch=scope.epoch,
        prior_epoch=scope.prior_epoch,
        source_generation=scope.source_generation,
        key_sha256=scope.key_sha256,
        expires=scope.permit.expires,
        approved_ops=scope.approved_ops,
    )

def _bind_restore(auth:RecoveryAuthorization,restore_store:Firestore,*,objects=None,source_db:str|None=None,require_source:bool=False)->None:
    if not isinstance(auth,RecoveryAuthorization):
        raise Stop('recovery authorization required')
    try:
        restore_store.clock.remaining(auth.expires)
    except Stop:
        raise Stop('recovery authorization expired') from None
    expected_src_db=f'projects/{auth.project}/databases/{auth.source_database}'
    expected_dst_db=f'projects/{auth.project}/databases/{auth.restore_database}'
    expected_dst_name=expected_dst_db+'/documents/pulse_feasibility_runs/'+auth.run
    if expected_dst_db==expected_src_db or restore_store.db!=expected_dst_db or restore_store.name!=expected_dst_name:
        raise Stop('restore database isolation mismatch')
    if require_source:
        if type(source_db) is not str or source_db!=expected_src_db:
            raise Stop('source database authorization mismatch')
    elif source_db is not None and (type(source_db) is not str or source_db!=expected_src_db):
        raise Stop('source database authorization mismatch')
    if (restore_store.clock.permit.project!=auth.project
        or restore_store.clock.permit.run!=auth.run
        or restore_store.epoch!=auth.epoch
        or restore_store.file_id!=auth.file_id
        or restore_store.generation!=auth.source_generation):
        raise Stop('restore store binding mismatch')
    if objects is not None:
        expected_obj_path='/storage/v1/b/'+segment(auth.bucket)+'/o'
        if (objects.http.clock is not restore_store.clock
            or objects.bucket!=auth.bucket
            or objects.prefix!=auth.run+'/'
            or objects.path!=expected_obj_path):
            raise Stop('recovery bucket binding mismatch')

def inventory_digest(day_docs)->str:
    """Deterministic SHA-256 over pins and tombstones, independent of epoch."""
    rows=[]
    seen=set()
    for d in day_docs:
        if not isinstance(d,dict) or set(d)!={'epoch','meter','day','pins'} or not isinstance(d['pins'],dict):
            raise Stop('invalid day inventory shape')
        key=(d['meter'],d['day'])
        if key in seen:
            raise Stop('duplicate day inventory entry')
        seen.add(key)
        if not d['pins']:
            continue
        pin_rows=[]
        for utc,row in sorted(d['pins'].items()):
            if not isinstance(row,dict) or set(row)!={'generation','value'}:
                raise Stop('invalid pin inventory row')
            pin_rows.append([utc,row['generation'],row['value']])
        rows.append([d['meter'],d['day'],pin_rows])
    rows.sort(key=lambda item:(item[0],item[1]))
    raw=json.dumps(rows,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()

def _list_collection_docs(store:Firestore,collection_id:str,cutoff:int)->list:
    out=[]
    token=''
    while True:
        req={'parent':store.name,'collection_id':collection_id,'page_size':200}
        if token:req['page_token']=token
        try:
            resp=store.client.list_documents(request=req,retry=None,timeout=store.clock.remaining(cutoff))
        except exc.GoogleAPICallError:
            raise Stop(f'{collection_id} listing unavailable') from None
        page=getattr(resp,'_response',resp)
        docs=list(getattr(page,'documents',resp))
        out.extend(docs)
        token=getattr(page,'next_page_token','')
        if not token:break
    return out

def list_day_documents(store:Firestore,cutoff:int)->tuple:
    """Enumerate and validate every day document belonging to store.epoch from Firestore."""
    pins=Pins(store)
    docs=_list_collection_docs(store,'days',cutoff)
    matched=[]
    for doc in docs:
        if set(doc.fields)!={'v'}:
            raise Stop('day document shape invalid')
        parsed=json_object(doc.fields['v'].string_value.encode())
        if parsed.get('epoch')!=store.epoch:
            continue
        meter=parsed.get('meter');day=parsed.get('day')
        if type(meter) is not str or type(day) is not str:
            raise Stop('day document identity invalid')
        if doc.name!=pins.day_name(meter,day):
            raise Stop('day document key mismatch')
        _,validated,stamp=pins.day(meter,day,cutoff)
        if stamp is None or validated!=parsed:
            raise Stop('day document validation mismatch')
        if validated['pins']:
            matched.append(validated)
    matched.sort(key=lambda d:(d['meter'],d['day']))
    return tuple(matched)

def count_epoch_receipts(store:Firestore,cutoff:int)->int:
    """Count receipt documents belonging to store.epoch."""
    docs=_list_collection_docs(store,'receipts',cutoff)
    total=0
    for doc in docs:
        if set(doc.fields)!={'v'}:
            raise Stop('receipt document shape invalid')
        parsed=json_object(doc.fields['v'].string_value.encode())
        if parsed.get('epoch')==store.epoch:
            total+=1
    return total

def capture_nonrollback_evidence(source_store:Firestore,source_objects,*,meters,cutoff:int)->CapturedBaseline:
    """Enumerate authoritative source state, verified cache bytes, and complete pin/tombstone inventory."""
    s,_=source_store.read(cutoff)
    if s.current is None or s.control.high_meta is None or s.control.high_digest is None:
        raise Stop('source baseline incomplete')
    old_bytes=source_objects.read(s.current.name,s.current.generation,cutoff)
    decode_revision(old_bytes,s.current,meters)
    day_docs=list_day_documents(source_store,cutoff)
    return CapturedBaseline(
        source_db=source_store.db,
        state=s,
        cache_bytes=old_bytes,
        day_docs=day_docs,
        note_inventory_digest=inventory_digest(day_docs),
    )

def copy_cache_to_new_epoch(objects,*,auth:RecoveryAuthorization,old_bytes:bytes,cutoff:int)->tuple[str,int,bytes,bool]:
    """Create-only copy of verified cache bytes into <run>/<new_epoch>/1 with structured PartialRecoveryError checkpoints."""
    if not isinstance(auth,RecoveryAuthorization):
        raise Stop('recovery authorization required')
    expected_obj_path='/storage/v1/b/'+segment(auth.bucket)+'/o'
    if objects.bucket!=auth.bucket or objects.prefix!=auth.run+'/' or objects.path!=expected_obj_path:
        raise Stop('recovery bucket binding mismatch')
    if type(old_bytes) is not bytes or not 0<len(old_bytes)<=CACHE_CAP:
        raise Stop('recovery cache size invalid')
    target=f'{auth.run}/{auth.epoch}/1'
    bound_cutoff=min(cutoff,auth.expires)
    # Pre-dispatch expiry check: if already expired before create, zero write happened.
    objects.http.clock.remaining(bound_cutoff)
    reconciled=False
    try:
        new_gen=objects.create(target,old_bytes,bound_cutoff)
    except (ApiError,Ambiguous,Stop) as err:
        if isinstance(err,ApiError) and not _uncertain_http(err):
            # Definitive HTTP rejection from GCS (e.g., 412/403): no new object created by this call.
            raise
        # Transport ambiguity, uncertain HTTP 5xx/timeout, or expiry/parse failure while consuming response:
        # POST may have applied on GCS. No blind upload retry: reconcile exact reserved name via read-only metadata.
        try:
            new_gen,_=objects.metadata(target,bound_cutoff)
        except ApiError as meta_err:
            if meta_err.status==404 and meta_err.structured and meta_err.reasons==('notFound',):
                raise PartialRecoveryError('ambiguous cache copy confirmed absent',{
                    'stage':'copy_cache','cache_name':target,'cache_generation':None,
                    'cache_status':'confirmed_absent','copied_days':0,'locked_installed':False,'locked_status':'not_started',
                }) from meta_err
            raise PartialRecoveryError('ambiguous cache copy uncertain',{
                'stage':'copy_cache','cache_name':target,'cache_generation':None,
                'cache_status':'uncertain','copied_days':0,'locked_installed':False,'locked_status':'not_started',
            }) from meta_err
        except Stop as meta_err:
            raise PartialRecoveryError('ambiguous cache copy uncertain',{
                'stage':'copy_cache','cache_name':target,'cache_generation':None,
                'cache_status':'uncertain','copied_days':0,'locked_installed':False,'locked_status':'not_started',
            }) from meta_err
        reconciled=True
    try:
        readback=objects.read(target,new_gen,bound_cutoff)
    except Stop as err:
        raise PartialRecoveryError('recovery cache readback failed after creation',{
            'stage':'copy_cache_readback','cache_name':target,'cache_generation':new_gen,
            'cache_status':'present_unverified','copied_days':0,'locked_installed':False,'locked_status':'not_started',
        }) from err
    if readback!=old_bytes or digest(readback)!=digest(old_bytes):
        raise PartialRecoveryError('recovery cache readback mismatch',{
            'stage':'copy_cache_readback','cache_name':target,'cache_generation':new_gen,
            'cache_status':'present_unverified','copied_days':0,'locked_installed':False,'locked_status':'not_started',
        })
    return target,new_gen,readback,reconciled

def _commit_guarded(store:Firestore,tx:bytes,writes:list[Write],cutoff:int)->None:
    req=CommitRequest(database=store.db,writes=writes,transaction=tx)
    timeout=store.clock.remaining(cutoff)
    ticket=TICKET.set((store.clock,cutoff))
    try:
        store.client.commit(request=req,retry=None,timeout=timeout)
    except Cutoff:
        raise Stop('recovery dispatch cutoff') from None
    except exc.GoogleAPICallError:
        raise Ambiguous('recovery commit uncertain') from None
    finally:
        TICKET.reset(ticket)

def copy_days_to_new_epoch(restore_store:Firestore,*,auth:RecoveryAuthorization,day_docs,cutoff:int,checkpoint:dict|None=None)->tuple[tuple,bool]:
    """Copy validated day documents (pins + tombstones) into new-epoch keys; reconcile ambiguous commits without blind retry."""
    base_cp=dict(checkpoint or {'cache_name':None,'cache_generation':None,'cache_status':'unknown','locked_installed':False,'locked_status':'not_started'})
    non_empty=[src for src in day_docs if isinstance(src,dict) and src.get('pins')]
    try:
        _bind_restore(auth,restore_store)
        expected_digest=inventory_digest(day_docs)
    except Stop as err:
        if checkpoint is not None:
            raise PartialRecoveryError('recovery day copy stage blocked',{
                **base_cp,'stage':'copy_days','copied_days':0,'total_days':len(non_empty),'day_commit_status':'not_started',
            }) from err
        raise
    restore_pins=Pins(restore_store)
    new_epoch=restore_store.epoch
    bound_cutoff=min(cutoff,auth.expires)
    verified=[]
    reconciled=False
    for src in non_empty:
        new_doc={'epoch':new_epoch,'meter':src['meter'],'day':src['day'],'pins':src['pins']}
        name=restore_pins.day_name(src['meter'],src['day'])
        raw=canonical(new_doc)
        write=Write(
            update=Document(name=name,fields={'v':Value(string_value=raw)}),
            current_document=Precondition(exists=False),
        )
        tx=None
        submitted=False
        ambiguous=False
        try:
            tx=restore_store.client.begin_transaction(
                request={'database':restore_store.db},
                retry=None,
                timeout=restore_store.clock.remaining(bound_cutoff),
            ).transaction
            if not tx:raise Stop('transaction unavailable')
            existing,_=restore_pins.read(name,bound_cutoff,tx)
            if existing is not None:
                raise PartialRecoveryError('target recovery day document already exists',{
                    **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'conflict',
                })
            submitted=True
            _commit_guarded(restore_store,tx,[write],bound_cutoff)
        except Ambiguous:
            ambiguous=True
        except PartialRecoveryError:
            raise
        except (Stop,exc.GoogleAPICallError) as err:
            raise PartialRecoveryError('recovery day copy failed',{
                **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'confirmed_absent',
            }) from err
        finally:
            if tx and not submitted:
                try:
                    restore_store.client.rollback(
                        request={'database':restore_store.db,'transaction':tx},
                        retry=None,
                        timeout=restore_store.clock.remaining(bound_cutoff),
                    )
                except (Stop,exc.GoogleAPICallError):
                    pass
        try:
            _,rb_doc,rb_stamp=restore_pins.day(src['meter'],src['day'],bound_cutoff)
        except Stop as err:
            raise PartialRecoveryError('recovery day readback failed',{
                **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'uncertain',
            }) from err
        if rb_stamp is None:
            raise PartialRecoveryError('recovery day copy confirmed absent',{
                **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'confirmed_absent',
            })
        if rb_doc!=new_doc:
            raise PartialRecoveryError('recovery day copy mismatch',{
                **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'mismatch',
            })
        if ambiguous:
            reconciled=True
        verified.append(rb_doc)
    if inventory_digest(verified)!=expected_digest:
        raise PartialRecoveryError('copied day inventory digest mismatch',{
            **base_cp,'stage':'copy_days','copied_days':len(verified),'total_days':len(non_empty),'day_commit_status':'mismatch',
        })
    return tuple(verified),reconciled

def install_locked_cas(restore_store:Firestore,locked_state:State,*,auth:RecoveryAuthorization,cutoff:int,create_only:bool=False,checkpoint:dict|None=None)->tuple[State,bool]:
    """Install RECOVERY_LOCKED via transactional CAS over cloned old-epoch doc (or create-only),
    reconciling ambiguous replies and distinguishing confirmed_absent vs uncertain outcomes.
    """
    base_cp=dict(checkpoint or {'cache_name':None,'cache_generation':None,'cache_status':'unknown','copied_days':0})
    try:
        _bind_restore(auth,restore_store)
        restore_store.validate(locked_state)
        if (locked_state.control.state!='RECOVERY_LOCKED'
            or locked_state.control.lease is not None
            or locked_state.control.lease_origin is not None):
            raise Stop('locked state required')
        raw=json.dumps(asdict(locked_state),sort_keys=True,separators=(',',':'))
        if len(raw.encode())>65536:
            raise Stop('control size')
    except Stop as err:
        if checkpoint is not None:
            raise PartialRecoveryError('recovery lock install stage blocked',{
                **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'not_started',
            }) from err
        raise
    bound_cutoff=min(cutoff,auth.expires)
    tx=None
    submitted=False
    ambiguous=False
    orig_stamp=None
    try:
        tx=restore_store.client.begin_transaction(
            request={'database':restore_store.db},
            retry=None,
            timeout=restore_store.clock.remaining(bound_cutoff),
        ).transaction
        if not tx:raise Stop('transaction unavailable')
        if create_only:
            pre=Precondition(exists=False)
        else:
            d=restore_store.client.get_document(
                request={'name':restore_store.name,'transaction':tx},
                retry=None,
                timeout=restore_store.clock.remaining(bound_cutoff),
            )
            if d.name!=restore_store.name or set(d.fields)!={'v'} or not d.update_time:
                raise Stop('cloned control identity mismatch')
            existing=decode(d.fields['v'].string_value.encode())
            if existing.run!=locked_state.run or existing.control.epoch!=auth.prior_epoch:
                raise Stop('cloned control epoch mismatch')
            orig_stamp=d.update_time
            pre=Precondition(update_time=orig_stamp)
        write=Write(
            update=Document(name=restore_store.name,fields={'v':Value(string_value=raw)}),
            current_document=pre,
        )
        submitted=True
        _commit_guarded(restore_store,tx,[write],bound_cutoff)
    except Ambiguous:
        ambiguous=True
    except (Stop,exc.GoogleAPICallError) as err:
        raise PartialRecoveryError('recovery lock install failed',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'confirmed_absent',
        }) from err
    finally:
        if tx and not submitted:
            try:
                restore_store.client.rollback(
                    request={'database':restore_store.db,'transaction':tx},
                    retry=None,
                    timeout=restore_store.clock.remaining(bound_cutoff),
                )
            except (Stop,exc.GoogleAPICallError):
                pass
    try:
        raw_doc=restore_store.client.get_document(
            request={'name':restore_store.name},
            retry=None,
            timeout=restore_store.clock.remaining(bound_cutoff),
        )
    except exc.NotFound as err:
        raise PartialRecoveryError('recovery lock confirmed absent',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'confirmed_absent',
        }) from err
    except (Stop,exc.GoogleAPICallError) as err:
        raise PartialRecoveryError('recovery lock readback uncertain',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'uncertain',
        }) from err
    if raw_doc.name!=restore_store.name or set(raw_doc.fields)!={'v'} or not raw_doc.update_time:
        raise PartialRecoveryError('recovery lock identity invalid',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'uncertain',
        })
    try:
        observed=decode(raw_doc.fields['v'].string_value.encode())
    except Stop as err:
        raise PartialRecoveryError('recovery lock readback decode failed',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'uncertain',
        }) from err
    if not create_only and observed.control.epoch==auth.prior_epoch and raw_doc.update_time==orig_stamp:
        raise PartialRecoveryError('recovery lock confirmed absent',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'confirmed_absent',
        })
    try:
        found=restore_store.validate(observed)
    except Stop as err:
        raise PartialRecoveryError('recovery lock validation mismatch',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'uncertain',
        }) from err
    if found!=locked_state or found.control.state!='RECOVERY_LOCKED' or effective(found.control,restore_store.clock.now()):
        raise PartialRecoveryError('locked state readback mismatch',{
            **base_cp,'stage':'install_locked','locked_installed':False,'locked_status':'uncertain',
        })
    return found,ambiguous

def execute_recovery_copy_forward(
    *,
    auth:RecoveryAuthorization,
    baseline:CapturedBaseline,
    restore_store:Firestore,
    objects,
    key_digest:str,
    expected_key_digest:str,
    expected_note_inventory_digest:str,
    meters,
    old_runtime_fenced:bool,
    epoch_reserved:bool,
    rollback_reviewed:bool,
    cutoff:int,
    create_only_control:bool=False,
)->RecoveryResult:
    """Authorized end-to-end admin copy-forward into a distinct restore database, ending in RECOVERY_LOCKED."""
    if not isinstance(baseline,CapturedBaseline) or not isinstance(baseline.state,State) or not isinstance(baseline.state.control,Control):
        raise Stop('invalid recovery baseline')
    _bind_restore(auth,restore_store,objects=objects,source_db=baseline.source_db,require_source=True)
    s=baseline.state
    if (any(v is not True for v in (old_runtime_fenced,epoch_reserved,rollback_reviewed))
        or s.run!=auth.run
        or s.control.file_id!=auth.file_id
        or s.control.generation!=auth.source_generation
        or s.control.epoch!=auth.prior_epoch
        or s.current is None
        or restore_store.epoch==s.control.epoch
        or expected_key_digest!=auth.key_sha256
        or key_digest!=expected_key_digest):
        raise Stop('recovery prerequisites or source identity unmet')
    if any(not isinstance(d,dict) or d.get('epoch')!=auth.prior_epoch for d in baseline.day_docs):
        raise Stop('baseline day inventory epoch mismatch')
    computed_note_digest=inventory_digest(baseline.day_docs)
    if computed_note_digest!=baseline.note_inventory_digest or computed_note_digest!=expected_note_inventory_digest:
        raise Stop('baseline inventory digest mismatch')
    if digest(baseline.cache_bytes)!=s.current.digest:
        raise Stop('baseline cache digest mismatch')
    decode_revision(baseline.cache_bytes,s.current,meters)
    with restore_store.clock.bounded(auth.expires):
        bound_cutoff=min(cutoff,auth.expires)
        if count_epoch_receipts(restore_store,bound_cutoff)!=0:
            raise Stop('target recovery epoch already contains receipts')
        target_name,new_gen,new_bytes,rec_cache=copy_cache_to_new_epoch(
            objects,auth=auth,old_bytes=baseline.cache_bytes,cutoff=bound_cutoff
        )
        cp={
            'cache_name':target_name,'cache_generation':new_gen,'cache_status':'confirmed',
            'copied_days':0,'total_days':len(baseline.day_docs),
            'day_commit_status':'not_started','locked_installed':False,'locked_status':'not_started',
        }
        ev=RecoveryEvidence(
            run=s.run,
            old_epoch=s.control.epoch,
            new_epoch=restore_store.epoch,
            file_id=s.control.file_id,
            source_generation=s.control.generation,
            highest=s.control.highest,
            highest_digest=s.control.high_digest,
            highest_meta=s.control.high_meta,
            accepted_floor=s.control.accepted_version,
            accepted_ref=s.current,
            note_inventory_digest=computed_note_digest,
            key_digest=key_digest,
            old_runtime_fenced=old_runtime_fenced,
            epoch_reserved=epoch_reserved,
            rollback_reviewed=rollback_reviewed,
        )
        try:
            locked=prepare_locked(
                ev,
                old_bytes=baseline.cache_bytes,
                new_bytes=new_bytes,
                new_generation=new_gen,
                expected_note_digest=expected_note_inventory_digest,
                expected_key_digest=expected_key_digest,
                meters=meters,
            )
        except Stop as err:
            raise PartialRecoveryError('prepare_locked failed after cache copy',{**cp,'stage':'prepare_locked'}) from err
        copied,rec_days=copy_days_to_new_epoch(
            restore_store,auth=auth,day_docs=baseline.day_docs,cutoff=bound_cutoff,checkpoint=cp
        )
        cp['copied_days']=len(copied)
        cp['day_commit_status']='confirmed'
        installed,rec_lock=install_locked_cas(
            restore_store,locked,auth=auth,cutoff=bound_cutoff,create_only=create_only_control,checkpoint=cp
        )
    return RecoveryResult(
        locked_state=installed,
        cache_name=target_name,
        cache_generation=new_gen,
        copied_days=len(copied),
        note_inventory_digest=expected_note_inventory_digest,
        reconciled_ambiguous=rec_cache or rec_days or rec_lock,
    )

def reopen_recovery(
    restore_store:Firestore,
    objects,
    *,
    auth:RecoveryAuthorization,
    exact_locked_state:State,
    expected_note_inventory_digest:str,
    independent_owner_approval:bool,
    cutoff:int,
)->State:
    """Perform full destination reconciliation (cache, day inventory, zero new-epoch receipts) before explicit reopen."""
    _bind_restore(auth,restore_store,objects=objects)
    with restore_store.clock.bounded(auth.expires):
        bound_cutoff=min(cutoff,auth.expires)
        ref=exact_locked_state.current
        if ref is None or ref.generation is None:
            raise Stop('locked state missing cache reference')
        found_bytes=objects.read(ref.name,ref.generation,bound_cutoff)
        if digest(found_bytes)!=ref.digest:
            raise Stop('copied cache verification failed')
        dest_days=list_day_documents(restore_store,bound_cutoff)
        if inventory_digest(dest_days)!=expected_note_inventory_digest:
            raise Stop('destination day inventory mismatch before reopen')
        if count_epoch_receipts(restore_store,bound_cutoff)!=0:
            raise Stop('unexpected new-epoch receipts present before reopen')
        unlocked=reopen_locked(
            exact_locked_state,
            exact_locked_state=exact_locked_state,
            independent_owner_approval=independent_owner_approval,
            verified_copy_still_present=True,
        )
        if not restore_store.update(exact_locked_state,unlocked,bound_cutoff):
            raise Stop('reopen CAS failed')
        found,_=restore_store.read(bound_cutoff)
        if found!=unlocked or found.control.state!='UNVERIFIED' or found.control.lease is not None:
            raise Stop('reopen readback mismatch')
    return found
