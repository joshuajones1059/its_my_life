"""Administrator copy-forward recovery orchestration wrapping recovery.py (B06/F10).
Never imported by app.py or serve.py. Preserves pins and delete tombstones across
a reserved new epoch, excludes old receipts, installs RECOVERY_LOCKED with CAS,
and requires independent readback before explicit reopen.
"""
from __future__ import annotations
from dataclasses import dataclass,asdict
import hashlib,json
from google.api_core import exceptions as exc
from google.cloud.firestore_v1.types import Document,Value,Write,Precondition,CommitRequest
from .contract import effective
from .coordinator import digest,decode_revision
from .pins import Pins,canonical
from .providers import Stop,Ambiguous
from .recovery import RecoveryEvidence,prepare_locked,reopen_locked
from .store import Firestore,State,TICKET,Cutoff,decode

@dataclass(frozen=True)
class CapturedBaseline:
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

def capture_nonrollback_evidence(source_store:Firestore,source_pins:Pins,source_objects,*,meters,days_by_meter:dict,cutoff:int)->CapturedBaseline:
    """Read authoritative source state, verified cache bytes, and complete pin/tombstone inventory."""
    s,_=source_store.read(cutoff)
    if s.current is None or s.control.high_meta is None or s.control.high_digest is None:
        raise Stop('source baseline incomplete')
    old_bytes=source_objects.read(s.current.name,s.current.generation,cutoff)
    decode_revision(old_bytes,s.current,meters)
    collected=[]
    for meter in sorted(days_by_meter):
        for day in sorted(set(days_by_meter[meter])):
            _,data,stamp=source_pins.day(meter,day,cutoff)
            if stamp is not None and data['pins']:
                collected.append(data)
    return CapturedBaseline(
        state=s,
        cache_bytes=old_bytes,
        day_docs=tuple(collected),
        note_inventory_digest=inventory_digest(collected),
    )

def copy_cache_to_new_epoch(objects,*,run:str,new_epoch:str,old_bytes:bytes,cutoff:int)->tuple[str,int,bytes]:
    """Create-only copy of verified cache bytes into <run>/<new_epoch>/1 with exact generation readback."""
    target=f'{run}/{new_epoch}/1'
    new_gen=objects.create(target,old_bytes,cutoff)
    readback=objects.read(target,new_gen,cutoff)
    if readback!=old_bytes or digest(readback)!=digest(old_bytes):
        raise Stop('recovery cache readback mismatch')
    return target,new_gen,readback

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

def copy_days_to_new_epoch(restore_store:Firestore,*,day_docs,cutoff:int)->tuple:
    """Copy validated day documents (pins + tombstones) into new-epoch keys; never copy old receipts."""
    restore_pins=Pins(restore_store)
    new_epoch=restore_store.epoch
    expected_digest=inventory_digest(day_docs)
    verified=[]
    for src in day_docs:
        if not src['pins']:
            continue
        new_doc={'epoch':new_epoch,'meter':src['meter'],'day':src['day'],'pins':src['pins']}
        name=restore_pins.day_name(src['meter'],src['day'])
        raw=canonical(new_doc)
        write=Write(
            update=Document(name=name,fields={'v':Value(string_value=raw)}),
            current_document=Precondition(exists=False),
        )
        tx=None
        submitted=False
        try:
            tx=restore_store.client.begin_transaction(
                request={'database':restore_store.db},
                retry=None,
                timeout=restore_store.clock.remaining(cutoff),
            ).transaction
            if not tx:raise Stop('transaction unavailable')
            existing,_=restore_pins.read(name,cutoff,tx)
            if existing is not None:raise Stop('target recovery day document already exists')
            submitted=True
            _commit_guarded(restore_store,tx,[write],cutoff)
        except exc.GoogleAPICallError:
            raise Stop('recovery day copy unavailable') from None
        finally:
            if tx and not submitted:
                try:
                    restore_store.client.rollback(
                        request={'database':restore_store.db,'transaction':tx},
                        retry=None,
                        timeout=restore_store.clock.remaining(cutoff),
                    )
                except (Stop,exc.GoogleAPICallError):
                    pass
        _,rb_doc,rb_stamp=restore_pins.day(src['meter'],src['day'],cutoff)
        if rb_stamp is None or rb_doc!=new_doc:
            raise Stop('copied day document readback mismatch')
        verified.append(rb_doc)
    if inventory_digest(verified)!=expected_digest:
        raise Stop('copied day inventory digest mismatch')
    return tuple(verified)

def install_locked_cas(restore_store:Firestore,locked_state:State,*,expected_old_epoch:str,cutoff:int,create_only:bool=False)->State:
    """Install RECOVERY_LOCKED via transactional CAS over a cloned old-epoch doc (or create-only)."""
    restore_store.validate(locked_state)
    if (locked_state.control.state!='RECOVERY_LOCKED'
        or locked_state.control.lease is not None
        or locked_state.control.lease_origin is not None):
        raise Stop('locked state required')
    raw=json.dumps(asdict(locked_state),sort_keys=True,separators=(',',':'))
    if len(raw.encode())>65536:
        raise Stop('control size')
    tx=None
    submitted=False
    try:
        tx=restore_store.client.begin_transaction(
            request={'database':restore_store.db},
            retry=None,
            timeout=restore_store.clock.remaining(cutoff),
        ).transaction
        if not tx:raise Stop('transaction unavailable')
        if create_only:
            pre=Precondition(exists=False)
        else:
            d=restore_store.client.get_document(
                request={'name':restore_store.name,'transaction':tx},
                retry=None,
                timeout=restore_store.clock.remaining(cutoff),
            )
            if d.name!=restore_store.name or set(d.fields)!={'v'} or not d.update_time:
                raise Stop('cloned control identity mismatch')
            existing=decode(d.fields['v'].string_value.encode())
            if existing.run!=locked_state.run or existing.control.epoch!=expected_old_epoch:
                raise Stop('cloned control epoch mismatch')
            pre=Precondition(update_time=d.update_time)
        write=Write(
            update=Document(name=restore_store.name,fields={'v':Value(string_value=raw)}),
            current_document=pre,
        )
        submitted=True
        _commit_guarded(restore_store,tx,[write],cutoff)
    except exc.GoogleAPICallError:
        raise Stop('recovery install unavailable') from None
    finally:
        if tx and not submitted:
            try:
                restore_store.client.rollback(
                    request={'database':restore_store.db,'transaction':tx},
                    retry=None,
                    timeout=restore_store.clock.remaining(cutoff),
                )
            except (Stop,exc.GoogleAPICallError):
                pass
    found,_=restore_store.read(cutoff)
    if found!=locked_state or found.control.state!='RECOVERY_LOCKED' or effective(found.control,restore_store.clock.now()):
        raise Stop('locked state readback mismatch')
    return found

def execute_recovery_copy_forward(
    *,
    baseline:CapturedBaseline,
    restore_store:Firestore,
    objects,
    key_digest:str,
    meters,
    old_runtime_fenced:bool,
    epoch_reserved:bool,
    rollback_reviewed:bool,
    cutoff:int,
    create_only_control:bool=False,
)->RecoveryResult:
    """End-to-end admin copy-forward into a cloned/fresh restore database, ending in RECOVERY_LOCKED."""
    s=baseline.state
    new_epoch=restore_store.epoch
    if any(v is not True for v in (old_runtime_fenced,epoch_reserved,rollback_reviewed)) or new_epoch==s.control.epoch:
        raise Stop('recovery prerequisites unmet')
    target_name,new_gen,new_bytes=copy_cache_to_new_epoch(
        objects,run=s.run,new_epoch=new_epoch,old_bytes=baseline.cache_bytes,cutoff=cutoff
    )
    ev=RecoveryEvidence(
        run=s.run,
        old_epoch=s.control.epoch,
        new_epoch=new_epoch,
        file_id=s.control.file_id,
        source_generation=s.control.generation,
        highest=s.control.highest,
        highest_digest=s.control.high_digest,
        highest_meta=s.control.high_meta,
        accepted_floor=s.control.accepted_version,
        accepted_ref=s.current,
        note_inventory_digest=baseline.note_inventory_digest,
        key_digest=key_digest,
        old_runtime_fenced=old_runtime_fenced,
        epoch_reserved=epoch_reserved,
        rollback_reviewed=rollback_reviewed,
    )
    locked=prepare_locked(
        ev,
        old_bytes=baseline.cache_bytes,
        new_bytes=new_bytes,
        new_generation=new_gen,
        expected_note_digest=baseline.note_inventory_digest,
        expected_key_digest=key_digest,
        meters=meters,
    )
    copied=copy_days_to_new_epoch(restore_store,day_docs=baseline.day_docs,cutoff=cutoff)
    installed=install_locked_cas(
        restore_store,
        locked,
        expected_old_epoch=s.control.epoch,
        cutoff=cutoff,
        create_only=create_only_control,
    )
    return RecoveryResult(
        locked_state=installed,
        cache_name=target_name,
        cache_generation=new_gen,
        copied_days=len(copied),
        note_inventory_digest=baseline.note_inventory_digest,
    )

def reopen_recovery(restore_store:Firestore,objects,*,exact_locked_state:State,independent_owner_approval:bool,cutoff:int)->State:
    """Verify copied cache presence and explicitly reopen RECOVERY_LOCKED -> UNVERIFIED (no lease)."""
    ref=exact_locked_state.current
    if ref is None or ref.generation is None:
        raise Stop('locked state missing cache reference')
    found_bytes=objects.read(ref.name,ref.generation,cutoff)
    if digest(found_bytes)!=ref.digest:
        raise Stop('copied cache verification failed')
    unlocked=reopen_locked(
        exact_locked_state,
        exact_locked_state=exact_locked_state,
        independent_owner_approval=independent_owner_approval,
        verified_copy_still_present=True,
    )
    if not restore_store.update(exact_locked_state,unlocked,cutoff):
        raise Stop('reopen CAS failed')
    found,_=restore_store.read(cutoff)
    if found!=unlocked or found.control.state!='UNVERIFIED' or found.control.lease is not None:
        raise Stop('reopen readback mismatch')
    return found
