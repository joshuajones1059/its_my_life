"""Administrator-side copy-forward state preparation; no provider calls or IAP route.
External nonrollback evidence, independent owner review and IAM fencing are required.
A restored control is never serving authority, and no lease is inherited.
"""
from dataclasses import dataclass,replace
import re
from .contract import Control,Meta,trustworthy_meta
from .store import State,Ref,hexhash,eligible_meta
from .coordinator import digest,decode_revision
from .providers import Stop

@dataclass(frozen=True)
class RecoveryEvidence:
    run:str
    old_epoch:str
    new_epoch:str
    file_id:str
    source_generation:str
    highest:int
    highest_digest:str
    highest_meta:Meta
    accepted_floor:int
    accepted_ref:Ref
    note_inventory_digest:str
    key_digest:str
    old_runtime_fenced:bool
    epoch_reserved:bool
    rollback_reviewed:bool

def prepare_locked(e,*,old_bytes,new_bytes,new_generation,expected_note_digest,expected_key_digest,meters):
    """Only after admin readback of exact original and newly reserved immutable bytes.
    The returned State must be installed by an independently authenticated admin with CAS.
    Neither checkboxes nor content hashes by themselves prove independent review.
    """
    if (any(x is not True for x in (e.old_runtime_fenced,e.epoch_reserved,e.rollback_reviewed))
        or not re.fullmatch(r'pulse-feas-[a-f0-9]{16}',e.run) or e.old_epoch==e.new_epoch
        or not all(re.fullmatch('[a-f0-9]{32}',n) for n in (e.old_epoch,e.new_epoch,e.source_generation))
        or not all(hexhash(x) for x in (e.highest_digest,e.note_inventory_digest,e.key_digest))
        or not isinstance(e.highest_meta,Meta) or not trustworthy_meta(e.highest_meta)
        or e.highest_meta.id!=e.file_id or e.highest_meta.version!=str(e.highest)
        or e.highest_meta.sha256 is not None and e.highest_meta.sha256!=e.highest_digest
        or expected_note_digest!=e.note_inventory_digest or expected_key_digest!=e.key_digest
        or type(new_generation)is not int or new_generation<=0
        or not 0<e.accepted_floor<=e.accepted_ref.version<=e.highest<2**63):
        raise Stop('recovery evidence incomplete')
    r=e.accepted_ref
    if (not re.fullmatch(re.escape(e.run+'/'+e.old_epoch+'/')+r'[1-9][0-9]{0,18}',r.name)
        or type(r.generation)is not int or r.generation<=0
        or digest(old_bytes)!=r.digest or old_bytes!=new_bytes
        or r.version==e.highest and (r.raw_digest!=e.highest_digest or not eligible_meta(e.highest_meta))):raise Stop('recovery copy mismatch')
    decode_revision(new_bytes,r,meters)
    new=replace(r,name=e.run+'/'+e.new_epoch+'/1',generation=new_generation,fence=e.new_epoch,end=0)
    control=Control(epoch=e.new_epoch,generation=e.source_generation,file_id=e.file_id,state='RECOVERY_LOCKED',
                    highest=e.highest,high_meta=e.highest_meta,high_digest=e.highest_digest,accepted_version=r.version,accepted_name=new.name,
                    accepted_generation=new_generation,accepted_digest=r.digest,content_status='ACCEPTED' if r.version==e.highest else 'REJECTED')
    return State(e.run,0,control,seq=1,current=new)

def reopen_locked(s,*,exact_locked_state,independent_owner_approval,verified_copy_still_present):
    if s!=exact_locked_state or s.control.state!='RECOVERY_LOCKED' or s.control.lease is not None or independent_owner_approval is not True or verified_copy_still_present is not True:raise Stop('reopen blocked')
    # Ordinary runtime still needs a new full exact-ID observation to serve.
    return replace(s,serial=s.serial+1,control=replace(s.control,state='UNVERIFIED',lease=None,lease_origin=None,revision=s.control.revision+1))
