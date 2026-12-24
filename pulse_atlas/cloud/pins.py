"""Bounded day documents, tombstones and atomic operation receipts.
All browser mutations bind to the authoritative control read set. No blind retry.
"""
from dataclasses import dataclass
from datetime import datetime,timezone,timedelta
import hashlib,json,re,uuid
from google.api_core import exceptions as exc
from google.cloud.firestore_v1.types import Document,Value,Write,Precondition,CommitRequest
from pulse_atlas.private_api import TAGS
from pulse_atlas.engine import LOCAL
from .contract import effective
from .providers import Stop,Ambiguous,json_object
from .store import TICKET,Cutoff

UTC=timezone.utc
CAP=512*1024
def hashtext(*parts):
    return hashlib.sha256(json.dumps(parts,ensure_ascii=True,separators=(',',':')).encode()).hexdigest()
def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'))
def anchor(value):
    if type(value)is not str or len(value)>32:raise Stop('invalid anchor')
    try:t=datetime.fromisoformat(value)
    except ValueError:raise Stop('invalid anchor') from None
    if t.utcoffset()!=timedelta(0) or t.isoformat()!=value or t.minute%15 or t.second or t.microsecond:raise Stop('invalid anchor')
    return t
def check_fields(tag,text):
    if type(tag)is not str or tag not in TAGS or type(text)is not str or len(text)>500:raise Stop('invalid pin')
    try:text.encode('utf-8')
    except UnicodeError:raise Stop('invalid pin') from None
def check_generation(n):
    if type(n)is not int or not 0<=n<2**53-1:raise Stop('invalid pin generation')
    return n

@dataclass(frozen=True)
class Mutation:
    meter:str
    utc:str
    tag:str
    text:str
    expected:int
    operation:str
    epoch:str
    remove:bool
    def validate(self):
        anchor(self.utc);check_fields(self.tag,self.text);check_generation(self.expected)
        if (not re.fullmatch('[a-f0-9]{24}',self.meter) or not re.fullmatch('[a-f0-9]{32}',self.epoch)
            or not re.fullmatch('[a-f0-9]{32}',self.operation) or type(self.remove)is not bool):raise Stop('mutation identity')
    def fingerprint(self):return hashtext(self.epoch,self.meter,self.utc,self.tag,self.text,self.expected,self.remove)

class Pins:
    def __init__(self,store):self.store=store;self.clock=store.clock
    def path(self,kind,key):
        if kind not in ('days','receipts') or not re.fullmatch('[a-f0-9]{64}',key):raise Stop('document identity')
        return self.store.name+'/'+kind+'/'+key
    def read(self,name,cutoff,tx=b''):
        req={'name':name}
        if tx:req['transaction']=tx
        try:d=self.store.client.get_document(request=req,retry=None,timeout=self.clock.remaining(cutoff))
        except exc.NotFound:return None,None
        except exc.GoogleAPICallError:raise Stop('pin state unavailable') from None
        if d.name!=name or set(d.fields)!= {'v'} or not d.update_time:raise Stop('pin document identity')
        raw=d.fields['v'].string_value.encode()
        if len(raw)>CAP:raise Stop('pin document bound')
        return json_object(raw),d.update_time
    def authority(self,s,cutoff):
        observed,_=self.store.read(cutoff)
        if observed!=s or not effective(observed.control,self.clock.now()):raise Stop('authority changed')
    def day_name(self,meter,day):return self.path('days',hashtext(self.store.epoch,meter,day))
    def day(self,meter,day,cutoff,tx=b''):
        name=self.day_name(meter,day);data,stamp=self.read(name,cutoff,tx)
        if data is None:data={'epoch':self.store.epoch,'meter':meter,'day':day,'pins':{}}
        if set(data)!= {'epoch','meter','day','pins'} or (data['epoch'],data['meter'],data['day'])!=(self.store.epoch,meter,day) or not isinstance(data['pins'],dict) or len(data['pins'])>100:raise Stop('pin inventory')
        for utc,r in data['pins'].items():
            if anchor(utc).astimezone(LOCAL).date().isoformat()!=day or not isinstance(r,dict) or set(r)!= {'generation','value'} or check_generation(r['generation'])==0:raise Stop('pin row')
            v=r['value']
            if v is not None:
                if not isinstance(v,dict) or set(v)!= {'id','tag','text','created','edited'} or type(v['id']) is not str or not re.fullmatch('[a-f0-9]{32}',v['id']):raise Stop('pin value')
                check_fields(v['tag'],v['text'])
                try:
                    a,b=(datetime.fromisoformat(v[k]) for k in ('created','edited'))
                    if a.utcoffset()!=timedelta(0) or b.utcoffset()!=timedelta(0) or b<a:raise ValueError
                except (ValueError,TypeError):raise Stop('pin timestamp') from None
        return name,data,stamp
    def read_day(self,s,meter,day,cutoff):
        _,data,_=self.day(meter,day,cutoff)
        self.authority(s,cutoff)
        return data['pins']
    def _write(self,name,data,stamp):
        raw=canonical(data)
        if len(raw.encode())>CAP:raise Stop('pin bound')
        return Write(update=Document(name=name,fields={'v':Value(string_value=raw)}),current_document=Precondition(update_time=stamp) if stamp is not None else Precondition(exists=False))
    def _receipt(self,r,m):
        if not isinstance(r,dict) or set(r)!= {'fp','epoch','outcome','generation'} or r['epoch']!=m.epoch or r['outcome'] not in ('APPLIED','CONFLICT') or type(r['fp']) is not str or not re.fullmatch('[a-f0-9]{64}',r['fp']):raise Stop('invalid receipt')
        check_generation(r['generation'])
        if r['fp']!=m.fingerprint():return {'outcome':'MISMATCH'}
        return {'outcome':r['outcome'],'generation':r['generation']}
    def mutate(self,s,m,cutoff,*,eligible):
        m.validate()
        if m.epoch!=self.store.epoch or not eligible:raise Stop('pin anchor outside approved revision')
        client=self.store.client;tx=None;submitted=False
        receipt_name=self.path('receipts',hashtext(m.epoch,m.operation))
        try:
            tx=client.begin_transaction(request={'database':self.store.db},retry=None,timeout=self.clock.remaining(cutoff)).transaction
            if not tx:raise Stop('transaction unavailable')
            current,_=self.store.read(cutoff,tx)
            if current!=s or not effective(current.control,self.clock.now()):raise Stop('authority changed')
            receipt,_=self.read(receipt_name,cutoff,tx)
            if receipt is None:
                day=anchor(m.utc).astimezone(LOCAL).date().isoformat()
                name,data,stamp=self.day(m.meter,day,cutoff,tx)
                old=data['pins'].get(m.utc,{'generation':0,'value':None})
                gen=old['generation'];applied=gen==m.expected
                receipt={'fp':m.fingerprint(),'epoch':m.epoch,'outcome':'APPLIED' if applied else 'CONFLICT','generation':gen+int(applied)}
                writes=[self._write(receipt_name,receipt,None)]
                if applied:
                    value=None
                    if not m.remove:
                        prev=old['value'];now=datetime.fromtimestamp(self.clock.now(),UTC).isoformat()
                        value={'id':prev['id'] if prev else uuid.uuid4().hex,'tag':m.tag,'text':m.text,'created':prev['created'] if prev else now,'edited':now}
                    data['pins'][m.utc]={'generation':gen+1,'value':value}
                    writes.append(self._write(name,data,stamp))
                rpc=CommitRequest(database=self.store.db,transaction=tx,writes=writes)
                timeout=self.clock.remaining(cutoff);ticket=TICKET.set((self.clock,cutoff))
                try:
                    submitted=True;client.commit(request=rpc,retry=None,timeout=timeout)
                except Cutoff:
                    submitted=False;raise Stop('pin dispatch cutoff') from None
                except (exc.Aborted,exc.FailedPrecondition,exc.AlreadyExists):
                    # Competing identical operation may have committed first. Read receipt only.
                    pass
                except exc.GoogleAPICallError:pass
                finally:TICKET.reset(ticket)
        except exc.GoogleAPICallError:raise Stop('pin transaction unavailable') from None
        finally:
            if tx and not submitted:
                try:client.rollback(request={'database':self.store.db,'transaction':tx},retry=None,timeout=self.clock.remaining(cutoff))
                except (Stop,exc.GoogleAPICallError):pass
        # Receipt checked before mutable pin generation on replay, but current authority is mandatory.
        found,_=self.read(receipt_name,cutoff)
        if found is None:raise Ambiguous('pin outcome unresolved')
        self.authority(s,cutoff)
        self.clock.remaining(cutoff)
        return self._receipt(found,m)
