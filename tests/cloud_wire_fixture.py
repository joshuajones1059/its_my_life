"""Offline SDK wire lab. No cloud endpoint, credentials, or user-supplied paths."""
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
import json, grpc
from contextvars import ContextVar
from google.protobuf.empty_pb2 import Empty
from google.cloud.firestore_v1.services.firestore import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.grpc import FirestoreGrpcTransport
from google.cloud.firestore_v1.types import (Document,Value,Write,Precondition,
    BeginTransactionRequest,BeginTransactionResponse,RollbackRequest,CommitRequest, CommitResponse, GetDocumentRequest,
    ListDocumentsRequest,ListDocumentsResponse)
from google.protobuf.timestamp_pb2 import Timestamp
from google.api_core import exceptions as exc
DB='projects/demo-pulse-local/databases/(default)'
admission=ContextVar('admission',default=None)
class DispatchCutoff(Exception):pass
class DispatchGuard(grpc.UnaryUnaryClientInterceptor):
    def __init__(self,hook):self.hook=hook
    def intercept_unary_unary(self,continuation,details,request):
        if details.method.endswith('/Commit'):
            ticket=admission.get()
            if ticket is None:raise DispatchCutoff('missing admission')
            now,cutoff=ticket
            self.hook()
            if cutoff-now()<=2:raise DispatchCutoff('commit dispatch cutoff')
        return continuation(details,request)

PREFIX=DB+'/documents/lab/'
def doc(k,v):
    return Document(name=PREFIX+k,fields={'v': Value(string_value=json.dumps(v,sort_keys=True))})

class Loop:
    """Subset: atomic update-time/exists CAS only. Not a Firestore emulator."""
    def __init__(self,initial,*,db=None,prefix=None):
        self.db=db;self.prefix=prefix
        self.lock=Lock(); self.docs={};self.seq=0;self.calls=[];self.fault=None
        self.tx={};self.n=0;self.bound=[];self.set('control',initial)
        self.s=grpc.server(ThreadPoolExecutor(max_workers=8))
        self.s.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(
            'google.firestore.v1.Firestore',{
            'BeginTransaction':grpc.unary_unary_rpc_method_handler(self.begin,request_deserializer=BeginTransactionRequest.deserialize,response_serializer=BeginTransactionResponse.serialize),
            'Rollback':grpc.unary_unary_rpc_method_handler(self.rollback,request_deserializer=RollbackRequest.deserialize,response_serializer=Empty.SerializeToString),
            'GetDocument':grpc.unary_unary_rpc_method_handler(self.get,request_deserializer=GetDocumentRequest.deserialize,response_serializer=Document.serialize),
            'ListDocuments':grpc.unary_unary_rpc_method_handler(self.list_docs,request_deserializer=ListDocumentsRequest.deserialize,response_serializer=ListDocumentsResponse.serialize),
            'Commit':grpc.unary_unary_rpc_method_handler(self.commit,request_deserializer=CommitRequest.deserialize,response_serializer=CommitResponse.serialize)
            }),))
        port=self.s.add_insecure_port('127.0.0.1:0');assert port
        self.address='127.0.0.1:'+str(port);self.s.start();self.channels=[]
    def connect(self,dispatch_hook=lambda:None):
        channel=grpc.insecure_channel(self.address,options=[('grpc.enable_retries',0),('grpc.enable_http_proxy',0)])
        self.channels.append(channel)
        guarded=grpc.intercept_channel(channel,DispatchGuard(dispatch_hook))
        return Wire(FirestoreClient(transport=FirestoreGrpcTransport(channel=guarded)))
    def close(self):
        for c in self.channels:c.close()
        self.s.stop(0).wait()
    def _db(self):return DB if self.db is None else self.db
    def _prefix(self):return PREFIX if self.prefix is None else self.prefix
    def set(self,k,v):
        self.seq+=1; d=Document(name=self._prefix()+k,fields={'v': Value(string_value=json.dumps(v,sort_keys=True))});d.update_time=Timestamp(seconds=self.seq);self.docs[d.name]=d
    def begin(self,r,ctx):
        with self.lock:
            self.n+=1; key=str(self.n).encode()
            self.tx[key]=(self.docs.copy(),set())
            return BeginTransactionResponse(transaction=key)
    def rollback(self,r,ctx):
        with self.lock:self.tx.pop(r.transaction,None)
        return Empty()
    def get(self,r,ctx):
        with self.lock:
            if r._pb.WhichOneof('consistency_selector')=='transaction' and not r.transaction:
                ctx.abort(grpc.StatusCode.INVALID_ARGUMENT,'Invalid transaction.')
            docs=self.docs
            if r.transaction:
                if r.transaction not in self.tx:ctx.abort(grpc.StatusCode.ABORTED,'unknown')
                docs,seen=self.tx[r.transaction];seen.add(r.name)
            if r.name not in docs:ctx.abort(grpc.StatusCode.NOT_FOUND,'absent')
            return docs[r.name]
    def list_docs(self,r,ctx):
        with self.lock:
            base=r.parent.rstrip('/')+'/'+r.collection_id+'/'
            items=[d for k,d in sorted(self.docs.items()) if k.startswith(base) and '/' not in k[len(base):]]
            return ListDocumentsResponse(documents=items)
    def commit(self,r,ctx):
        with self.lock:
            pref=self._prefix()
            self.calls.append(tuple(w.update.name[len(pref):] for w in r.writes))
            if r.transaction:
                if r.transaction not in self.tx:ctx.abort(grpc.StatusCode.ABORTED,'unknown')
                docs,seen=self.tx.pop(r.transaction)
                self.bound.append({k[len(pref):] for k in seen})
                if any(docs.get(k) is not self.docs.get(k) for k in seen):
                    ctx.abort(grpc.StatusCode.ABORTED,'stale snapshot')
            fault,self.fault=self.fault,None
            if fault=='before':ctx.abort(grpc.StatusCode.UNAVAILABLE,'injected')
            if r.database!=self._db() or not r.writes or len(set(self.calls[-1]))!=len(r.writes):
                ctx.abort(grpc.StatusCode.INVALID_ARGUMENT,'shape')
            for w in r.writes:
                old=self.docs.get(w.update.name);p=w.current_document
                kind=Precondition.pb(p).WhichOneof('condition_type')
                ok=(kind=='exists' and not p.exists and old is None) or (
                    kind=='update_time' and old is not None and old.update_time==p.update_time)
                if not ok:ctx.abort(grpc.StatusCode.FAILED_PRECONDITION,'changed')
            self.seq+=1
            for w in r.writes:
                d=w.update;d.update_time=Timestamp(seconds=self.seq);self.docs[d.name]=d
            if callable(fault):fault()
            if fault=='lost':ctx.abort(grpc.StatusCode.UNAVAILABLE,'after apply')
            if fault=='timeout':ctx.abort(grpc.StatusCode.DEADLINE_EXCEEDED,'after apply')
            return CommitResponse(commit_time=Timestamp(seconds=self.seq))

class Wire:
    def __init__(self,client):self.client=client;self.token=b""
    def read(self,k):
        req={'name':PREFIX+k}
        if self.token:req['transaction']=self.token
        try:d=self.client.get_document(request=req,retry=None,timeout=2)
        except exc.NotFound:return None,None
        return json.loads(d.fields['v'].string_value),d.update_time
    def once(self,changes,now,cutoff):
        writes=[Write(update=doc(k,v),current_document=Precondition(update_time=t)
                  if t is not None else Precondition(exists=False)) for k,(v,t) in changes.items()]
        request=CommitRequest(database=DB,writes=writes,transaction=self.token)
        remaining=cutoff-now()
        if remaining<=2:return 'CUTOFF'
        scope=admission.set((now,cutoff))
        try:self.client.commit(request=request,retry=None,timeout=min(2,remaining-2))
        except DispatchCutoff:return 'CUTOFF' 
        except (exc.Aborted,exc.FailedPrecondition,exc.AlreadyExists):return 'CONFLICT'
        except exc.GoogleAPICallError:return 'UNCERTAIN'
        finally:admission.reset(scope)
        return 'ACK'

class Tx(Wire):
    """Single-use explicit SDK transaction. No rollback on ambiguous submission."""
    def __enter__(self):
        self.token=self.client.begin_transaction(request={'database':DB},retry=None,timeout=2).transaction
        if not self.token:raise RuntimeError('unconfirmed transaction')
        return self
    def __exit__(self,*args):
        if self.token:
            self.client.rollback(request={'database':DB,'transaction':self.token},retry=None,timeout=2)
        self.token=b''
    def once(self,*args):
        if not self.token:raise RuntimeError('closed transaction')
        status=super().once(*args)
        if status!='CUTOFF':self.token=b''
        return status
