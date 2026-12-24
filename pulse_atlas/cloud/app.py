"""Private synthetic service. No production export, admin route or local login fallback."""
from contextlib import asynccontextmanager
from datetime import datetime,date,timezone,timedelta
from pathlib import Path
import hashlib,hmac,re,threading,time
from urllib.parse import urlsplit
from fastapi import FastAPI,Request,HTTPException
from fastapi.responses import FileResponse,JSONResponse,RedirectResponse
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel,ConfigDict,Field
from pulse_atlas.engine import LOCAL,day_model,matched
from .contract import effective
from .coordinator import decode_revision
from .pins import Pins,Mutation,anchor
from .providers import Stop,Ambiguous
from .telemetry import elapsed_ms

UTC=timezone.utc
SECURITY={
    'Cache-Control':'no-store, private, max-age=0',
    'Pragma':'no-cache',
    'X-Content-Type-Options':'nosniff',
    'Referrer-Policy':'no-referrer',
    'X-Frame-Options':'DENY',
    'Content-Security-Policy':"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    'Strict-Transport-Security':'max-age=31536000',
}
class DayBody(BaseModel):
    model_config=ConfigDict(extra='forbid')
    day:date|None=None
    meter:str|None=Field(default=None,max_length=24)
class PinBody(BaseModel):
    model_config=ConfigDict(extra='forbid',strict=True)
    meter:str=Field(min_length=24,max_length=24)
    utc:str=Field(max_length=32)
    tag:str=Field(max_length=40)
    text:str=Field(max_length=500)
    expected:int=Field(ge=0,lt=2**53-1)
    operation:str=Field(min_length=32,max_length=32)
    epoch:str=Field(min_length=32,max_length=32)

def create_app(coordinator,verifier,*,origin,web_root,telemetry=None):
    co=coordinator;clock=co.clock;store=co.store;pins=Pins(store)
    rec=co.telemetry if telemetry is None else telemetry
    def emit(op,started,outcome):
        if rec is not None:rec.record(op,duration_ms=elapsed_ms(started),outcome=outcome)
    u=urlsplit(origin)
    if u.scheme!='https' or not u.hostname or not u.hostname.endswith('.run.app') or u.path or u.netloc!=u.hostname or u.query or u.fragment:raise Stop('exact HTTPS origin required')
    if verifier.clock is not clock:raise Stop('identity clock mismatch')
    web_root=Path(web_root).resolve()
    if not (web_root/'index.html').is_file() or not (web_root/'assets').is_dir():raise Stop('web build absent')
    operation_lock=threading.Lock()
    csrf=hmac.new(co.key,('pulse-csrf-v1:'+clock.permit.run+':'+store.epoch+':'+verifier.subject).encode(),hashlib.sha256).hexdigest()
    app=FastAPI(title='Pulse Atlas synthetic feasibility',docs_url=None,redoc_url=None,openapi_url=None)
    def secure(res):
        for k,v in SECURITY.items():res.headers[k]=v
        return res
    def err(status):return secure(JSONResponse({'detail':'Request blocked' if status!=503 else 'Temporarily unavailable'},status_code=status))
    def verify(req):
        if req.headers.getlist('host')!=[u.netloc]:raise Stop('host mismatch')
        values=req.headers.getlist('x-goog-iap-jwt-assertion')
        if len(values)!=1:raise Stop('IAP required')
        return verifier.verify(values[0])
    class BoundaryMiddleware:
        def __init__(self,inner):self.inner=inner
        async def __call__(self,scope,receive,send):
            if scope['type']!='http':
                await self.inner(scope,receive,send);return
            req=Request(scope,receive=receive)
            try:req.state.cutoff=await run_in_threadpool(verify,req)
            except Stop:
                await err(401)(scope,receive,send);return
            if req.method not in ('GET','HEAD','POST','PUT','DELETE'):
                await err(405)(scope,receive,send);return
            if req.method in ('POST','PUT','DELETE'):
                if req.headers.getlist('origin')!=[origin] or req.headers.getlist('x-pulse-csrf')!=[csrf]:
                    await err(403)(scope,receive,send);return
            body_endpoint=((req.method=='POST' and req.url.path=='/api/private/day')
                           or (req.method in ('PUT','DELETE') and req.url.path=='/api/private/pin'))
            max_bytes=8192 if body_endpoint else 0
            if req.headers.getlist('transfer-encoding'):
                await err(413)(scope,receive,send);return
            lengths=req.headers.getlist('content-length')
            if len(lengths)>1:
                await err(400)(scope,receive,send);return
            declared=None
            if len(lengths)==1:
                raw_len=lengths[0].strip()
                if not re.fullmatch(r'[0-9]+',raw_len):
                    await err(400)(scope,receive,send);return
                digits=raw_len.lstrip('0') or '0'
                if len(digits)>4:
                    await err(413)(scope,receive,send);return
                if len(raw_len)>16:
                    await err(400)(scope,receive,send);return
                declared=int(digits)
                if declared>8192:
                    await err(413)(scope,receive,send);return
                if declared>max_bytes:
                    await err(400)(scope,receive,send);return
            if req.method in ('POST','PUT','DELETE') and req.url.path in ('/api/private/pin','/api/private/day'):
                cts=req.headers.getlist('content-type')
                if len(cts)!=1 or cts[0].split(';',1)[0].strip().lower()!='application/json':
                    await err(415)(scope,receive,send);return
            body=bytearray()
            while True:
                event=await receive()
                if event['type']=='http.disconnect':
                    await err(400)(scope,receive,send);return
                if event['type']=='http.request':
                    chunk=event.get('body',b'')
                    if type(chunk) is not bytes:
                        await err(400)(scope,receive,send);return
                    if len(body)+len(chunk)>8192:
                        await err(413)(scope,receive,send);return
                    if max_bytes==0 and chunk:
                        await err(400)(scope,receive,send);return
                    body.extend(chunk)
                    if not event.get('more_body',False):break
            if declared is not None and len(body)!=declared:
                await err(400)(scope,receive,send);return
            replayed=False
            async def replay():
                nonlocal replayed
                if not replayed:
                    replayed=True
                    return {'type':'http.request','body':bytes(body),'more_body':False}
                return await receive()
            # One bounded provider operation per instance; no shared token/session races.
            locked=req.url.path in ('/api/private/day','/api/private/pin','/api/private/refresh')
            if locked and not operation_lock.acquire(blocking=False):
                await err(503)(scope,receive,send);return
            messages=[]
            async def capture_send(message):messages.append(message)
            try:
                await self.inner(scope,replay,capture_send)
                clock.remaining(scope['state']['cutoff'])
            except Exception:
                await err(503)(scope,receive,send);return
            finally:
                if locked:operation_lock.release()
            sec_lower={k.lower().encode():v.encode() for k,v in SECURITY.items()}
            for msg in messages:
                if msg['type']=='http.response.start':
                    headers=[(k,v) for k,v in msg.get('headers',[]) if k.lower() not in sec_lower]
                    headers.extend(sec_lower.items())
                    msg={**msg,'headers':headers}
                await send(msg)
    app.add_middleware(BoundaryMiddleware)
    @app.exception_handler(Stop)
    async def stop(req,exc):return err(503)
    # Do not reflect validation inputs (which might contain notes).
    from fastapi.exceptions import RequestValidationError
    @app.exception_handler(RequestValidationError)
    async def invalid(req,exc):return err(400)
    def cutoff(req):return min(req.state.cutoff,clock.permit.expires)
    def snapshot(req):
        end=cutoff(req);s=co.read(end)
        if not effective(s.control,clock.now()) or s.current is None:raise Stop('no authorized snapshot')
        end=min(end,s.control.lease)
        co.current(s,end)
        rev=decode_revision(co.objects.read(s.current.name,s.current.generation,end),s.current,co.meters)
        co.current(s,end)
        return s,rev,end
    def response(req,s,end,body):
        # Serialize first then recheck the same authoritative state and cutoff.
        body['authority_epoch']=store.epoch
        body['valid_for_ms']=max(0,(end-clock.now()-3)*1000)
        if body['valid_for_ms']<=0:raise Stop('response cutoff')
        out=JSONResponse(body)
        req.state.cutoff=end
        co.current(s,end);clock.remaining(end)
        return out
    @app.get('/api/private/session')
    def session(req:Request):return {'csrf':csrf,'mode':'cloud-synthetic'}
    @app.post('/api/private/logout')
    def logout(req:Request):return {'ok':True,'iap_session_ended':False}
    @app.post('/api/private/refresh')
    def refresh(req:Request):
        started=time.monotonic()
        end=cutoff(req);s=co.read(end)
        # Only start a new bounded 40-second observation if the incoming IAP assertion still has time.
        if effective(s.control,clock.now()) and s.current and s.control.lease-clock.now()>180:
            emit('refresh_current',started,'current');return {'status':'CURRENT'}
        if end-clock.now()<45:raise Stop('identity window too short')
        # Coordinator's run deadline remains finite. Incoming IAP guard bounds this call as well.
        with clock.bounded(end):result=co.refresh()
        clock.remaining(end)
        if result not in ('ACCEPTED','UNCHANGED_CONTENT','AUTHORIZED','CONTENT_REJECTED'):raise Stop('source unavailable')
        return {'status':'CHECKED'}
    @app.post('/api/private/day')
    def day(req:Request,p:DayBody):
        started=time.monotonic()
        try:
            day,meter=p.day,p.meter
            s,rev,end=snapshot(req)
            meters=sorted(rev.meters)
            meter=meter or meters[0]
            if meter not in meters:raise HTTPException(404,'Unknown meter')
            now=datetime.fromtimestamp(clock.now(),UTC);latest=now.astimezone(LOCAL).date()
            hist=rev.meters[meter];day=day or latest
            if not hist.oldest<=day<=latest:raise HTTPException(400,'Day outside available range')
            model=day_model(rev,meter,day,now)
            model['comparison']=matched(model['slots'],day_model(rev,meter,day-timedelta(days=7),now)['slots'])
            rows=pins.read_day(s,meter,day.isoformat(),end)
            model['pins']=[dict(utc=k,**v['value']) for k,v in sorted(rows.items()) if v['value'] is not None]
            model['pin_generations']={k:v['generation'] for k,v in rows.items()}
            model['oldest']=hist.oldest.isoformat();model['latest']=latest.isoformat()
            model['meters']=[{'id':m,'label':f'Meter {i+1}','oldest':rev.meters[m].oldest.isoformat()} for i,m in enumerate(meters)]
            model['source_collected_at']=hist.latest_collected.isoformat()
            model['source_age_seconds']=max(0,int((now-hist.latest_collected).total_seconds()))
            model['source_modified']=rev.imported_at.isoformat()
            rejected=s.control.content_status not in ('ACCEPTED','METADATA_ONLY')
            model['refresh_error']='New content not accepted; authorized prior snapshot retained.' if rejected else None
            model['stale']=rejected or model['source_age_seconds']>15*3600
            model['historical_count']=sum(x['quality']=='ami_historical_15min' for x in model['slots'])
            model['provisional_count']=sum(x['quality']=='near_real_time_unverified' for x in model['slots'])
            out=response(req,s,end,model)
            emit('day_render',started,'ok')
            return out
        except BaseException:
            emit('day_render',started,'error');raise
    def write(req,p,remove):
        started=time.monotonic();op='pin_delete' if remove else 'pin_write'
        try:
            s,rev,end=snapshot(req)
            m=Mutation(**p.model_dump(),remove=remove)
            t=anchor(m.utc);now=datetime.fromtimestamp(clock.now(),UTC)
            eligible=m.meter in rev.meters and rev.meters[m.meter].oldest<=t.astimezone(LOCAL).date() and t+timedelta(minutes=15)<=now
            result=pins.mutate(s,m,end,eligible=eligible)
            if result['outcome']!='APPLIED':
                emit(op,started,'conflict');raise HTTPException(409,'Pin changed; reload before editing')
            out=response(req,s,end,result)
            emit(op,started,'ok')
            return out
        except HTTPException:raise
        except BaseException:
            emit(op,started,'error');raise
    @app.put('/api/private/pin')
    def pin(req:Request,p:PinBody):return write(req,p,False)
    @app.delete('/api/private/pin')
    def remove(req:Request,p:PinBody):return write(req,p,True)
    @app.get('/')
    def root():return RedirectResponse('/cloud-private')
    @app.get('/cloud-private')
    def page():return FileResponse(web_root/'index.html')
    @app.get('/assets/{name}')
    def asset(name:str):
        if not re.fullmatch(r'[A-Za-z0-9_.-]{1,150}',name):raise HTTPException(404)
        p=web_root/'assets'/name
        if p.is_symlink() or not p.is_file():raise HTTPException(404)
        return FileResponse(p)
    return app
