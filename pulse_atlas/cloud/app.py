"""Private synthetic service. No production export, admin route or local login fallback."""
from contextlib import asynccontextmanager
from datetime import datetime,date,timezone,timedelta
from pathlib import Path
import hashlib,hmac,re,threading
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

def create_app(coordinator,verifier,*,origin,web_root):
    co=coordinator;clock=co.clock;store=co.store;pins=Pins(store)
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
    @app.middleware('http')
    async def boundary(req,call_next):
        try:req.state.cutoff=await run_in_threadpool(verify,req)
        except Stop:return err(401)
        if req.method not in ('GET','HEAD','POST','PUT','DELETE'):return err(405)
        if req.method in ('POST','PUT','DELETE'):
            if req.headers.getlist('origin')!=[origin] or req.headers.getlist('x-pulse-csrf')!=[csrf]:return err(403)
            # Disallow chunked/unbounded request bodies. Only the explicit small JSON mutation needs a body.
            length=req.headers.get('content-length','0')
            if not re.fullmatch(r'[0-9]{1,5}',length) or int(length)>8192 or req.headers.get('transfer-encoding'):return err(413)
            if req.url.path in ('/api/private/pin','/api/private/day') and req.headers.get('content-type','').split(';')[0]!='application/json':return err(415)
        # One bounded provider operation per instance; no shared token/session races.
        locked=req.url.path in ('/api/private/day','/api/private/pin','/api/private/refresh')
        if locked and not operation_lock.acquire(blocking=False):return err(503)
        try:
            res=await call_next(req)
            clock.remaining(req.state.cutoff)
        except Exception:return err(503)
        finally:
            if locked:operation_lock.release()
        return secure(res)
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
        end=cutoff(req);s=co.read(end)
        # Only start a new bounded 40-second observation if the incoming IAP assertion still has time.
        if effective(s.control,clock.now()) and s.current and s.control.lease-clock.now()>180:return {'status':'CURRENT'}
        if end-clock.now()<45:raise Stop('identity window too short')
        # Coordinator's run deadline remains finite. Incoming IAP guard bounds this call as well.
        with clock.bounded(end):result=co.refresh()
        clock.remaining(end)
        if result not in ('ACCEPTED','UNCHANGED_CONTENT','AUTHORIZED','CONTENT_REJECTED'):raise Stop('source unavailable')
        return {'status':'CHECKED'}
    @app.post('/api/private/day')
    def day(req:Request,p:DayBody):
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
        return response(req,s,end,model)
    def write(req,p,remove):
        s,rev,end=snapshot(req)
        m=Mutation(**p.model_dump(),remove=remove)
        t=anchor(m.utc);now=datetime.fromtimestamp(clock.now(),UTC)
        eligible=m.meter in rev.meters and rev.meters[m.meter].oldest<=t.astimezone(LOCAL).date() and t+timedelta(minutes=15)<=now
        result=pins.mutate(s,m,end,eligible=eligible)
        if result['outcome']!='APPLIED':raise HTTPException(409,'Pin changed; reload before editing')
        return response(req,s,end,result)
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
