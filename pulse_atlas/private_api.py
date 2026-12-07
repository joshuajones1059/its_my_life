"""Private single-owner, loopback-only Pulse Atlas application."""
from __future__ import annotations
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
import hmac, os, secrets, sqlite3, threading, time, uuid
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, Field
from .engine import LOCAL, ExportError, aware, load_export, day_model, matched

ROOT=Path(__file__).resolve().parent.parent
class Login(BaseModel):
    password:str=Field(min_length=1,max_length=512)
class Pin(BaseModel):
    meter:str
    utc:str
    tag:str=Field(max_length=40)
    text:str=Field(max_length=500)
TAGS=("Personal note","Cooking","Laundry","Outage (user report)","Other")

class Store:
    def __init__(self, path, secret, pin_db, clock):
        self.path=Path(path);self.secret=secret;self.pin_db=Path(pin_db);self.clock=clock
        self.rev=None;self.mtime=None;self.failure=None;self.lock=threading.RLock()
        self.pin_db.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        if self.pin_db.parent.stat().st_mode & 0o077: raise ValueError("Private pin directory must have mode 0700")
        if self.pin_db.is_symlink(): raise ValueError("Pin database must not be a symlink")
        fd=os.open(self.pin_db,os.O_CREAT|os.O_RDWR,0o600);os.close(fd)
        if self.pin_db.stat().st_mode & 0o077: raise ValueError("Private pin database must have mode 0600")
        with closing(sqlite3.connect(self.pin_db)) as db,db:
            db.execute("CREATE TABLE IF NOT EXISTS pins (meter TEXT,utc TEXT,id TEXT,tag TEXT,text TEXT,created TEXT,edited TEXT,PRIMARY KEY(meter,utc))")
    def refresh(self):
        with self.lock:
            try:
                with self.path.open("rb") as f:
                    st=os.fstat(f.fileno());raw=f.read(32*1024*1024+1)
                if len(raw)>32*1024*1024: raise ExportError("Export exceeds safe size limit")
                import hashlib
                digest=hashlib.sha256(raw).hexdigest()
                if self.rev is None or self.rev.digest!=digest:
                    candidate=load_export(raw,self.secret,self.clock())
                    if not candidate.readings: raise ExportError("Empty export")
                    if any(r.quality not in ("ami_historical_15min","near_real_time_unverified") for r in candidate.readings.values()):
                        raise ExportError("Unknown provenance")
                    self.rev=candidate
                self.mtime=datetime.fromtimestamp(st.st_mtime,UTC);self.failure=None
            except (OSError,ExportError,ValueError):
                self.failure="Export unavailable or invalid; last successful revision retained."
            if self.rev is None: raise HTTPException(503,"No valid export available")
            return self.rev,self.mtime,self.failure
    def pins(self,meter,first,last):
        with closing(sqlite3.connect(self.pin_db)) as db:
            return [dict(zip(("utc","id","tag","text","created","edited"),r)) for r in db.execute("SELECT utc,id,tag,text,created,edited FROM pins WHERE meter=? AND utc>=? AND utc<? ORDER BY utc",(meter,first,last))]
    def save(self,p,remove=False):
        with closing(sqlite3.connect(self.pin_db)) as db,db:
            if remove:
                db.execute("DELETE FROM pins WHERE meter=? AND utc=?",(p.meter,p.utc));return None
            now=self.clock().isoformat()
            db.execute("INSERT INTO pins VALUES(?,?,?,?,?,?,?) ON CONFLICT(meter,utc) DO UPDATE SET tag=excluded.tag,text=excluded.text,edited=excluded.edited",(p.meter,p.utc,str(uuid.uuid4()),p.tag,p.text,now,now))
            return db.execute("SELECT id FROM pins WHERE meter=? AND utc=?",(p.meter,p.utc)).fetchone()[0]

def create_private_app(*,export,pin_db,password,secret,clock=lambda:datetime.now(UTC),web_root=ROOT/"dist",known_dst_gaps=frozenset()):
    if len(password)<20 or len(secret)<32: raise ValueError("Use a strong password and persistent random meter key")
    store=Store(export,secret,pin_db,clock)
    app=FastAPI(title="Pulse Atlas · private development",docs_url=None,redoc_url=None,openapi_url=None)
    app.add_middleware(TrustedHostMiddleware,allowed_hosts=["localhost","127.0.0.1"])
    sessions={};session_lock=threading.Lock();attempts=[]
    def same_origin(req):
        origin=req.headers.get("origin")
        if origin not in (f"http://{req.headers.get('host')}",f"https://{req.headers.get('host')}"):
            raise HTTPException(403,"Same-origin request required")
    def auth(req,write=False):
        token=req.cookies.get("pulse_session","")
        with session_lock:
            record=sessions.get(token)
            if not record or record[0]<time.monotonic():
                sessions.pop(token,None);raise HTTPException(401,"Sign in required")
        if write:
            same_origin(req)
            if not hmac.compare_digest(req.headers.get("x-pulse-csrf",""),record[1]):raise HTTPException(403,"CSRF check failed")
        return token,record[1]
    @app.middleware("http")
    async def headers(req,call_next):
        response=await call_next(req)
        response.headers["Cache-Control"]="no-store"
        response.headers["X-Content-Type-Options"]="nosniff"
        response.headers["Referrer-Policy"]="no-referrer"
        response.headers["X-Frame-Options"]="DENY"
        response.headers["Content-Security-Policy"]="default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        return response
    @app.post("/api/private/login")
    def login(body:Login,req:Request,res:Response):
        same_origin(req)
        now=time.monotonic()
        with session_lock:
            attempts[:]=[t for t in attempts if now-t<60]
            if len(attempts)>=8:raise HTTPException(429,"Try again in a minute")
            if not hmac.compare_digest(body.password.encode(),password.encode()):
                attempts.append(now);raise HTTPException(401,"Invalid password")
            attempts.clear()
            for k,v in list(sessions.items()):
                if v[0]<now:sessions.pop(k)
            if len(sessions)>=16:sessions.pop(next(iter(sessions)))
            token=secrets.token_urlsafe(32);csrf=secrets.token_urlsafe(32)
            sessions[token]=(now+8*3600,csrf)
        res.set_cookie("pulse_session",token,httponly=True,samesite="strict",secure=req.url.scheme=="https",max_age=28800,path="/")
        return {"csrf":csrf}
    @app.get("/api/private/session")
    def session(req:Request):
        _,csrf=auth(req);return {"csrf":csrf}
    @app.post("/api/private/logout")
    def logout(req:Request,res:Response):
        token,_=auth(req,True)
        with session_lock:sessions.pop(token,None)
        res.delete_cookie("pulse_session",path="/");return {"ok":True}
    def selection(rev,meter):
        meters=sorted(rev.meters)
        if meter is None:return meters[0],meters
        if meter not in meters:raise HTTPException(404,"Unknown meter")
        return meter,meters
    @app.get("/api/private/day")
    def get_day(req:Request,day:date|None=None,meter:str|None=None):
        auth(req)
        rev,mtime,failure=store.refresh()
        meter,meters=selection(rev,meter)
        now=clock();latest=now.astimezone(LOCAL).date()
        history = rev.meters[meter]
        oldest = history.oldest
        day=day or latest
        if not oldest<=day<=latest:raise HTTPException(400,"Day outside available range")
        model=day_model(rev,meter,day,now,known_dst_gaps=known_dst_gaps)
        previous=day_model(rev,meter,day-timedelta(days=7),now)
        model["comparison"]=matched(model["slots"],previous["slots"])
        model["pins"]=store.pins(meter,model["slots"][0]["utc"],model["slots"][-1]["end_utc"])
        model["oldest"]=oldest.isoformat();model["latest"]=latest.isoformat()
        model["meters"] = [
            {"id": m, "label": f"Meter {i+1}", "oldest": rev.meters[m].oldest.isoformat()}
            for i, m in enumerate(meters)
        ]
        model["source_collected_at"] = history.latest_collected.isoformat()
        model["source_age_seconds"] = max(0, int((now - history.latest_collected).total_seconds()))
        model["source_modified"]=mtime.isoformat();model["refresh_error"]=failure
        model["stale"]=bool(failure) or model["source_age_seconds"]>15*3600
        model["historical_count"]=sum(s["quality"]=="ami_historical_15min" for s in model["slots"])
        model["provisional_count"]=sum(s["quality"]=="near_real_time_unverified" for s in model["slots"])
        return model
    def validate_pin(p):
        rev,_,_=store.refresh();selection(rev,p.meter)
        try:
            instant=datetime.fromisoformat(p.utc)
            if instant.utcoffset()!=timedelta(0) or instant.isoformat()!=p.utc or instant.minute%15 or instant.second or instant.microsecond:raise ValueError
            if instant+timedelta(minutes=15)>clock():raise ValueError
        except ValueError:raise HTTPException(400,"Invalid elapsed interval anchor") from None
        if instant.astimezone(LOCAL).date()<rev.meters[p.meter].oldest:raise HTTPException(400,"Anchor precedes available history")
        if p.tag not in TAGS:raise HTTPException(400,"Invalid tag")
    @app.put("/api/private/pin")
    def pin(p:Pin,req:Request):
        auth(req,True);validate_pin(p);return {"id":store.save(p)}
    @app.delete("/api/private/pin")
    def remove(p:Pin,req:Request):
        auth(req,True);validate_pin(p);store.save(p,True);return {"ok":True}
    if (web_root/"index.html").is_file():
        @app.get("/")
        def root():return RedirectResponse("/private")
        @app.get("/private")
        def page():return FileResponse(web_root/"index.html")
        app.mount("/assets",StaticFiles(directory=web_root/"assets"),name="assets")
    return app

def factory():
    # No live service is started by importing the module. Launch explicitly on loopback.
    known_dst_gaps = frozenset(aware(value.strip()) for value in os.environ.get("PULSE_KNOWN_DST_GAPS", "").split(",") if value.strip())
    return create_private_app(export=Path(os.environ["PULSE_EXPORT"]),pin_db=Path(os.environ["PULSE_PIN_DB"]),password=os.environ["PULSE_PASSWORD"],secret=bytes.fromhex(os.environ["PULSE_METER_KEY"]),known_dst_gaps=known_dst_gaps)
