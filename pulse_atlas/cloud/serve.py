"""Explicit, single-instance Cloud Run synthetic service factory, no admin API."""
from pathlib import Path
from contextlib import asynccontextmanager,ExitStack
import os,re,time
from .runtime import open_runtime
from .providers import Permit,Stop
from .iap import IAP,Keys
from .app import create_app
from .telemetry import RssRecorder,elapsed_ms

def factory():
    started=time.monotonic()
    # Reject accidental invocation without an explicitly designated synthetic run.
    if os.environ.get('PULSE_FEASIBILITY_MODE')!='synthetic-only':raise Stop('synthetic permit required')
    def val(k):
        v=os.environ.get('PULSE_'+k)
        if not v:raise Stop('configuration incomplete')
        return v
    mode=os.environ.get('PULSE_DEPLOYMENT_MODE','standard')
    if mode not in ('standard','recovery'):raise Stop('deployment mode invalid')
    permit=Permit(val('PROJECT'),val('RUN'),int(val('EXPIRES_UTC')))
    number=val('PROJECT_NUMBER');region=val('REGION');service=os.environ.get('K_SERVICE','')
    database=val('DATABASE');epoch=val('EPOCH')
    if not re.fullmatch('[a-z0-9-]{3,32}',region):raise Stop('service identity mismatch')
    if mode=='standard':
        if service!=permit.run or database!=permit.run:raise Stop('service identity mismatch')
        if os.environ.get('PULSE_PRIOR_EPOCH') or os.environ.get('PULSE_PRIOR_SERVICE'):raise Stop('unexpected recovery binding')
    else:
        if not re.fullmatch(r'pulse-feas-[a-f0-9]{16}',service) or service==permit.run or database!=service:raise Stop('recovery service identity mismatch')
        prior_service=val('PRIOR_SERVICE');prior_epoch=val('PRIOR_EPOCH')
        if prior_service!=permit.run or not re.fullmatch('[a-f0-9]{32}',prior_epoch) or prior_epoch==epoch:raise Stop('recovery provenance mismatch')
    audience=f'/projects/{number}/locations/{region}/services/{service}'
    if audience!=val('IAP_AUDIENCE'):raise Stop('audience configuration mismatch')
    key_path=Path('/var/run/secrets/pulse-meter/key')
    # Mounted one-run synthetic key, never an environment variable or command argument.
    with key_path.open('rb') as f:raw=f.read(65)
    if not re.fullmatch(rb'[a-f0-9]{64}',raw):raise Stop('invalid key mount')
    key=bytes.fromhex(raw.decode('ascii'))
    telemetry=RssRecorder()
    stack=ExitStack()
    try:
        co=stack.enter_context(open_runtime(permit=permit,database=database,bucket=val('BUCKET'),epoch=epoch,
            source_generation=val('SOURCE_GENERATION'),file_id=val('FILE_ID'),reader_email=val('READER_EMAIL'),
            runtime_email=val('RUNTIME_EMAIL'),key=key,expected_key_hash=val('KEY_SHA256'),baseline_digest=val('BASELINE_SHA256'),
            meters=set(val('METERS').split(',')),project_number=number,telemetry=telemetry))
        keys=Keys();stack.callback(keys.close)
        origin=val('ORIGIN')
        verifier=IAP(co.clock,audience=audience,subject=val('OWNER_SUBJECT'),email=val('OWNER_EMAIL'),keys=keys)
        app=create_app(co,verifier,origin=origin,web_root=Path(__file__).resolve().parents[2]/'dist',telemetry=telemetry)
        @asynccontextmanager
        async def lifespan(app):
            try:yield
            finally:stack.close()
        app.router.lifespan_context=lifespan
        telemetry.record('startup',duration_ms=elapsed_ms(started),outcome='ok')
        return app
    except BaseException:
        stack.close();raise
