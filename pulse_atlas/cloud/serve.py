"""Explicit, single-instance Cloud Run synthetic service factory, no admin API."""
from pathlib import Path
from contextlib import asynccontextmanager,ExitStack
import os,re
from .runtime import open_runtime
from .providers import Permit,Stop
from .iap import IAP,Keys
from .app import create_app

def factory():
    # Reject accidental invocation without an explicitly designated synthetic run.
    if os.environ.get('PULSE_FEASIBILITY_MODE')!='synthetic-only':raise Stop('synthetic permit required')
    def val(k):
        v=os.environ.get('PULSE_'+k)
        if not v:raise Stop('configuration incomplete')
        return v
    permit=Permit(val('PROJECT'),val('RUN'),int(val('EXPIRES_UTC')))
    number=val('PROJECT_NUMBER');region=val('REGION');service=os.environ.get('K_SERVICE','')
    if service!=permit.run or not re.fullmatch('[a-z0-9-]{3,32}',region):raise Stop('service identity mismatch')
    audience=f'/projects/{number}/locations/{region}/services/{service}'
    if audience!=val('IAP_AUDIENCE'):raise Stop('audience configuration mismatch')
    key_path=Path('/var/run/secrets/pulse-meter/key')
    # Mounted one-run synthetic key, never an environment variable or command argument.
    with key_path.open('rb') as f:raw=f.read(65)
    if not re.fullmatch(rb'[a-f0-9]{64}',raw):raise Stop('invalid key mount')
    key=bytes.fromhex(raw.decode('ascii'))
    stack=ExitStack()
    try:
        co=stack.enter_context(open_runtime(permit=permit,database=val('DATABASE'),bucket=val('BUCKET'),epoch=val('EPOCH'),
            source_generation=val('SOURCE_GENERATION'),file_id=val('FILE_ID'),reader_email=val('READER_EMAIL'),
            runtime_email=val('RUNTIME_EMAIL'),key=key,expected_key_hash=val('KEY_SHA256'),baseline_digest=val('BASELINE_SHA256'),
            meters=set(val('METERS').split(',')),project_number=number))
        keys=Keys();stack.callback(keys.close)
        origin=val('ORIGIN')
        verifier=IAP(co.clock,audience=audience,subject=val('OWNER_SUBJECT'),email=val('OWNER_EMAIL'),keys=keys)
        app=create_app(co,verifier,origin=origin,web_root=Path(__file__).resolve().parents[2]/'dist')
        @asynccontextmanager
        async def lifespan(app):
            try:yield
            finally:stack.close()
        app.router.lifespan_context=lifespan
        return app
    except BaseException:
        stack.close();raise
