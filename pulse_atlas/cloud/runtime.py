"""Concrete keyless Cloud Run runtime construction; explicit call only, no ADC fallback."""
from datetime import datetime,timezone
from contextlib import contextmanager
import re
import requests
from google.auth.credentials import Credentials
from .providers import Permit,Clock,Token,Http,Reader,Objects,Stop,json_object
from .store import Firestore,sdk_client
from .coordinator import Coordinator

class MetadataIdentity:
    ROOT='http://metadata.google.internal/computeMetadata/v1/'
    def __init__(self,clock,expected_email,session=None,expected_project_number=None):
        if not re.fullmatch(r'[a-z][a-z0-9-]{4,29}@'+re.escape(clock.permit.project)+r'\.iam\.gserviceaccount\.com',expected_email):
            raise Stop('runtime identity')
        self.clock=clock;self.email=expected_email;self.session=session or requests.Session();self.cached=None
        if session is None:
            self.session.trust_env=False
            self.session.mount('http://',requests.adapters.HTTPAdapter(max_retries=0))
        self.confirmed=False
        self.expected_project_number=expected_project_number
        if expected_project_number is not None and not re.fullmatch(r"[0-9]{6,20}",expected_project_number):raise Stop("project number")
    def _get(self,path,limit):
        if path not in ('project/project-id','project/numeric-project-id','instance/service-accounts/default/email','instance/service-accounts/default/token'):raise Stop('metadata path')
        cutoff=self.clock.permit.expires;t=self.clock.remaining(cutoff)
        try:
            with self.session.get(self.ROOT+path,headers={'Metadata-Flavor':'Google','Accept-Encoding':'identity'},allow_redirects=False,stream=True,timeout=(t,t)) as r:
                if r.status_code!=200 or r.headers.get('Metadata-Flavor')!='Google' or r.headers.get('Content-Encoding','identity')!='identity':raise Stop('metadata identity unavailable')
                out=bytearray()
                for chunk in r.iter_content(8192):
                    self.clock.remaining(cutoff)
                    if len(out)+len(chunk)>limit:raise Stop('metadata response bound')
                    out.extend(chunk)
                return bytes(out)
        except requests.RequestException:raise Stop('metadata transport unavailable') from None
    def verify(self):
        if self._get('project/project-id',128)!=self.clock.permit.project.encode() or self._get('instance/service-accounts/default/email',512)!=self.email.encode():
            raise Stop('runtime project or identity mismatch')
        if self.expected_project_number is not None and self._get('project/numeric-project-id',32)!=self.expected_project_number.encode():raise Stop('runtime project number mismatch')
        self.confirmed=True
    def token(self):
        if not self.confirmed:raise Stop('runtime identity not confirmed')
        self.clock.remaining(self.clock.permit.expires)
        if self.cached and self.cached.expires-self.clock.now()>60:return self.cached
        start=self.clock.now()
        v=json_object(self._get('instance/service-accounts/default/token',16384))
        duration=v.get('expires_in')
        if type(duration)is not int or not 5<duration<=3600 or type(v.get('token_type')) is not str or v['token_type'].lower()!='bearer':raise Stop('runtime token shape')
        tok=Token(v.get('access_token'),start+duration);tok.valid(self.clock)
        self.cached=tok;return tok
    def close(self):self.session.close()

class RuntimeCredentials(Credentials):
    def __init__(self,identity):
        super().__init__();self.identity=identity
    def refresh(self,request):
        token=self.identity.token();self.token=token.value
        # google-auth expiry property is naive UTC.
        self.expiry=datetime.fromtimestamp(token.expires,timezone.utc).replace(tzinfo=None)

@contextmanager
def open_runtime(*,permit,database,bucket,epoch,source_generation,file_id,reader_email,runtime_email,key,expected_key_hash,baseline_digest,meters,project_number=None,telemetry=None):
    """Explicit invocation after owner approval. No resource creation, no static keys.
    Yields a Coordinator for registered synthetic fixtures, not an HTTP handler."""
    clock=Clock(permit)
    identity=MetadataIdentity(clock,runtime_email,expected_project_number=project_number)
    http=client=None
    try:
        identity.verify()
        if reader_email==runtime_email:raise Stop('reader and runtime must differ')
        http=Http(clock)
        client=sdk_client(RuntimeCredentials(identity))
        store=Firestore(client,clock,database,file_id,epoch,source_generation)
        reader=Reader(http,reader_email,file_id,identity.token)
        objects=Objects(http,bucket,identity.token)
        store.read(permit.expires)
        yield Coordinator(store,reader,objects,key=key,expected_key_hash=expected_key_hash,
                          baseline_digest=baseline_digest,approved_meters=meters,telemetry=telemetry)
    finally:
        try:
            if client:client.transport.close()
        finally:
            if http:http.session.close()
            identity.close()
