"""Real Google API adapters. No provisioning, credential discovery or network on import."""
from dataclasses import dataclass,field
from contextvars import ContextVar
from contextlib import contextmanager
from datetime import datetime,timezone
from urllib.parse import quote
import json,re,time
import requests
from .contract import Meta,MAX_BYTES
UTC=timezone.utc
SCOPE='https://www.googleapis.com/auth/drive.readonly'
CACHE_CAP=16*1024*1024
JSON_CAP=64*1024

class Stop(RuntimeError):pass
class ApiError(Stop):
    def __init__(self,status,reasons=(),structured=False):
        super().__init__('provider response rejected')
        self.status=status;self.reasons=reasons;self.structured=structured
class Ambiguous(Stop):pass

def segment(value):
    if not isinstance(value,str) or not value or len(value)>512:raise Stop('invalid resource name')
    return quote(value,safe='')

def utc(value):
    if not isinstance(value,str) or not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z',value):raise Stop('invalid UTC')
    try:return datetime.fromisoformat(value[:-1]+'+00:00')
    except ValueError:raise Stop('invalid UTC') from None

def timestamp_us(value):
    # Preserve all provider fractional digits in the exact integer comparison.
    stamp=utc(value);sec=int(stamp.replace(microsecond=0).timestamp())
    fraction=value.partition('.')[2].removesuffix('Z') if '.' in value else ''
    return sec*1_000_000_000+int(fraction.ljust(9,'0') or '0')

def number(value,*,zero=False):
    if not isinstance(value,str) or not re.fullmatch(r'0|[1-9][0-9]{0,18}',value):raise Stop('invalid integer')
    n=int(value)
    if n>=2**63 or (not zero and n==0):raise Stop('invalid integer')
    return n

def json_object(raw):
    def pairs(items):
        out={}
        for k,v in items:
            if k in out:raise Stop('duplicate JSON field')
            out[k]=v
        return out
    try:
        obj=json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda _: (_ for _ in ()).throw(Stop('invalid JSON')))
    except (ValueError,UnicodeError,RecursionError):raise Stop('invalid JSON') from None
    if not isinstance(obj,dict):raise Stop('invalid JSON shape')
    return obj

@dataclass(frozen=True)
class Permit:
    project:str
    run:str
    expires:int
    def __post_init__(self):
        if not re.fullmatch(r'[a-z][a-z0-9-]{4,29}',self.project) or not re.fullmatch(r'pulse-feas-[a-f0-9]{16}',self.run) or type(self.expires)!=int:raise Stop('invalid permit')

class Clock:
    """Conservative wall/monotonic cross-check, scoped to one run."""
    def __init__(self,permit,wall=time.time,mono=time.monotonic):
        self.permit=permit;self.wall=wall;self.mono=mono;self.w0=wall();self.m0=mono();self.limit=ContextVar("request_cutoff",default=permit.expires)
        if not 0<permit.expires-self.w0<=3600:raise Stop('invalid time window')
    def now(self):
        wall=self.wall();elapsed=self.mono()-self.m0
        if elapsed<0 or abs((wall-self.w0)-elapsed)>1:raise Stop('uncertain clock')
        return int(wall)
    def remaining(self,cutoff):
        now=self.now();r=min(cutoff,self.permit.expires,self.limit.get())-max(self.wall(),self.w0+self.mono()-self.m0)
        if r<=2 or now>=self.permit.expires:raise Stop('deadline')
        return min(r-2,10)

    @contextmanager
    def bounded(self,cutoff):
        token=self.limit.set(min(cutoff,self.limit.get()))
        try:yield
        finally:self.limit.reset(token)

@dataclass(frozen=True)
class Token:
    value:str=field(repr=False)
    expires:int
    def valid(self,clock):
        if not isinstance(self.value,str) or not re.fullmatch(r'[!-~]{1,8192}',self.value) or type(self.expires)!=int or self.expires-clock.now()<=5:
            raise Stop('token unavailable')
        return self.value

class Http:
    """No redirects, no retries, fixed provider hosts, bounded body. No raw provider errors."""
    hosts={'www.googleapis.com','iamcredentials.googleapis.com','storage.googleapis.com'}
    def __init__(self,clock,session=None):
        self.clock=clock
        self.session=session or requests.Session()
        if session is None:
            self.session.trust_env=False
            self.session.mount('https://',requests.adapters.HTTPAdapter(max_retries=0))
    def call(self,method,host,path,token,cutoff,*,params=None,body=None,ctype=None,cap=JSON_CAP,allowed=(200,)):
        if host not in self.hosts or not path.startswith('/') or path.startswith('//') or '?' in path or '#' in path:
            raise Stop('endpoint refused')
        timeout=self.clock.remaining(cutoff)
        headers={'Authorization':'Bearer '+token.valid(self.clock),'Accept-Encoding':'identity'}
        if ctype:headers['Content-Type']=ctype
        try:
            with self.session.request(method,'https://'+host+path,headers=headers,params=params,data=body,
                                     allow_redirects=False,stream=True,timeout=(timeout,timeout)) as r:
                if r.headers.get('Content-Encoding','identity').lower()!='identity':
                    raise Stop('encoded response refused')
                bound=cap if r.status_code in allowed else JSON_CAP
                buf=bytearray()
                for chunk in r.iter_content(chunk_size=65536):
                    self.clock.remaining(cutoff)
                    if len(buf)+len(chunk)>bound:raise Stop('body limit')
                    buf.extend(chunk)
                self.clock.remaining(cutoff)
                if r.status_code not in allowed:
                    reasons=[];structured=False
                    try:
                        e=json_object(bytes(buf))['error']
                        details=e.get('errors',[])
                        if type(e.get('code')) is int and e['code']==r.status_code and isinstance(details,list) and all(isinstance(x,dict) and isinstance(x.get('reason'),str) for x in details):
                            reasons=[x['reason'] for x in details];structured=True
                    except (Stop,KeyError,AttributeError,TypeError):pass
                    raise ApiError(r.status_code,tuple(reasons),structured)
                return bytes(buf)
        except requests.RequestException:
            raise Ambiguous('transport uncertain') from None

class Reader:
    """One exact ID; keyless same-account mint limited to drive.readonly, no writer API."""
    def __init__(self,http,reader_email,file_id,runtime_token):
        if not re.fullmatch(r'[a-z][a-z0-9-]{4,29}@'+re.escape(http.clock.permit.project)+r'\.iam\.gserviceaccount\.com',reader_email):
            raise Stop('reader outside exact project')
        if not re.fullmatch(r'[A-Za-z0-9_-]{10,200}',file_id):raise Stop('invalid file ID')
        self.http=http;self.reader=reader_email;self.file=file_id;self.runtime=runtime_token;self.token=None
        self.path='/drive/v3/files/'+segment(file_id)
    def mint(self,cutoff):
        start=self.http.clock.now()
        data=json_object(self.http.call('POST','iamcredentials.googleapis.com',
            '/v1/projects/-/serviceAccounts/'+segment(self.reader)+':generateAccessToken',self.runtime(),cutoff,
            body=json.dumps({'scope':[SCOPE],'lifetime':'120s'}).encode(),ctype='application/json'))
        end=int(utc(data.get('expireTime')).timestamp())
        token=Token(data.get('accessToken'),end)
        if end>start+125:raise Stop('unexpected token lifetime')
        token.valid(self.http.clock);self.token=token
    def metadata(self,cutoff):
        d=json_object(self.http.call('GET','www.googleapis.com',self.path,self.token,cutoff,
                       params={'fields':'id,version,size,modifiedTime,mimeType,trashed,capabilities(canDownload),sha256Checksum,md5Checksum','supportsAllDrives':'true'}))
        # Retain trustworthy exact-ID version even for other invalid metadata.
        try:size=number(d.get('size'))
        except Stop:size=None
        try:modified=timestamp_us(d.get('modifiedTime'))
        except Stop:modified=None
        cap=d.get('capabilities')
        return Meta(d.get('id'),d.get('version'),size,modified,d.get('mimeType'),d.get('trashed'),
                    cap.get('canDownload') if isinstance(cap,dict) else None,d.get('sha256Checksum'),d.get('md5Checksum'))
    def media(self,cutoff):
        return self.http.call('GET','www.googleapis.com',self.path,self.token,cutoff,params={'alt':'media','supportsAllDrives':'true'},cap=MAX_BYTES)

class Objects:
    """Existing dedicated bucket only. Create-only media, exact generation reads/deletes."""
    def __init__(self,http,bucket,runtime_token):
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]{2,61}[a-z0-9]',bucket):raise Stop('invalid bucket')
        self.http=http;self.bucket=bucket;self.prefix=http.clock.permit.run+'/';self.runtime=runtime_token
        self.path='/storage/v1/b/'+segment(bucket)+'/o'
    def name(self,name):
        if not isinstance(name,str) or not re.fullmatch(re.escape(self.prefix)+r'[a-f0-9]{32}/[1-9][0-9]{0,18}',name):raise Stop('object outside run')
        return segment(name)
    def metadata(self,name,cutoff,generation=None):
        query={'fields':'name,generation,size,contentType'}
        if generation is not None:query['generation']=str(generation)
        d=json_object(self.http.call('GET','storage.googleapis.com',self.path+'/'+self.name(name),self.runtime(),cutoff,params=query))
        g=number(d.get('generation'));size=number(d.get('size'))
        if d.get('name')!=name or generation is not None and g!=generation or size>CACHE_CAP or d.get('contentType')!='application/json':raise Stop('object mismatch')
        return g,size
    def create(self,name,body,cutoff):
        self.name(name)
        if not 0<len(body)<=CACHE_CAP:raise Stop('cache size')
        d=json_object(self.http.call('POST','storage.googleapis.com','/upload'+self.path,self.runtime(),cutoff,
                params={'uploadType':'media','name':name,'ifGenerationMatch':'0','fields':'name,generation,size,contentType'},
                body=body,ctype='application/json'))
        if d.get('name')!=name or number(d.get('size'))!=len(body) or d.get('contentType')!='application/json':raise Stop('create response mismatch')
        return number(d.get('generation'))
    def read(self,name,generation,cutoff):
        if type(generation) is not int or generation<=0:raise Stop('generation required')
        g,size=self.metadata(name,cutoff,generation)
        data=self.http.call('GET','storage.googleapis.com',self.path+'/'+self.name(name),self.runtime(),cutoff,
            params={'alt':'media','generation':str(g),'ifGenerationMatch':str(g)},cap=CACHE_CAP)
        if len(data)!=size:raise Stop('object length mismatch')
        return data
    def delete(self,name,generation,cutoff):
        if type(generation) is not int or generation<=0:raise Stop('generation required')
        self.http.call('DELETE','storage.googleapis.com',self.path+'/'+self.name(name),self.runtime(),cutoff,
                       params={'generation':str(generation),'ifGenerationMatch':str(generation)},allowed=(204,))
    def list_page(self,epoch,cutoff,page_token=None):
        prefix=self.prefix+epoch+'/'
        if not re.fullmatch(re.escape(self.prefix)+r'[a-f0-9]{32}/',prefix):raise Stop('epoch invalid')
        query={'prefix':prefix,'maxResults':'16','fields':'items(name,generation),nextPageToken'}
        if page_token:
            if type(page_token) is not str or len(page_token)>4096:raise Stop('page token invalid')
            query['pageToken']=page_token
        result=json_object(self.http.call('GET','storage.googleapis.com',self.path,self.runtime(),cutoff,params=query))
        items=result.get('items',[])
        if not isinstance(items,list) or len(items)>16:raise Stop('list bound')
        out=[]
        for item in items:
            if not isinstance(item,dict):raise Stop('list shape')
            name=item.get('name');self.name(name)
            if not name.startswith(prefix):raise Stop('wrong epoch')
            out.append((name,number(item.get('generation'))))
        if len(out)!=len(set(out)):raise Stop('duplicate page')
        return out,result.get('nextPageToken')
