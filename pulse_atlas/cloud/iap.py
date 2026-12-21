"""Exact signed IAP header verification; no unsigned identity or local-password fallback."""
import base64,binascii,re,time
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.hazmat.primitives.asymmetric import ec,utils
from cryptography.exceptions import InvalidSignature
import requests
from .providers import Stop,json_object

ISS='https://cloud.google.com/iap'
KEYS='https://www.gstatic.com/iap/verify/public_key'
def b64(s):
    if not re.fullmatch('[A-Za-z0-9_-]+',s):raise Stop('assertion encoding')
    try:return base64.urlsafe_b64decode(s+'='*((-len(s))%4))
    except (ValueError,binascii.Error):raise Stop('assertion encoding') from None

class Keys:
    def __init__(self):
        self.session=requests.Session();self.session.trust_env=False
        self.session.mount('https://',requests.adapters.HTTPAdapter(max_retries=0))
        self.cached={};self.until=0
    def __call__(self,kid,clock,cutoff):
        if clock.now()<self.until and kid in self.cached:return self.cached[kid]
        try:
            t=clock.remaining(cutoff)
            with self.session.get(KEYS,allow_redirects=False,stream=True,timeout=(t,t),headers={'Accept-Encoding':'identity'}) as r:
                if r.status_code!=200 or r.headers.get('Content-Encoding','identity')!='identity':raise Stop('IAP keys unavailable')
                buf=bytearray()
                for chunk in r.iter_content(8192):
                    clock.remaining(cutoff)
                    if len(buf)+len(chunk)>65536:raise Stop('IAP key size')
                    buf.extend(chunk)
                ks=json_object(bytes(buf))
                if not 0<len(ks)<=32 or any(type(k)is not str or type(v)is not str or len(v)>4096 for k,v in ks.items()):raise Stop('IAP key shape')
                # Conservative bounded cache; unknown key attempts a single fresh fetch.
                self.cached=ks;self.until=clock.now()+60
        except requests.RequestException:raise Stop('IAP keys unavailable') from None
        if kid not in ks:raise Stop('unknown IAP key')
        return ks[kid]
    def close(self):self.session.close()

class IAP:
    def __init__(self,clock,*,audience,subject,email,keys):
        if not re.fullmatch(r'/projects/[0-9]{6,20}/locations/[a-z0-9-]+/services/[a-z][a-z0-9-]{1,62}',audience) or not subject or len(subject)>256 or not email or len(email)>254:raise Stop('IAP configuration')
        self.clock=clock;self.audience=audience;self.subject=subject;self.email=email;self.keys=keys
    def verify(self,raw):
        if type(raw)is not str or len(raw)>16384:raise Stop('IAP assertion required')
        parts=raw.split('.')
        if len(parts)!=3:raise Stop('IAP assertion required')
        h,p,s=parts;head=json_object(b64(h));claims=json_object(b64(p));sig=b64(s)
        kid=head.get('kid');now=self.clock.now()
        if head.get('alg')!='ES256' or type(kid)is not str or not re.fullmatch('[A-Za-z0-9_-]{1,128}',kid) or len(sig)!=64:raise Stop('IAP algorithm')
        iat,exp=claims.get('iat'),claims.get('exp')
        if (type(iat)is not int or type(exp)is not int or not iat<=now<exp or not 0<exp-iat<=600
            or claims.get('iss')!=ISS or claims.get('aud')!=self.audience or claims.get('sub')!=self.subject or claims.get('email')!=self.email):raise Stop('IAP claims')
        cutoff=min(exp,self.clock.permit.expires)
        try:
            pem=self.keys(kid,self.clock,cutoff)
            key=serialization.load_pem_public_key(pem.encode())
            if not isinstance(key,ec.EllipticCurvePublicKey) or not isinstance(key.curve,ec.SECP256R1):raise Stop('IAP key algorithm')
            der=utils.encode_dss_signature(int.from_bytes(sig[:32],'big'),int.from_bytes(sig[32:],'big'))
            key.verify(der,(h+'.'+p).encode('ascii'),ec.ECDSA(hashes.SHA256()))
        except (ValueError,TypeError,InvalidSignature):raise Stop('IAP signature') from None
        self.clock.remaining(cutoff)
        return cutoff
