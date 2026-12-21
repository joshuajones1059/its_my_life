"""Only a pure synthetic verification function; never reads local or remote keys."""
from hashlib import sha256
import hmac,re
from datetime import datetime
def parse_key(encoded):
    # Launcher writes 64 lowercase hex chars and factory decodes fromhex.
    if not isinstance(encoded,bytes) or not re.fullmatch(rb'[0-9a-fA-F]{64}',encoded):
        raise ValueError('unsupported key representation; review manually')
    return bytes.fromhex(encoded.decode('ascii'))
def opaque(key,account,service):
    ids=(account.strip(),service.strip())
    if not all(ids):raise ValueError('invalid meter')
    return hmac.new(key,repr(ids).encode(),sha256).hexdigest()[:24]
def verify_fixture(old_key,new_key,old_pins,new_pins):
    if not hmac.compare_digest(parse_key(old_key),parse_key(new_key)):return False
    fields={'meter','id','utc','text','tag','created','edited'}
    def inventory(rows):
        if not isinstance(rows,list):return False
        if any(not isinstance(r,dict) or set(r)!=fields or any(not isinstance(v,str) for v in r.values())
               or not re.fullmatch('[0-9a-f]{24}',r['meter']) or not r['id'] or not r['tag'] for r in rows):return False
        try:
            for r in rows:
                t=datetime.fromisoformat(r['utc'])
                if t.isoformat()!=r['utc'] or t.utcoffset().total_seconds()!=0 or t.minute%15 or t.second or t.microsecond:return False
                if any(datetime.fromisoformat(r[k]).utcoffset() is None for k in ('created','edited')):return False
        except (ValueError,AttributeError):return False
        return len({(r['meter'],r['utc']) for r in rows})==len(rows)==len({r['id'] for r in rows})
    if not inventory(old_pins) or not inventory(new_pins):return False
    # Equality includes pin IDs, original UTC anchors, tags, bodies, and timestamps.
    # No data logging and no permission to publish real pins.
    return old_pins==new_pins
