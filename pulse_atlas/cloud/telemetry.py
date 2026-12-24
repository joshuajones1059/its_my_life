"""Sanitized Linux peak-RSS process telemetry for F08 measurement.
Emits only an ephemeral random process ID, allowlisted operation/outcome labels,
elapsed milliseconds, and peak RSS KiB. Never logs IDs, tokens, notes, or CSV data.
"""
from __future__ import annotations
import json,logging,re,secrets,sys,time

try:
    import resource as _resource
except ImportError:  # Windows has no POSIX resource module
    _resource=None

OPS=frozenset({
    'startup',
    'refresh_current',
    'refresh_import',
    'refresh_changed',
    'refresh_unchanged',
    'refresh_rejected',
    'day_render',
    'pin_write',
    'pin_delete',
})
OUTCOMES=frozenset({
    'ok',
    'error',
    'conflict',
    'accepted',
    'unchanged',
    'rejected',
    'current',
    'authorized',
    'denied',
    'unverified',
    'blocked',
})

def peak_rss_kib()->int|None:
    if _resource is None:
        return None
    raw=int(_resource.getrusage(_resource.RUSAGE_SELF).ru_maxrss)
    return raw//1024 if sys.platform=='darwin' else raw

def elapsed_ms(start_mono:float)->int:
    return max(0,int((time.monotonic()-start_mono)*1000))

def _logger()->logging.Logger:
    log=logging.getLogger('pulse_atlas.cloud.rss')
    if not log.handlers:
        handler=logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter('%(message)s'))
        log.addHandler(handler)
    log.setLevel(logging.WARNING)
    log.propagate=False
    return log

class RssRecorder:
    def __init__(self,*,proc_id:str|None=None,sink=None,rss_fn=peak_rss_kib):
        pid=secrets.token_hex(8) if proc_id is None else proc_id
        if type(pid) is not str or not re.fullmatch('[a-f0-9]{16}',pid):
            raise ValueError('invalid process telemetry id')
        self.proc_id=pid
        self.rss_fn=rss_fn
        self._sink=sink
    def record(self,op:str,*,duration_ms:int=0,outcome:str='ok')->dict:
        if op not in OPS:
            raise ValueError('unsupported telemetry op')
        if outcome not in OUTCOMES:
            raise ValueError('unsupported telemetry outcome')
        if type(duration_ms) is not int or duration_ms<0:
            raise ValueError('invalid telemetry duration')
        rss=self.rss_fn()
        if rss is not None and (type(rss) is not int or rss<0):
            raise ValueError('invalid telemetry rss')
        entry={
            'event':'pulse_rss',
            'proc':self.proc_id,
            'op':op,
            'outcome':outcome,
            'ms':duration_ms,
            'peak_rss_kib':rss,
        }
        if self._sink is not None:
            self._sink(entry)
        else:
            _logger().warning(json.dumps(entry,sort_keys=True,separators=(',',':')))
        return entry
