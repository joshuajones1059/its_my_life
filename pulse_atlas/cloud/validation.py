"""Synthetic strict cloud acceptance adapter; preserves existing dashboard engine."""
import csv,io,math

from datetime import timedelta
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from pulse_atlas.engine import load_export,aware,FIELDS,ExportError,Q
from .contract import MAX_BYTES
from .migration import opaque

ROW_CAP=60000
KNOWN={'ami_historical_15min','near_real_time_unverified'}

def verified_revision(raw,key,now,approved_meters,prior=None):
    # Caller must independently anchor first baseline (not just parse).
    if type(raw)!=bytes or not 0<len(raw)<=MAX_BYTES:raise ExportError('bounded source')
    identities={};n=0
    try:
        reader=csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline=''),strict=True)
        if tuple(reader.fieldnames or ())!=FIELDS:raise ValueError('header')
        for row in reader:
            n+=1
            if n>ROW_CAP or None in row or any(v is None for v in row.values()):raise ValueError('rows')
            account,service=[row[k].strip() for k in FIELDS[:2]]
            m=opaque(key,account,service)
            if m not in approved_meters:raise ValueError('unknown meter')
            old=identities.setdefault(m,(account,service))
            if old!=(account,service):raise ValueError('identity collision')
            a,b,c=map(aware,(row['start_time'],row['end_time'],row['collected_at_utc']))
            if b-a!=Q or b>now+timedelta(minutes=2) or c>now+timedelta(minutes=2):raise ValueError('future or invalid interval')
            d=Decimal(row['kwh']);f=float(d)
            if not d.is_finite() or d.is_signed() or not math.isfinite(f) or (d!=0 and f==0):raise ValueError('energy')
            if row['data_type'] not in KNOWN:raise ValueError('provenance')
    except (ValueError,InvalidOperation,UnicodeError,csv.Error,OverflowError):
        raise ExportError('strict CSV rejected') from None
    if n==0:raise ExportError('empty')
    rev=load_export(raw,key,now)
    if prior is not None:
        for ident,old in prior.readings.items():
            new=rev.readings.get(ident)
            if new is None:raise ExportError('removed history')
            if old==new:continue
            if old.quality!='near_real_time_unverified' or new.quality!=old.quality or new.collected<=old.collected:
                raise ExportError('history transition denied')
    return rev
