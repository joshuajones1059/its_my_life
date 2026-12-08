"""Offline Pulse Atlas discovery slice. No collector/network access."""
import csv, hashlib, hmac, io
from collections.abc import Mapping
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, date, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
from statistics import median
from types import MappingProxyType
from zoneinfo import ZoneInfo

UTC=timezone.utc
LOCAL=ZoneInfo("America/New_York")
Q=timedelta(minutes=15)
FIELDS=("account_number","service_point_number","start_time","end_time","kwh","collected_at_utc","data_type")
CHAPTERS=("Overnight","Morning","Afternoon","Evening")

class ExportError(ValueError): pass

def aware(s):
    d=datetime.fromisoformat(s)
    if d.utcoffset() is None: raise ValueError("offset required")
    return d.astimezone(UTC)

def slots(day):
    start=datetime.combine(day,time.min,LOCAL).astimezone(UTC)
    end=datetime.combine(day+timedelta(days=1),time.min,LOCAL).astimezone(UTC)
    return [start+i*Q for i in range((end-start)//Q)]

def chapter(t):
    h=t.astimezone(LOCAL).hour
    return 0 if h<6 else 1 if h<12 else 2 if h<17 else 3

@dataclass(frozen=True)
class Reading:
    kwh: Decimal
    quality: str
    collected: datetime

@dataclass(frozen=True)
class MeterHistory:
    oldest: date
    latest_collected: datetime

@dataclass(frozen=True)
class Revision:
    digest: str
    imported_at: datetime
    readings: Mapping[tuple[str, datetime], Reading]
    meters: Mapping[str, MeterHistory]

def load_export(raw, secret, imported_at):
    if imported_at.utcoffset() is None: raise ValueError("offset required")
    if not secret: raise ValueError("meter key required")
    rows={}
    first_intervals: dict[str, datetime] = {}
    latest_collections: dict[str, datetime] = {}
    try:
        reader=csv.DictReader(io.StringIO(raw.decode("utf-8-sig"),newline=""),strict=True)
        header=reader.fieldnames or []
        if len(set(header))!=len(header) or not set(FIELDS)<=set(header): raise ExportError("Invalid export headers")
        for row in reader:
            try:
                if None in row or any(v is None for v in row.values()): raise ValueError()
                ids=[row[k].strip() for k in FIELDS[:2]]
                if not all(ids): raise ValueError()
                meter=hmac.new(secret,repr(tuple(ids)).encode(),hashlib.sha256).hexdigest()[:24]
                start,end,collected=map(aware,(row["start_time"],row["end_time"],row["collected_at_utc"]))
                if start.minute%15 or start.second or start.microsecond or end-start!=Q: raise ValueError()
                val=Decimal(row["kwh"])
                if not val.is_finite() or val<0 or not isfinite(float(val)): raise ValueError()
                quality=row["data_type"].strip()
                if not quality: raise ValueError()
                key=(meter,start)
                if key in rows: raise ValueError()
                rows[key]=Reading(abs(val) if val==0 else val,quality,collected)
                first_intervals[meter] = min(start, first_intervals.get(meter, start))
                latest_collections[meter] = max(collected, latest_collections.get(meter, collected))
            except (ValueError,InvalidOperation,OverflowError):
                raise ExportError(f"Invalid or duplicate interval at CSV line {reader.line_num}") from None
    except (UnicodeError,csv.Error):
        raise ExportError("Unreadable CSV export") from None
    meters = {
        meter: MeterHistory(start.astimezone(LOCAL).date(), latest_collections[meter])
        for meter, start in first_intervals.items()
    }
    return Revision(hashlib.sha256(raw).hexdigest(), imported_at, MappingProxyType(rows), MappingProxyType(meters))

class Snapshot:
    def __init__(self): self.current=None; self.error=None
    def refresh(self,raw,secret,now):
        try: self.current=load_export(raw,secret,now); self.error=None
        except ExportError as e: self.error=str(e)
        return self.current

def stats(items):
    values=[r for r in items if r["kwh"] is not None]
    total=sum((Decimal(r["kwh"]) for r in values),Decimal(0))
    peak=max(values,key=lambda r: Decimal(r["kwh"]),default=None)
    missing=sum(r["state"]=="MISSING" for r in items)
    upcoming=sum(r["state"]=="UPCOMING" for r in items)
    return dict(expected=len(items),elapsed=len(items)-upcoming,recorded=len(values),missing=missing,upcoming=upcoming,
        zero=sum(r["state"]=="TRUE_ZERO" for r in items),positive=sum(r["state"]=="VALID" for r in items),
        kwh=str(total) if values else None,peak_kw=peak["kw"] if peak else None,peak_utc=peak["utc"] if peak else None)

def day_model(rev,meter,day,now,*,known_dst_gaps=frozenset()):
    if now.utcoffset() is None: raise ValueError("offset required")
    if day>now.astimezone(LOCAL).date(): raise ValueError("future day")
    items=[]
    # Per-calendar-date median, then median across dates. Positive historical AMI only:
    # conservative candidate policy, not a verification claim about historical zero.
    reference=defaultdict(lambda:defaultdict(list))
    for (m,t),r in rev.readings.items():
        l=t.astimezone(LOCAL)
        if m==meter and day-timedelta(days=35)<=l.date()<day and r.kwh>0 and r.quality=="ami_historical_15min":
            reference[(l.hour,l.minute)][l.date()].append(r.kwh)
    for t in slots(day):
        l=t.astimezone(LOCAL); r=rev.readings.get((meter,t)); eligible=t+Q<=now
        if not eligible: r=None
        state="UPCOMING" if not eligible else "MISSING" if r is None else "TRUE_ZERO" if r.kwh==0 else "VALID"
        ref=[median(v) for v in reference[(l.hour,l.minute)].values()]
        items.append(dict(utc=t.isoformat(),end_utc=(t+Q).isoformat(),local=l.isoformat(),label=l.strftime("%H:%M %Z"),chapter=chapter(t),state=state,
            quality=r.quality if r else None,known_dst_gap=t in known_dst_gaps and state=="MISSING",kwh=str(r.kwh) if r else None,kw=str(r.kwh*4) if r else None,
            baseline=str(median(ref)) if ref else None,baseline_n=len(ref),baseline_spread=str(max(ref)-min(ref)) if len(ref)>1 else None))
    return dict(date=day.isoformat(),meter=meter,revision=rev.digest,as_of=rev.imported_at.isoformat(),stats=stats(items),slots=items,
        chapters=[dict(name=name,index=i,**stats([r for r in items if r["chapter"]==i])) for i,name in enumerate(CHAPTERS)])

def matched(left,right):
    def keyed(items):
        return {(datetime.fromisoformat(r["utc"]).astimezone(LOCAL).hour,datetime.fromisoformat(r["utc"]).astimezone(LOCAL).minute,datetime.fromisoformat(r["utc"]).astimezone(LOCAL).fold):r for r in items}
    a,b=keyed(left),keyed(right)
    eligible={k for k in a.keys() & b.keys() if a[k]["state"]!="UPCOMING" and b[k]["state"]!="UPCOMING"}
    common={k for k in eligible if a[k]["kwh"] is not None and b[k]["kwh"] is not None}
    x=sum((Decimal(a[k]["kwh"]) for k in common),Decimal(0)); y=sum((Decimal(b[k]["kwh"]) for k in common),Decimal(0))
    return dict(count=len(common),denominator=len(eligible),current=str(x) if common else None,prior=str(y) if common else None,percent=str((x-y)*100/y) if common and y else None)
