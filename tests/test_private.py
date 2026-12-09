from datetime import datetime, UTC, date, timedelta
from decimal import Decimal
from pathlib import Path
import csv, io, os
from shutil import copyfile
import pytest
from fastapi.testclient import TestClient
from pulse_atlas.engine import FIELDS, slots, LOCAL
from pulse_atlas.private_api import create_private_app
NOW=datetime.fromisoformat("2026-12-07T17:00:00+00:00")
PASSWORD="fixture-only-long-password"
KEY=b"fixture-only-stable-key-32-bytes!!"
ORIGIN={"Origin":"http://localhost"}
def raw(corrected=False, *, collected=NOW):
    stream=io.StringIO();w=csv.DictWriter(stream,fieldnames=FIELDS);w.writeheader()
    for day in (date(2026,3,8),date(2026,11,1),date(2026,11,29),date(2026,12,6)):
        for i,t in enumerate(slots(day)):
            if day==date(2026,12,6) and i==1 and not corrected:continue
            val=Decimal(".25") if day!=date(2026,12,6) or i!=2 or corrected else Decimal(0)
            w.writerow(dict(zip(FIELDS,("PRIVATE_ACCOUNT","PRIVATE_SERVICE",t.astimezone(LOCAL).isoformat(),(t+timedelta(minutes=15)).astimezone(LOCAL).isoformat(),str(val),collected.isoformat(),"near_real_time_unverified" if day==date(2026,12,6) else "ami_historical_15min"))))
    return stream.getvalue().encode()
@pytest.fixture
def env(tmp_path):
    export=tmp_path/"export.csv";export.write_bytes(raw())
    home=tmp_path/"pins";home.mkdir(mode=0o700);db=home/"pins.sqlite"
    def app():return create_private_app(export=export,pin_db=db,password=PASSWORD,secret=KEY,clock=lambda:NOW,web_root=tmp_path/"web")
    return export,db,app

def signin(c):
    r=c.post("/api/private/login",json={"password":PASSWORD},headers=ORIGIN)
    assert r.status_code==200
    assert "httponly" in r.headers["set-cookie"].lower() and "samesite=strict" in r.headers["set-cookie"].lower()
    return dict(ORIGIN,**{"X-Pulse-CSRF":r.json()["csrf"]})

def test_auth_and_host(env):
    _,_,app=env
    with TestClient(app(),base_url="http://localhost") as c:
        assert c.get("/api/private/day").status_code==401
        assert c.get("/api/private/session").status_code==401
        assert c.post("/api/private/login",json={"password":PASSWORD},headers={"Origin":"http://evil.test"}).status_code==403
        assert c.post("/api/private/login",json={"password":"wrong"},headers=ORIGIN).status_code==401
        h=signin(c);r=c.get("/api/private/day?day=2026-12-06")
        assert r.status_code==200 and r.headers["cache-control"]=="no-store"
        assert "PRIVATE_ACCOUNT" not in r.text and "PRIVATE_SERVICE" not in r.text
        assert c.get("/api/private/day",headers={"Host":"evil.test"}).status_code==400
        assert c.post("/api/private/logout",headers=ORIGIN).status_code==403
        assert c.post("/api/private/logout",headers=h).status_code==200
        assert c.get("/api/private/day").status_code==401

def test_revision_failure_and_dst(env):
    export,_,app=env
    with TestClient(app(),base_url="http://localhost") as c:
        signin(c)
        def d(v):return c.get("/api/private/day?day="+v).json()
        initial=d("2026-12-06")
        assert initial["stats"]["recorded"]==95 and initial["stats"]["zero"]==1 and initial["comparison"]["count"]==95
        assert initial["provisional_count"]==95
        spring = d("2026-03-08")
        assert spring["stats"]["expected"] == spring["stats"]["recorded"] == 92
        assert spring["stats"]["missing"] == 0
        assert not any(slot["local"][11:13] == "02" for slot in spring["slots"])
        fall=d("2026-11-01"); assert fall["stats"]["expected"]==100
        assert [s["label"] for s in fall["slots"] if s["local"][11:16]=="01:00"]==["01:00 EDT","01:00 EST"]
        assert d("2026-12-07")["stats"]["upcoming"]==48
        export.write_bytes(raw(True)); updated=d("2026-12-06")
        assert updated["revision"]!=initial["revision"] and updated["stats"]["recorded"]==96
        assert updated["stats"]["zero"]==0 and updated["slots"][2]["utc"]==initial["slots"][2]["utc"]
        export.write_bytes(b"bad"); stale=d("2026-12-06")
        assert stale["stale"] and stale["refresh_error"] and stale["revision"]==updated["revision"]
        assert stale["stats"]==updated["stats"]

def test_pins_private_persistent(env):
    export,db,app=env
    with TestClient(app(),base_url="http://localhost") as c:
        h=signin(c); d=c.get("/api/private/day?day=2026-12-06").json()
        p={"meter":d["meter"],"utc":d["slots"][2]["utc"],"tag":"Personal note","text":"hello"}
        assert c.put("/api/private/pin",json=p,headers=ORIGIN).status_code==403
        a=c.put("/api/private/pin",json=p,headers=h).json()["id"]
        p["text"]="edited";b=c.put("/api/private/pin",json=p,headers=h).json()["id"];assert a==b
        export.write_bytes(raw(True));assert c.get("/api/private/day?day=2026-12-06").json()["pins"][0]["text"]=="edited"
    assert db.stat().st_mode & 0o077==0
    with TestClient(app(),base_url="http://localhost") as c:
        h=signin(c); d=c.get("/api/private/day?day=2026-12-06").json()
        assert d["pins"][0]["id"]==a
        assert c.request("DELETE","/api/private/pin",json=p,headers=h).status_code==200
        assert c.get("/api/private/day?day=2026-12-06").json()["pins"]==[]


def test_freshness_survives_touch_copy_and_invalid_replacement(env, tmp_path):
    export, db, app = env
    collected = NOW - timedelta(days=3)
    export.write_bytes(raw(collected=collected))
    os.utime(export, (collected.timestamp(), collected.timestamp()))
    with TestClient(app(), base_url="http://localhost") as client:
        signin(client)
        before = client.get("/api/private/day").json()
        assert before["stale"] and before["source_age_seconds"] == 3 * 86400
        os.utime(export, (NOW.timestamp(), NOW.timestamp()))
        touched = client.get("/api/private/day").json()
        assert touched["source_modified"] == NOW.isoformat()
        assert touched["revision"] == before["revision"]
        assert touched["stale"] and touched["source_age_seconds"] == before["source_age_seconds"]
        assert touched["source_collected_at"] == collected.isoformat()

        export.write_bytes(b"bad")
        retained = client.get("/api/private/day").json()
        assert retained["refresh_error"] and retained["stale"]
        assert retained["revision"] == before["revision"]
        assert retained["source_collected_at"] == touched["source_collected_at"]
        assert retained["source_age_seconds"] == touched["source_age_seconds"]

    export.write_bytes(raw(collected=collected))
    copied = tmp_path / "copied.csv"
    copyfile(export, copied)
    copied_app = create_private_app(
        export=copied, pin_db=db, password=PASSWORD, secret=KEY, clock=lambda: NOW,
    )
    with TestClient(copied_app, base_url="http://localhost") as client:
        signin(client)
        same = client.get("/api/private/day").json()
        assert same["revision"] == before["revision"]
        assert same["stale"] and same["source_age_seconds"] == before["source_age_seconds"]
        assert same["source_collected_at"] == collected.isoformat()


def test_freshness_uses_latest_collection_across_selected_meter_history(env):
    export, _, app = env
    older = NOW - timedelta(days=3)
    latest = NOW - timedelta(hours=2)
    rows = list(csv.DictReader(io.StringIO(raw(collected=older).decode())))
    # The newest collection belongs to an old interval and is neither first nor last.
    rows[5]["collected_at_utc"] = latest.isoformat()
    with export.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    with TestClient(app(), base_url="http://localhost") as client:
        signin(client)
        response = client.get("/api/private/day", params={"day": "2026-12-06"})
        assert response.status_code == 200
        model = response.json()
        assert model["source_collected_at"] == latest.isoformat()
        assert model["source_age_seconds"] == 2 * 3600
        assert model["stale"] is False


def test_private_day_and_pin_bounds_follow_selected_meter(env):
    export, _, app = env
    with export.open("a", newline="") as stream:
        csv.writer(stream).writerow((
            "PRIVATE_ACCOUNT", "SHORT_SERVICE", "2026-12-05T00:00:00-05:00",
            "2026-12-05T00:15:00-05:00", "0.75", NOW.isoformat(), "ami_historical_15min",
        ))

    with TestClient(app(), base_url="http://localhost") as client:
        headers = signin(client)
        meters = client.get("/api/private/day").json()["meters"]
        assert sorted(meter["oldest"] for meter in meters) == ["2026-03-08", "2026-12-05"]
        long, short = sorted(meters, key=lambda meter: meter["oldest"])
        def day(value, meter):
            return client.get("/api/private/day", params={"day": value, "meter": meter["id"]})

        assert day("2026-12-04", long).status_code == 200
        before_history = day("2026-12-04", short)
        assert before_history.status_code == 400
        assert before_history.json()["detail"] == "Day outside available range"
        first_day = day("2026-12-05", short)
        assert first_day.status_code == 200
        assert first_day.json()["oldest"] == "2026-12-05"
        assert first_day.json()["stats"]["kwh"] == "0.75"

        pin = {"meter": short["id"], "utc": "2026-12-05T04:45:00+00:00", "tag": "Personal note", "text": "Boundary"}
        for method in ("PUT", "DELETE"):
            rejected = client.request(method, "/api/private/pin", json=pin, headers=headers)
            assert rejected.status_code == 400
            assert rejected.json()["detail"] == "Anchor precedes available history"
