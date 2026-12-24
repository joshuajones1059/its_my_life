"""Loopback-only test service; injects a signed synthetic assertion in-process.
Never deploy this fixture: it simulates the IAP proxy, not Google authentication.
"""
from pathlib import Path
from test_cloud_app import Browser,URL
from pulse_atlas.cloud.app import create_app

lab=Browser()
lab.setUp()
core=create_app(lab.lab.co,lab.verifier,origin=URL,web_root=Path(__file__).resolve().parents[1]/'dist')

async def app(scope,receive,send):
    if scope['type']=='lifespan':
        try:await core(scope,receive,send)
        finally:lab.doCleanups()
        return
    if scope['type']!='http' or not scope.get('client') or scope['client'][0]!='127.0.0.1':
        raise RuntimeError('loopback fixture only')
    headers=dict(scope['headers'])
    host=headers.get(b'host',b'')
    if not host.startswith(b'127.0.0.1:'):raise RuntimeError('loopback fixture host')
    outbound=[(k,v) for k,v in scope['headers'] if k not in (b'host',b'origin',b'x-goog-iap-jwt-assertion')]
    outbound.extend([(b'host',URL.removeprefix('https://').encode()),(b'x-goog-iap-jwt-assertion',lab.token().encode())])
    if headers.get(b'origin')==b'http://'+host:outbound.append((b'origin',URL.encode()))
    await core({**scope,'headers':outbound},receive,send)
