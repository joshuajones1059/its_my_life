import unittest,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent/'baseline'))
from pulse_atlas.engine import load_export,FIELDS
from datetime import datetime
from pulse_atlas.cloud.migration import *
class Migration(unittest.TestCase):
    def test_actual_engine_known_answer(self):
        k=b'0123456789abcdef'*4
        rows=(',' .join(FIELDS)+'\n fixture-a , fixture-b ,2026-11-01T05:15:00+00:00,2026-11-01T05:30:00+00:00,0.023,2026-11-01T08:00:00+00:00,ami_historical_15min\n').encode()
        old=load_export(rows,parse_key(k),datetime.fromisoformat('2026-11-03T12:00:00+00:00'))
        self.assertEqual(opaque(parse_key(k),' fixture-a ',' fixture-b '),next(iter(old.meters)))
        self.assertEqual(next(iter(old.meters)),'ec7f4c3004e42e2c2c8c66fc')
        self.assertNotEqual(opaque(parse_key(b'ff'*32),'fixture-a','fixture-b'),next(iter(old.meters)))
    def test_exact_pin_and_key_continuity(self):
        key=b'aa'*32;pin=dict(meter='a'*24,id='fixture-1',utc='2026-11-01T05:15:00+00:00',text='fictional',tag='fixture',created='2026-11-02T00:00:00+00:00',edited='2026-11-02T01:00:00+00:00')
        self.assertTrue(verify_fixture(key,key,[pin],[dict(pin)]))
        self.assertFalse(verify_fixture(key,key,[pin],[dict(pin,id='new')]))
        self.assertFalse(verify_fixture(key,b'bb'*32,[pin],[pin]))
    def test_unknown_inventory_not_empty(self):
        k=b'aa'*32
        for value in (None,[{}],[{'id':'x'}]):
            self.assertFalse(verify_fixture(k,k,value,value))
        self.assertTrue(verify_fixture(k,k,[],[]))
    def test_wrong_key_shape(self):
        for bad in (b'',b'\n'+b'aa'*32,b'gg'*32):
            with self.assertRaises(ValueError):parse_key(bad)
