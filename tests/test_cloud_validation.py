import unittest
from pulse_atlas.cloud.validation import *
from datetime import datetime
from pulse_atlas.cloud.migration import opaque
KEY=b'aa'*16;NOW=datetime.fromisoformat('2026-12-21T12:00:00+00:00')
M={opaque(KEY,'a','b')}
def export(energy='0.023',quality='ami_historical_15min',collected='2026-12-21T11:00:00+00:00',end='2026-12-21T10:15:00+00:00'):
 return (','.join(FIELDS)+'\n'+f'a,b,2026-12-21T10:00:00+00:00,{end},{energy},{collected},{quality}\n').encode()
class Strict(unittest.TestCase):
 def test_reject_energy(self):
  for val in ('-0','NaN','Infinity','1e-400','-1'):
   with self.assertRaises(ExportError):verified_revision(export(val),KEY,NOW,M)
 def test_reject_provenance_future(self):
  for raw in (export(quality='unknown'),export(collected='2026-12-21T12:03:00+00:00')):
   with self.assertRaises(ExportError):verified_revision(raw,KEY,NOW,M)
 def test_history(self):
  prev=verified_revision(export(),KEY,NOW,M)
  self.assertEqual(verified_revision(export(),KEY,NOW,M,prev).digest,prev.digest)
  with self.assertRaises(ExportError):verified_revision(export('0.031'),KEY,NOW,M,prev)
 def test_provisional(self):
  q='near_real_time_unverified'
  prev=verified_revision(export(quality=q),KEY,NOW,M)
  self.assertNotEqual(verified_revision(export('0.031',q,'2026-12-21T11:01:00+00:00'),KEY,NOW,M,prev).digest,prev.digest)
  for raw in (export('0.031',q),export('0.031')):
   with self.assertRaises(ExportError):verified_revision(raw,KEY,NOW,M,prev)
 def test_meter_and_empty(self):
  with self.assertRaises(ExportError):verified_revision(export(),KEY,NOW,set())
  with self.assertRaises(ExportError):verified_revision((','.join(FIELDS)+'\n').encode(),KEY,NOW,M)
