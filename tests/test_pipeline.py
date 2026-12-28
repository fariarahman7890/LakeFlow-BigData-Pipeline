import csv
import tempfile
import unittest
from pathlib import Path
from app.pipeline import generate,run_local
class PipelineTests(unittest.TestCase):
    def test_quality_and_reconciliation(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d); source=generate(p/"events.csv",500)
            with source.open("a") as f: f.write("E00000001,2026-01-01,C0001,North,Cloud,2,100"+chr(10))
            m=run_local(source,p/"out")
            self.assertEqual(m["input_rows"],501)
            self.assertEqual(m["invalid"],6)
            self.assertEqual(m["duplicates"],1)
            self.assertEqual(m["accepted"],494)
            with (p/"out/monthly_kpis.csv").open() as f:
                rows=list(csv.DictReader(f))
            self.assertEqual(sum(int(x["events"]) for x in rows),m["accepted"])
            self.assertEqual(sum(int(x["revenue_cents"]) for x in rows),m["revenue_cents"])
    def test_seed(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d); a=generate(p/"a.csv",12); b=generate(p/"b.csv",12)
            self.assertEqual(a.read_bytes(),b.read_bytes())
