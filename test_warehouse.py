"""Exercise the same analytical query against a local SQL engine."""
import csv
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from app.pipeline import generate, run_local

ROOT = Path(__file__).resolve().parent


def stage(source, target):
    with source.open(newline="") as src, target.open("w", newline="") as dst:
        rows = csv.reader(src)
        next(rows)
        writer = csv.writer(dst, delimiter="\t",lineterminator="\n")
        for number, row in enumerate(rows,1):
            writer.writerow([number,*row])


class Warehouse(unittest.TestCase):
    def test_reconciliation(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            source = generate(root/"events.csv",10000)
            with source.open() as f:
                duplicate = f.readlines()[2]
            with source.open("a") as f:
                f.write(duplicate)
            manifest = run_local(source,root/"out")
            self.assertEqual(manifest["duplicates"],1)
            stage(source,root/"staged.tsv")
            db = sqlite3.connect(":memory:")
            self.addCleanup(db.close)
            db.execute("""CREATE TABLE staged_events(source_row INTEGER,event_id TEXT,
                event_day TEXT,customer_id TEXT,region TEXT,product TEXT,
                units INTEGER,unit_price_cents INTEGER)""")
            with (root/"staged.tsv").open() as f:
                db.executemany("INSERT INTO staged_events VALUES(?,?,?,?,?,?,?,?)",
                               csv.reader(f,delimiter="\t"))
            actual = db.execute((ROOT/"monthly.sql").read_text()).fetchall()
            with (root/"out/monthly_kpis.csv").open() as f:
                expected = list(csv.reader(f))[1:]
            self.assertEqual([list(map(str,row)) for row in actual],expected)


if __name__ == "__main__":
    folder = Path("output")
    stage(generate(folder/"events.csv"),folder/"staged.tsv")
