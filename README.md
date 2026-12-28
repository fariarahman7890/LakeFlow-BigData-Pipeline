# LakeFlow — B2B batch data pipeline

Independent data engineering portfolio project with reproducible synthetic event generation, quality gates, quarantined records and monthly business KPIs. It uses no employer data.

```mermaid
flowchart LR
 A[Seeded event CSV] --> B[Schema and quality checks]
 B --> C[Deduplication]
 B --> D[Quarantine]
 C --> E[Partitioned silver]
 E --> F[Monthly gold KPIs]
 F --> G[Reconciliation manifest]
```

## Quick start (Python 3.11+)

```bash
python -m app --rows 10000
python -m unittest discover -s tests -v
```

Outputs: `output/events.csv`, `output/local/monthly_kpis.csv`, rejected rows and JSON reconciliation manifest. Monetary values use integer cents. The generator inserts bad unit counts intentionally.

## Optional Spark path

Requires Java 17 and a compatible PySpark environment:

```bash
pip install -r requirements-spark.txt
python -m app --rows 10000 --engine spark --output output/spark
TEST_SPARK=1 python -m unittest discover -s tests -v
```

Spark writes month-partitioned Parquet silver and gold tables plus invalid and duplicate records. The local backend preserves the first valid event; Spark orders conflicting duplicate IDs by business fields (generated input has unique IDs). Spark parity test is opt-in. The local engine has been tested; Spark/HDFS/Hive deployment is not validated here. The optional script demonstrates distributed transformations, not an actual cluster benchmark.

See [provenance](docs/PROVENANCE.md).

## Attribution

Portfolio owner: Subrina Rahman Faria. Newly developed with AI assistance; see the provenance note for the distinction from original internship work.
