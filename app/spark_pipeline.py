"""Optional PySpark backend for the generated CSV schema."""
from pathlib import Path
import json
def run_spark(source, output):
    from pyspark.sql import SparkSession, functions as F, Window
    from pyspark.sql.types import StringType, LongType, StructType, StructField
    spark=SparkSession.builder.appName("LakeFlow").config("spark.sql.ansi.enabled","false").getOrCreate()
    schema=StructType([StructField(n,StringType(),True) for n in ["event_id","day","customer_id","region","product"]]+[StructField(n,LongType(),True) for n in ["units","unit_price_cents"]])
    try:
        raw=spark.read.option("header",True).schema(schema).csv(str(source))
        classified=raw.withColumn("parsed_day",F.to_date("day"))
        valid=F.col("event_id").isNotNull() & (F.length("event_id")>0) & F.col("customer_id").isNotNull() & (F.length("customer_id")>0) & F.col("parsed_day").isNotNull() & F.col("region").isin("North","South","East","West") & F.col("product").isin("Cloud","Analytics","Support") & (F.col("units")>0) & (F.col("unit_price_cents")>0)
        valid=F.coalesce(valid,F.lit(False))
        good=classified.filter(valid)
        # Choose a deterministic representative for duplicate IDs.
        order=Window.partitionBy("event_id").orderBy("day","customer_id","region","product","units","unit_price_cents")
        ranked=good.withColumn("rank",F.row_number().over(order))
        unique=ranked.filter("rank=1").withColumn("month",F.date_format("parsed_day","yyyy-MM")).withColumn("revenue_cents",F.col("units")*F.col("unit_price_cents"))
        root=Path(output); root.mkdir(parents=True,exist_ok=True)
        unique.write.mode("overwrite").partitionBy("month").parquet(str(root/"silver"))
        agg=unique.groupBy("month","region","product").agg(F.count("*").alias("events"),F.sum("units").alias("units"),F.sum("revenue_cents").alias("revenue_cents"))
        agg.write.mode("overwrite").partitionBy("month").parquet(str(root/"gold"))
        classified.filter(~valid).write.mode("overwrite").parquet(str(root/"invalid"))
        ranked.filter("rank>1").write.mode("overwrite").parquet(str(root/"duplicates"))
        manifest={"input_rows":raw.count(),"accepted":unique.count(),"invalid":classified.filter(~valid).count(),"duplicates":ranked.filter("rank>1").count(),"kpi_groups":agg.count(),"revenue_cents":unique.agg(F.sum("revenue_cents")).first()[0] or 0}
        (root/"manifest.json").write_text(json.dumps(manifest,indent=2)+chr(10))
        return manifest
    finally:
        spark.stop()
