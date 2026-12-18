from pyspark import pipelines as dp
from pyspark.sql.functions import col

SOURCE_PATH = "/Volumes/transportation/goodcabs/data_store/city"


@dp.materialized_view(
    name="transportation.bronze.city",
    comment="City Raw Data Processing",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def city_bronze():
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .option("mode", "PERMISSIVE")
        .option("mergeSchema", "true")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .load(SOURCE_PATH)
    )

    # Deterministic per-file timestamp (source file modification time) instead of
    # current_timestamp(), which is non-deterministic and forces a full recompute
    # of this materialized view on every refresh.
    df = (
        df.withColumn("file_name", col("_metadata.file_path"))
        .withColumn("ingest_datetime", col("_metadata.file_modification_time"))
    )

    return df
