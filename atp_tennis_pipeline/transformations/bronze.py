from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAW = "/Volumes/workspace/tennis/raw_files"   # landing zone for raw CSVs


@dp.table(name="bronze_matches", comment="Raw ATP matches, loaded incrementally with Auto Loader")
def bronze_matches():
    return (
        spark.readStream.format("cloudFiles")                     # Auto Loader
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW}/matches/")                                  # watch the matches folder
        .withColumn("_source_file", F.col("_metadata.file_path"))  # lineage: which file
        .withColumn("_ingested_at", F.current_timestamp())         # lineage: when loaded
    )


@dp.table(name="bronze_players", comment="Raw ATP player profiles, loaded with Auto Loader")
def bronze_players():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW}/players/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )