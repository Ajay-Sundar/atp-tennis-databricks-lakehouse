from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window

INT_COLS = [
    "draw_size", "match_num", "winner_id", "winner_seed", "winner_ht",
    "loser_id", "loser_seed", "loser_ht", "best_of", "minutes",
    "w_ace", "w_df", "w_svpt", "w_1stIn", "w_1stWon", "w_2ndWon", "w_SvGms", "w_bpSaved", "w_bpFaced",
    "l_ace", "l_df", "l_svpt", "l_1stIn", "l_1stWon", "l_2ndWon", "l_SvGms", "l_bpSaved", "l_bpFaced",
    "winner_rank", "winner_rank_points", "loser_rank", "loser_rank_points",
]
DOUBLE_COLS = ["winner_age", "loser_age"]


@dp.materialized_view(name="silver_matches", comment="Cleaned, typed ATP tour matches (Davis Cup removed)")
@dp.expect_or_fail("has_match_key", "tourney_id IS NOT NULL AND match_num IS NOT NULL")      # can't identify the match → stop
@dp.expect_or_drop("has_both_players", "winner_id IS NOT NULL AND loser_id IS NOT NULL")    # useless without players → drop
@dp.expect_or_drop("has_date", "tourney_date IS NOT NULL")                                  # can't place it in time → drop
@dp.expect("known_surface", "surface IN ('Hard', 'Clay', 'Grass', 'Carpet')")               # unusual surface → warn
@dp.expect("positive_minutes", "minutes IS NULL OR minutes > 0")                            # 0 or negative length → warn
@dp.expect("stats_for_completed", "match_status != 'completed' OR w_svpt IS NOT NULL")      # finished match missing stats → warn
def silver_matches():
    df = spark.read.table("bronze_matches")                                       # read from bronze in this pipeline

    for c in INT_COLS:
        df = df.withColumn(c, F.col(c).try_cast("int"))                           # text → int
    for c in DOUBLE_COLS:
        df = df.withColumn(c, F.col(c).try_cast("double"))                        # text → decimal

    return (
        df
        .withColumn("tourney_date", F.to_date(F.col("tourney_date"), "yyyyMMdd"))  # 20240115 → date
        .withColumn("winner_name", F.regexp_replace(F.trim(F.col("winner_name")), r"\s+", " "))
        .withColumn("loser_name", F.regexp_replace(F.trim(F.col("loser_name")), r"\s+", " "))
        .withColumn("score", F.trim(F.col("score")))
        .withColumn(
            "match_status",
            F.when(F.col("score").isin("W/O", "Walkover"), "walkover")
             .when(F.col("score").contains("RET"), "retired")
             .when(F.col("score").contains("DEF"), "default")
             .otherwise("completed")
        )
             .filter(F.col("tourney_level") != "D")                                    # drop Davis Cup
            .withColumn(                                                              # number each version of a match, newest = 1
                "_version_rank",
                F.row_number().over(
                    Window.partitionBy("tourney_id", "match_num").orderBy(F.col("_ingested_at").desc())
                ),
            )
            .filter(F.col("_version_rank") == 1)                                      # keep only the newest version
            .drop("_version_rank", "_ingested_at", "_rescued_data")                   # helpers not needed past here
    )


@dp.materialized_view(name="silver_players", comment="Cleaned ATP player profiles")
def silver_players():
    return (
        spark.read.table("bronze_players")
        .withColumn("player_id", F.col("player_id").try_cast("int"))
        .withColumn("height_cm", F.col("height").try_cast("int"))
        .withColumn("dob", F.try_to_timestamp(F.col("dob"), F.lit("yyyyMMdd")).cast("date"))
        .withColumn(
            "player_name",
            F.regexp_replace(F.trim(F.concat_ws(" ", F.col("name_first"), F.col("name_last"))), r"\s+", " ")
        )
        .withColumnRenamed("ioc", "country")
        .drop("height", "_ingested_at", "_rescued_data")
    )