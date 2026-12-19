from pyspark import pipelines as dp
from pyspark.sql import functions as F

STAT_COLS = [
    "w_ace", "w_df", "w_svpt", "w_1stIn", "w_1stWon", "w_2ndWon", "w_SvGms", "w_bpSaved", "w_bpFaced",
    "l_ace", "l_df", "l_svpt", "l_1stIn", "l_1stWon", "l_2ndWon", "l_SvGms", "l_bpSaved", "l_bpFaced",
]


@dp.materialized_view(name="gold_dim_player", comment="Players who played at least one tour match")
def gold_dim_player():
    matches = spark.read.table("silver_matches")
    played_ids = (
        matches.select(F.col("winner_id").alias("player_id"))
        .union(matches.select(F.col("loser_id").alias("player_id")))
        .distinct()
    )
    return (
        spark.read.table("silver_players")
        .join(played_ids, on="player_id", how="inner")                 # only players who played
        .withColumn(
            "hand",
            F.when(F.col("hand") == "R", "Right")
             .when(F.col("hand") == "L", "Left")
             .otherwise("Unknown")
        )
        .select("player_id", "player_name", "hand", "dob", "country", "height_cm")
    )


@dp.materialized_view(name="gold_dim_tournament", comment="One row per tournament edition")
def gold_dim_tournament():
    return (
        spark.read.table("silver_matches")
        .select("tourney_id", "tourney_name", "surface", "tourney_level", "draw_size", "tourney_date")
        .distinct()
        .replace({"Us Open": "US Open", "Rio De Janeiro": "Rio de Janeiro"}, subset=["tourney_name"])
        .withColumn(
            "level_name",
            F.when(F.col("tourney_level") == "G", "Grand Slam")
             .when(F.col("tourney_level") == "M", "Masters 1000")
             .when(F.col("tourney_level") == "F", "Tour Finals")
             .when(F.col("tourney_level") == "O", "Olympics")
             .when(F.col("tourney_level") == "A", "ATP 250/500")
             .otherwise(F.col("tourney_level"))
        )
        .withColumn("year", F.year(F.col("tourney_date")))
    )


@dp.materialized_view(name="gold_dim_date", comment="Calendar: one row per day")
def gold_dim_date():
    bounds = spark.read.table("silver_matches").agg(
        F.year(F.min("tourney_date")).alias("first_year"),
        F.year(F.max("tourney_date")).alias("last_year"),
    )
    return (
        bounds.select(
            F.explode(
                F.sequence(
                    F.make_date(F.col("first_year"), F.lit(1), F.lit(1)),
                    F.make_date(F.col("last_year"), F.lit(12), F.lit(31)),
                )
            ).alias("date")
        )
        .withColumn("date_key", F.date_format(F.col("date"), "yyyyMMdd").cast("int"))
        .withColumn("year", F.year(F.col("date")))
        .withColumn("quarter", F.quarter(F.col("date")))
        .withColumn("month", F.month(F.col("date")))
        .withColumn("month_name", F.date_format(F.col("date"), "MMMM"))
        .withColumn("day_name", F.date_format(F.col("date"), "EEEE"))
        .withColumn("is_weekend", F.dayofweek(F.col("date")).isin(1, 7))
    )


@dp.materialized_view(name="gold_fact_match", comment="One row per match: keys to dimensions + match measures")
def gold_fact_match():
    return (
        spark.read.table("silver_matches")
        .withColumn("match_key", F.concat_ws("_", F.col("tourney_id"), F.col("match_num")))
        .withColumn("date_key", F.date_format(F.col("tourney_date"), "yyyyMMdd").cast("int"))
        .withColumn(
            "is_upset",
            F.when(F.col("winner_rank").isNull() | F.col("loser_rank").isNull(), None)
             .otherwise(F.col("winner_rank") > F.col("loser_rank"))
        )
        .select(
            "match_key", "tourney_id", "date_key", "winner_id", "loser_id", "is_upset",
            "round", "best_of", "score", "match_status", "minutes",
            "winner_seed", "loser_seed", "winner_entry", "loser_entry",
            "winner_rank", "loser_rank", "winner_rank_points", "loser_rank_points",
            "winner_age", "loser_age",
            *STAT_COLS,
        )
    )