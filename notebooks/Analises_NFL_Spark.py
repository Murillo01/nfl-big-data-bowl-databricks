# Databricks notebook source
# MAGIC %md
# MAGIC # Análises Exploratórias NFL — PySpark
# MAGIC Gera métricas e agregações em PySpark a partir das tabelas padronizadas em `workspace.default` para alimentar a página de visualização do projeto.

# COMMAND ----------

import json
from pyspark.sql import functions as F

players = spark.table("workspace.default.schema_players")
combine = spark.table("workspace.default.schema_combine_results")
career = spark.table("workspace.default.schema_player_career_successes")
games = spark.table("workspace.default.schema_games")
plays = spark.table("workspace.default.schema_player_play")

# COMMAND ----------

# KPIs gerais via Spark
kpis = {
    "total_jogadores": players.count(),
    "total_jogos": games.count(),
    "total_combine": combine.count(),
    "total_registros_jogadas": plays.count(),
}

# COMMAND ----------

# 1. Jogadores por posição na NFL (Top 10 posições)
por_posicao_rows = (
    players.filter(F.col("nfl_position").isNotNull())
    .groupBy("nfl_position")
    .agg(
        F.count("*").alias("total"),
        F.count(F.col("draft_round")).alias("draftados")
    )
    .orderBy(F.desc("total"))
    .limit(10)
    .collect()
)
por_posicao = [
    {"posicao": r["nfl_position"], "total": int(r["total"]), "draftados": int(r["draftados"])}
    for r in por_posicao_rows
]

# COMMAND ----------

# 2. Média de 40-yard dash (forty) e salto vertical por posição no Combine
combine_pos_rows = (
    combine.filter(F.col("combine_position").isNotNull())
    .groupBy("combine_position")
    .agg(
        F.round(F.avg("forty"), 2).alias("media_forty"),
        F.round(F.avg("vertical"), 1).alias("media_vertical"),
        F.count("*").alias("atletas")
    )
    .filter(F.col("media_forty").isNotNull() & F.col("media_vertical").isNotNull())
    .orderBy(F.asc("media_forty"))
    .collect()
)
combine_por_posicao = [
    {
        "posicao": r["combine_position"],
        "media_forty": float(r["media_forty"]),
        "media_vertical": float(r["media_vertical"]),
        "atletas": int(r["atletas"]),
    }
    for r in combine_pos_rows
]

# COMMAND ----------

# 3. Top 10 universidades com mais atletas draftados (2023-2025)
top_colleges_rows = (
    players.filter(F.col("draft_round").isNotNull() & F.col("college_name").isNotNull())
    .groupBy("college_name")
    .agg(
        F.count("*").alias("draftados"),
        F.round(F.avg("draft_overall_pick"), 1).alias("pick_medio")
    )
    .orderBy(F.desc("draftados"), F.asc("pick_medio"))
    .limit(10)
    .collect()
)
top_universidades = [
    {
        "universidade": r["college_name"],
        "draftados": int(r["draftados"]),
        "pick_medio": float(r["pick_medio"]),
    }
    for r in top_colleges_rows
]

# COMMAND ----------

# 4. Relação entre Nota Final do Combine (ngs_final_score) e jogos como titular na NFL
titulares_rows = (
    combine.join(career, on="nfl_id", how="inner")
    .filter(F.col("ngs_final_score").isNotNull() & F.col("career_games_started").isNotNull())
    .withColumn(
        "faixa_nota",
        F.when(F.col("ngs_final_score") >= 80, "80+ (Elite)")
        .when(F.col("ngs_final_score") >= 70, "70-79 (Alto)")
        .when(F.col("ngs_final_score") >= 60, "60-69 (Médio)")
        .otherwise("< 60 (Desenvolvimento)")
    )
    .groupBy("faixa_nota")
    .agg(
        F.round(F.avg("career_games_started"), 1).alias("media_jogos_titular"),
        F.round(F.avg("career_offensive_snaps") + F.avg("career_defensive_snaps"), 0).alias("media_snaps"),
        F.count("*").alias("jogadores")
    )
    .orderBy(F.desc("media_jogos_titular"))
    .collect()
)
combine_vs_carreira = [
    {
        "faixa_nota": r["faixa_nota"],
        "media_jogos_titular": float(r["media_jogos_titular"]),
        "jogadores": int(r["jogadores"]),
    }
    for r in titulares_rows
]

# COMMAND ----------

# 5. Média de jardas ganhas por formação ofensiva (schema_player_play)
formacoes_rows = (
    plays.filter(F.col("offense_formation").isNotNull() & F.col("yards_gained").isNotNull())
    .select("game_id", "play_id", "offense_formation", "yards_gained")
    .dropDuplicates(["game_id", "play_id"])
    .groupBy("offense_formation")
    .agg(
        F.count("*").alias("jogadas"),
        F.round(F.avg("yards_gained"), 2).alias("media_jardas")
    )
    .orderBy(F.desc("jogadas"))
    .limit(8)
    .collect()
)
formacoes = [
    {
        "formacao": r["offense_formation"],
        "jogadas": int(r["jogadas"]),
        "media_jardas": float(r["media_jardas"]),
    }
    for r in formacoes_rows
]

# COMMAND ----------

resultado = {
    "kpis": kpis,
    "por_posicao": por_posicao,
    "combine_por_posicao": combine_por_posicao,
    "top_universidades": top_universidades,
    "combine_vs_carreira": combine_vs_carreira,
    "formacoes": formacoes,
}

print(json.dumps(resultado, ensure_ascii=False, indent=2))
dbutils.notebook.exit(json.dumps(resultado, ensure_ascii=False))
