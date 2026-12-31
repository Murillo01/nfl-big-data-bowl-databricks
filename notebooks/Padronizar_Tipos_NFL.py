# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Padronização de Tipos - Projeto NFL
# MAGIC Converte as colunas das tabelas em `workspace.default` para os tipos ideais (`BIGINT`, `INT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP`, `STRING`), preservando **todas as linhas** e convertendo `"NA"` / vazios para `NULL`.

# COMMAND ----------

NA_SQL_LIST = "('', 'NA', 'N/A', 'na', 'n/a', 'NULL', 'null', 'None', 'none')"

def padronizar_tabela(nome_tabela: str, mapa_tipos: dict[str, str]):
    total_antes = spark.sql(f"SELECT COUNT(*) AS c FROM {nome_tabela}").collect()[0]["c"]

    desc_rows = spark.sql(f"DESCRIBE TABLE {nome_tabela}").collect()
    colunas = []
    for r in desc_rows:
        cname = r["col_name"]
        if not cname or cname.startswith("#"):
            break
        colunas.append((cname, r["data_type"].lower()))

    exprs = []
    for cname, dtype in colunas:
        qcol = f"`{cname}`"
        if cname not in mapa_tipos:
            exprs.append(qcol)
            continue

        alvo = mapa_tipos[cname].upper()
        if dtype == "string":
            limpa = f"CASE WHEN trim({qcol}) IN {NA_SQL_LIST} THEN NULL ELSE trim({qcol}) END"
            if alvo == "BOOLEAN":
                expr = (
                    f"CASE "
                    f"WHEN upper({limpa}) IN ('TRUE', 'T', 'Y', 'YES', '1', '1.0') THEN TRUE "
                    f"WHEN upper({limpa}) IN ('FALSE', 'F', 'N', 'NO', '0', '0.0') THEN FALSE "
                    f"ELSE CAST(NULL AS BOOLEAN) END AS {qcol}"
                )
            elif alvo == "STRING":
                expr = f"{limpa} AS {qcol}"
            else:
                expr = f"try_cast({limpa} AS {alvo}) AS {qcol}"
        else:
            if dtype.upper() == alvo:
                expr = qcol
            else:
                expr = f"try_cast({qcol} AS {alvo}) AS {qcol}"

        exprs.append(expr)

    select_sql = f"SELECT {', '.join(exprs)} FROM {nome_tabela}"
    df_out = spark.sql(select_sql)
    df_out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(nome_tabela)

    total_depois = spark.sql(f"SELECT COUNT(*) AS c FROM {nome_tabela}").collect()[0]["c"]
    assert total_antes == total_depois, f"Divergencia de linhas em {nome_tabela}: {total_antes} -> {total_depois}"
    print(f"[OK] {nome_tabela}: {total_depois} linhas preservadas")

# COMMAND ----------

# 1. schema_players
padronizar_tabela("workspace.default.schema_players", {
    "nfl_id": "BIGINT",
    "display_name": "STRING",
    "draft_year": "INT",
    "nfl_position": "STRING",
    "birth_date": "DATE",
    "college_name": "STRING",
    "college_conference": "STRING",
    "draft_round": "INT",
    "draft_pick_within_round": "INT",
    "draft_overall_pick": "INT",
})

# COMMAND ----------

# 2. schema_combine_results, vertical e broad_jump (mesmo layout)
mapa_combine = {
    "draft_year": "INT",
    "nfl_id": "BIGINT",
    "combine_position": "STRING",
    "combine_height": "DOUBLE",
    "combine_weight": "INT",
    "hand_size": "DOUBLE",
    "arm_length": "DOUBLE",
    "wing_span": "DOUBLE",
    "ten_yd_split": "DOUBLE",
    "forty": "DOUBLE",
    "vertical": "DOUBLE",
    "broad_jump": "DOUBLE",
    "three_cone": "DOUBLE",
    "short_shuttle": "DOUBLE",
    "bench_reps": "DOUBLE",
    "ngs_athleticism_score": "INT",
    "ngs_college_production_score": "DOUBLE",
    "ngs_final_score": "DOUBLE",
}

for tbl in [
    "workspace.default.schema_combine_results",
    "workspace.default.vertical",
    "workspace.default.broad_jump",
]:
    padronizar_tabela(tbl, mapa_combine)

# COMMAND ----------

# 3. schema_combine_tracking
padronizar_tabela("workspace.default.schema_combine_tracking", {
    "draft_year": "INT",
    "event_id": "STRING",
    "nfl_id": "BIGINT",
    "entity_type": "STRING",
    "time": "TIMESTAMP",
    "drill_type": "STRING",
    "drill_name": "STRING",
    "attempt": "INT",
    "x": "DOUBLE",
    "y": "DOUBLE",
    "s": "DOUBLE",
    "a": "DOUBLE",
    "dis": "DOUBLE",
    "dir": "DOUBLE",
})

# COMMAND ----------

# 4. schema_player_career_successes
padronizar_tabela("workspace.default.schema_player_career_successes", {
    "nfl_id": "BIGINT",
    "career_offensive_snaps": "INT",
    "career_defensive_snaps": "INT",
    "career_special_teams_snaps": "INT",
    "career_games_active": "INT",
    "career_games_started": "INT",
    "ap_all_pro_1st_team": "INT",
    "ap_all_pro_2nd_team": "INT",
    "pro_bowl_original_ballot": "INT",
})

# COMMAND ----------

# 5. schema_games
padronizar_tabela("workspace.default.schema_games", {
    "game_id": "BIGINT",
    "game_key": "BIGINT",
    "season": "INT",
    "season_type": "STRING",
    "week": "INT",
    "home_team_abbr": "STRING",
    "visitor_team_abbr": "STRING",
})

# COMMAND ----------

# 6. schema_game_tracking (2023, 2024_1, 2024_2, 2025_1, 2025_2)
mapa_game_tracking = {
    "game_id": "BIGINT",
    "play_id": "INT",
    "nfl_id": "BIGINT",
    "time": "TIMESTAMP",
    "x": "DOUBLE",
    "y": "DOUBLE",
    "s": "DOUBLE",
    "a": "DOUBLE",
    "dis": "DOUBLE",
    "o": "DOUBLE",
    "dir": "DOUBLE",
    "event": "STRING",
}

for tbl in [
    "workspace.default.schema_game_tracking_2023",
    "workspace.default.schema_game_tracking_2024_1",
    "workspace.default.schema_game_tracking_2024_2",
    "workspace.default.schema_game_tracking_2025_1",
    "workspace.default.schema_game_tracking_2025_2",
]:
    padronizar_tabela(tbl, mapa_game_tracking)

# COMMAND ----------

# 7. schema_player_play
padronizar_tabela("workspace.default.schema_player_play", {
    "game_id": "BIGINT",
    "play_id": "INT",
    "team_abbr": "STRING",
    "nfl_id": "BIGINT",
    "lined_up_position": "STRING",
    "play_description": "STRING",
    "quarter": "INT",
    "down": "INT",
    "yards_to_go": "INT",
    "possession_team": "STRING",
    "yardline_side": "STRING",
    "yardline_number": "INT",
    "pre_snap_home_score": "INT",
    "pre_snap_visitor_score": "INT",
    "play_direction": "STRING",
    "pre_snap_home_team_win_probability": "DOUBLE",
    "pre_snap_visitor_team_win_probability": "DOUBLE",
    "home_team_win_probability_added": "DOUBLE",
    "visitor_team_win_probility_added": "DOUBLE",
    "expected_points_added": "DOUBLE",
    "expected_points": "DOUBLE",
    "offense_formation": "STRING",
    "receiver_alignment": "STRING",
    "pass_result": "STRING",
    "pass_length": "DOUBLE",
    "play_nullified_by_penalty": "BOOLEAN",
    "penalty_yards": "INT",
    "pre_penalty_yards_gained": "INT",
    "yards_gained": "INT",
    "team_coverage_man_zone": "STRING",
    "team_coverage_type": "STRING",
    "in_motion_at_ball_snap": "BOOLEAN",
    "target": "BOOLEAN",
    "rec_yards": "DOUBLE",
    "rush_yards": "DOUBLE",
    "yards_after_catch": "DOUBLE",
    "fumble": "BOOLEAN",
    "fumble_lost": "BOOLEAN",
    "route_ran": "STRING",
    "separation_at_pass_forward": "DOUBLE",
    "cushion": "DOUBLE",
    "expected_yards_after_catch": "DOUBLE",
    "dropback_duration": "DOUBLE",
    "extended_sack_allowed": "BOOLEAN",
    "pass_rushers_encountered": "INT",
    "peak_pressure_probability_allowed": "DOUBLE",
    "pressure_allowed": "BOOLEAN",
    "sack_allowed": "BOOLEAN",
    "time_to_pressure_allowed": "DOUBLE",
    "quick_pressure": "BOOLEAN",
    "unblocked_pressure": "BOOLEAN",
    "blitzing": "BOOLEAN",
    "player_get_off": "DOUBLE",
    "sack": "BOOLEAN",
    "tackle": "BOOLEAN",
    "assist": "BOOLEAN",
    "caused_forced_fumble": "BOOLEAN",
    "recovered_fumble": "BOOLEAN",
    "tackle_for_loss": "BOOLEAN",
    "time_to_pressure": "DOUBLE",
    "time_to_qb_hurry": "DOUBLE",
    "coverage_assignment": "STRING",
    "coverage_assignment_at_snap": "STRING",
})

# COMMAND ----------

print("Padronizacao concluida com sucesso!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.schema_games LIMIT 10
