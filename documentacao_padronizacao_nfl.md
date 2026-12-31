# Padronização de Tipos no Databricks (`Padronizar_Tipos_NFL`)

Este documento explica como o notebook e o job **`Padronizar_Tipos_NFL`** foram criados e executados no Databricks (em ambiente **Serverless**, sem custos adicionais no plano Free), além da lógica utilizada para converter os tipos de dados de todas as tabelas da NFL mantendo 100% dos registros e valores nulos intactos.

---

## 1. Como o job foi criado e executado

1. **Criação do notebook PySpark:**
   - Foi criado o notebook **`/Users/murillocas2@gmail.com/Padronizar_Tipos_NFL`** no workspace do Databricks via Databricks CLI (`databricks workspace import`).
2. **Execução em Compute Serverless:**
   - O notebook foi submetido como uma execução única (*one-time run*) via `databricks jobs submit`, sem especificar `existing_cluster_id` nem `new_cluster`.
   - Dessa forma, o Databricks aloca automaticamente compute **Serverless** (compatível com o Databricks Free Edition) e executa todas as células em sequência.
   - Link direto da execução no painel: `https://dbc-440dcf3d-cea6.cloud.databricks.com/?o=7474649183318360#job/1069678959894637/run/1114471364972627` *(aba **Jobs & Pipelines → Job runs** — status final: **`SUCCESS`**)*.

---

## 2. Por que a padronização foi necessária

Ao importar os arquivos CSV diretamente para o Databricks, valores textuais representando ausência de dado (como `"NA"`, `"N/A"`, `"null"` ou strings vazias `""`) fizeram com que o Spark inferisse várias colunas numéricas e booleanas como **`STRING`**. Além disso, identificadores (`nfl_id`, `game_id`, `game_key`) estavam tipados como `INT` em vez de `BIGINT`.

---

## 3. Lógica de transformação (preservando todos os nulos)

A função `padronizar_tabela(nome_tabela, mapa_tipos)` no notebook segue quatro passos para cada tabela de `workspace.default`:

1. **Nenhuma linha é removida:** não há filtros (`filter`) nem `dropna()`. A contagem de linhas é validada antes e depois (`assert total_antes == total_depois`).
2. **Limpeza de strings que representam nulo:** antes de converter qualquer coluna `STRING`, espaços nas pontas são removidos (`trim`) e os valores `""`, `"NA"`, `"N/A"`, `"na"`, `"n/a"`, `"NULL"`, `"null"`, `"None"` e `"none"` são convertidos explicitamente para `NULL`.
3. **Conversão segura de tipos:**
   - **`BOOLEAN`:** mapeia `"TRUE"`, `"T"`, `"Y"`, `"YES"`, `"1"`, `"1.0"` para `True` e `"FALSE"`, `"F"`, `"N"`, `"NO"`, `"0"`, `"0.0"` para `False` (assim valores como `'N'`/`'Y'` em `play_nullified_by_penalty` e `'0'`/`'1'` em `sack`/`tackle` são preservados corretamente). Qualquer outro texto vira `NULL`.
   - **`BIGINT`, `INT`, `DOUBLE`, `DATE`, `TIMESTAMP`:** usa `try_cast(...)`, garantindo que valores não numéricos ou vazios virem `NULL` sem quebrar a execução.
4. **Atualização da tabela Delta:** grava o resultado de volta na própria tabela com `.mode("overwrite").option("overwriteSchema", "true")`, atualizando o schema no Unity Catalog.

---

## 4. Tabelas padronizadas (`workspace.default`)

| Tabela | Principais ajustes aplicados |
| --- | --- |
| `schema_players` | `nfl_id` → `BIGINT`; `draft_round`, `draft_pick_within_round`, `draft_overall_pick` (`STRING` → `INT`) |
| `schema_combine_results`, `vertical`, `broad_jump` | `nfl_id` → `BIGINT`; `vertical`, `broad_jump`, `three_cone`, `short_shuttle`, `bench_reps`, `ngs_college_production_score`, `ngs_final_score` (`STRING` → `DOUBLE`) |
| `schema_combine_tracking` | `nfl_id` → `BIGINT`; demais colunas mantidas (`INT`, `DOUBLE`, `TIMESTAMP`, `STRING`) |
| `schema_player_career_successes` | `nfl_id` → `BIGINT`; contagens mantidas em `INT` |
| `schema_games` | `game_id` e `game_key` → `BIGINT` |
| `schema_game_tracking_2023`, `2024_1`, `2024_2`, `2025_1`, `2025_2` | `game_id` e `nfl_id` → `BIGINT`; coordenadas/métricas mantidas em `DOUBLE` e `time` em `TIMESTAMP` |
| `schema_player_play` | `game_id` e `nfl_id` → `BIGINT`; métricas de jardas, tempos e probabilidades (`STRING` → `DOUBLE` / `INT`); flags como `play_nullified_by_penalty`, `sack`, `tackle`, `blitzing`, `fumble` (`STRING` → `BOOLEAN`) |

---

## 5. Como conferir os novos tipos e dados em PySpark

Para conferir rapidamente o resultado da padronização no seu notebook:

```python
# Ver o schema atualizado de qualquer tabela
spark.table("workspace.default.schema_players").printSchema()
spark.table("workspace.default.schema_combine_results").printSchema()

# Puxar uma amostra dos dados já convertidos
display(spark.table("workspace.default.schema_players").limit(10))
```
