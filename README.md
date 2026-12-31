# NFL Big Data Bowl — Análise e Padronização no Databricks (PySpark)

Projeto de engenharia e análise de dados utilizando o dataset do **NFL Big Data Bowl 2027** (temporadas 2023, 2024 e 2025) no **Databricks Free Edition** com **PySpark** e **Delta Lake** (`workspace.default`).

## Estrutura do repositório

- [`index.html`](index.html) — Página web interativa com KPIs e 5 gráficos gerados a partir das agregações em PySpark.
- [`notebooks/Analises_NFL_Spark.py`](notebooks/Analises_NFL_Spark.py) — Notebook PySpark executado em compute *serverless* para calcular as métricas de jogadores, Combine, universidades, titularidade e formações ofensivas.
- [`notebooks/Padronizar_Tipos_NFL.py`](notebooks/Padronizar_Tipos_NFL.py) — Notebook PySpark executado em compute *serverless* para padronizar os tipos de dados (`BIGINT`, `INT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP`) de todas as 13 tabelas Delta em `workspace.default`, convertendo `"NA"`/vazios para `NULL` sem remover registros.
- [`notebooks/Apache_Spark_Developer.py`](notebooks/Apache_Spark_Developer.py) — Notebook de exploração inicial e ingestão de tabelas em PySpark.
- [`documentacao_padronizacao_nfl.md`](documentacao_padronizacao_nfl.md) — Documentação detalhada da lógica de criação do job, tratamento de nulos e resumo das conversões aplicadas em cada tabela.

## Tabelas tratadas (`workspace.default`)

- **Jogadores e Combine:** `schema_players`, `schema_combine_results`, `schema_combine_tracking`, `schema_player_career_successes`, `vertical`, `broad_jump`
- **Jogos e Jogadas:** `schema_games`, `schema_player_play`
- **Rastreamento de Jogos (2023–2025):** `schema_game_tracking_2023`, `schema_game_tracking_2024_1`, `schema_game_tracking_2024_2`, `schema_game_tracking_2025_1`, `schema_game_tracking_2025_2`

> **Nota sobre dados brutos:** Os arquivos `.csv` e `.zip` originais (alguns com até ~500 MB) estão listados no `.gitignore` e não são versionados neste repositório.
