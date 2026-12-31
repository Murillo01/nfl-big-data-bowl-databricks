# Databricks notebook source
players.show()

# COMMAND ----------

players=spark.read.csv('/Workspace/Users/murillocas2@gmail.com/NFL/player_play.csv',header=True,inferSchema=True)

# COMMAND ----------

players.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

# 1. Lê o arquivo normalmente
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/Workspace/Users/murillocas2@gmail.com/NFL/player_play.csv")

# 2. Modifica apenas a coluna nfl_id para Integer
df_corrigido = df.withColumn("nfl_id", col("nfl_id").cast("int"))

# Mostra o resultado e o novo esquema

df_corrigido.printSchema()

# COMMAND ----------

import pandas as pd
import numpy as np

# 1. Carrega o arquivo CSV
caminho_csv = "/Workspace/Users/murillocas2@gmail.com/NFL/player_play.csv" # Substitua pelo caminho real
df = pd.read_csv(caminho_csv)

# 2. Lista de termos que você quer transformar em nulo (NaN/None)
termos_nulos = ["NA", "N/A", "null", "NULL", "n/a", "na", ""]

# 3. Substitui todos os NA de QUALQUER coluna por NaN do numpy (que o Spark entende como NULL)
df_limpo = df.replace(termos_nulos, np.nan)

# 4. Salva de volta em CSV limpo (se quiser)
df_limpo.to_csv("player_play_limpo.csv", index=False)

print("Pronto! Todos os 'NA' do CSV foram substituídos por nulos em todas as colunas.")

# COMMAND ----------

players.show()

# COMMAND ----------

# 1. Carrega o seu CSV limpo
df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Workspace/Users/murillocas2@gmail.com/NFL/player_play_limpo.csv")

# 2. Converte e salva diretamente como Tabela Delta
df.write.format("delta").mode("overwrite").saveAsTable("schema_player_play")

# COMMAND ----------

display(spark.table("workspace.default.schema_combine_results").limit(10))

