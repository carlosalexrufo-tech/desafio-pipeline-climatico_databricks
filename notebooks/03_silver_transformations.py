# Databricks notebook source
import logging
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ==============================================================================
# 1. OBSERVABILIDADE: Configuração de Logs
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(message)s",
    force=True
)
logger = logging.getLogger("CamadaSilver")

# ==============================================================================
# 2. PARAMETRIZAÇÃO DINÂMICA: Widgets do Databricks
# ==============================================================================
dbutils.widgets.text("catalogo", "workspace", "1. Catálogo Unity Catalog")
dbutils.widgets.text("data_referencia", datetime.now().strftime("%Y-%m-%d"), "2. Data de Referência (YYYY-MM-DD)")

CATALOGO = dbutils.widgets.get("catalogo")
DATA_REF = dbutils.widgets.get("data_referencia")


# ==============================================================================
# 3. TRATAMENTO DA DIMENSÃO: dim_municipios (IBGE)
# ==============================================================================
logger.info("Iniciando transformação da dimensão de municípios (IBGE)...")

df_ibge_bronze = spark.table(f"{CATALOGO}.bronze.ibge_municipios_raw")

# Deduplicação determinística: caso haja múltiplas cargas na Bronze, mantém a mais recente
window_ibge = Window.partitionBy("id").orderBy(F.col("_ingested_at").desc())

df_dim_municipios_clean = (
    df_ibge_bronze
    .withColumn("rn", F.row_number().over(window_ibge))
    .filter(F.col("rn") == 1)
    .select(
        F.col("id").cast("bigint").alias("municipio_id"),
        F.trim(F.col("nome")).alias("municipio_nome"),
        F.upper(F.trim(F.col("microrregiao.mesorregiao.UF.sigla"))).alias("uf_sigla"),
        F.trim(F.col("microrregiao.mesorregiao.UF.nome")).alias("uf_nome"),
        F.trim(F.col("microrregiao.mesorregiao.UF.regiao.nome")).alias("regiao_nome"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("populacao_estimada").cast("bigint").alias("populacao_estimada"),
        F.current_timestamp().alias("_updated_at")
    )
    # Regras de Qualidade: descarta registros sem chave primária ou população inválida
    .filter(F.col("municipio_id").isNotNull() & (F.col("populacao_estimada") > 0))
)

tabela_dim = f"{CATALOGO}.silver.dim_municipios"

# Carga Incremental Idempotente (MERGE INTO / Upsert)
if not spark.catalog.tableExists(tabela_dim):
    logger.info(f"Criando tabela inicial {tabela_dim}...")
    df_dim_municipios_clean.write.format("delta").saveAsTable(tabela_dim)
else:
    logger.info(f"Executando MERGE INTO (Upsert) em {tabela_dim}...")
    delta_dim = DeltaTable.forName(spark, tabela_dim)
    (
        delta_dim.alias("target")
        .merge(
            df_dim_municipios_clean.alias("source"),
            "target.municipio_id = source.municipio_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

logger.info(f"Dimensão {tabela_dim} atualizada com sucesso! Total de capitais: {spark.table(tabela_dim).count()}")


# ==============================================================================
# 4. TRATAMENTO DA FATO: fato_clima_diario (Open-Meteo)
# ==============================================================================
logger.info("Iniciando desaninhamento e agregação diária dos dados climáticos...")

df_clima_bronze = spark.table(f"{CATALOGO}.bronze.openmeteo_clima_raw")

# Mantém apenas a ingestão mais recente por município para evitar duplicidade
window_clima_raw = Window.partitionBy("municipio_id", "_data_referencia").orderBy(F.col("_ingested_at").desc())

df_clima_dedup = (
    df_clima_bronze
    .withColumn("rn", F.row_number().over(window_clima_raw))
    .filter(F.col("rn") == 1)
)

# Desaninhamento seguro: arrays_zip pareia hora, temperatura e chuva antes do explode
df_clima_exploded = (
    df_clima_dedup
    .select(
        F.col("municipio_id").cast("bigint").alias("municipio_id"),
        F.explode(
            F.arrays_zip(
                F.col("hourly.time"),
                F.col("hourly.temperature_2m"),
                F.col("hourly.precipitation")
            )
        ).alias("registro_horario")
    )
    .select(
        F.col("municipio_id"),
        F.to_date(F.col("registro_horario.time")).alias("data_previsao"),
        F.coalesce(F.col("registro_horario.temperature_2m").cast("double"), F.lit(0.0)).alias("temperatura_c"),
        F.coalesce(F.col("registro_horario.precipitation").cast("double"), F.lit(0.0)).alias("precipitacao_mm")
    )
    # Filtro de qualidade física: descarta valores fisicamente impossíveis
    .filter((F.col("precipitacao_mm") >= 0.0) & (F.col("temperatura_c").between(-50.0, 60.0)))
)

# Agregação para granularidade diária (1 linha por município + data de previsão)
df_fato_clima_clean = (
    df_clima_exploded
    .groupBy("municipio_id", "data_previsao")
    .agg(
        F.round(F.avg("temperatura_c"), 2).alias("temp_media_c"),
        F.round(F.max("temperatura_c"), 2).alias("temp_maxima_c"),
        F.round(F.min("temperatura_c"), 2).alias("temp_minima_c"),
        F.round(F.sum("precipitacao_mm"), 2).alias("precipitacao_acumulada_mm"),
        F.count("*").alias("qtd_horas_medidas")
    )
    .withColumn("ano", F.year("data_previsao"))
    .withColumn("mes", F.month("data_previsao"))
    .withColumn("_updated_at", F.current_timestamp())
)

tabela_fato = f"{CATALOGO}.silver.fato_clima_diario"

# Carga Incremental Idempotente (MERGE INTO / Upsert por chave composta)
if not spark.catalog.tableExists(tabela_fato):
    logger.info(f"Criando tabela inicial {tabela_fato}...")
    df_fato_clima_clean.write.format("delta").saveAsTable(tabela_fato)
else:
    logger.info(f"Executando MERGE INTO (Upsert) em {tabela_fato}...")
    delta_fato = DeltaTable.forName(spark, tabela_fato)
    (
        delta_fato.alias("target")
        .merge(
            df_fato_clima_clean.alias("source"),
            "target.municipio_id = source.municipio_id AND target.data_previsao = source.data_previsao"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

logger.info(f"Fato {tabela_fato} atualizada com sucesso! Total de registros diários: {spark.table(tabela_fato).count()}")

# ==============================================================================
# 5. Verificação: Exibe as tabelas limpas da Camada Silver
# ==============================================================================
print("\nAmostra Silver - Dimensão Municípios (dim_municipios):")
display(spark.sql(f"SELECT * FROM {tabela_dim} ORDER BY populacao_estimada DESC LIMIT 5"))

print("\nAmostra Silver - Fato Clima Diário (fato_clima_diario):")
display(spark.sql(f"SELECT * FROM {tabela_fato} ORDER BY data_previsao ASC, precipitacao_acumulada_mm DESC LIMIT 10"))