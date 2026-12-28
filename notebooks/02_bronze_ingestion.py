# Databricks notebook source
import logging
from datetime import datetime
from pyspark.sql import functions as F

# ==============================================================================
# 1. OBSERVABILIDADE: Configuração de Logs
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(message)s",
    force=True
)
logger = logging.getLogger("CamadaBronze")

# ==============================================================================
# 2. PARAMETRIZAÇÃO DINÂMICA: Widgets do Databricks
# Por que usar: Permite que o Workflow repasse os mesmos parâmetros de catálogo
# e data de referência recebidos na etapa anterior.
# ==============================================================================
dbutils.widgets.text("catalogo", "workspace", "1. Catálogo Unity Catalog")
dbutils.widgets.text("data_referencia", datetime.now().strftime("%Y-%m-%d"), "2. Data de Referência (YYYY-MM-DD)")

CATALOGO = dbutils.widgets.get("catalogo")
DATA_REF = dbutils.widgets.get("data_referencia")

dt_obj = datetime.strptime(DATA_REF, "%Y-%m-%d")
PARTICAO_PATH = f"ano={dt_obj.year}/mes={dt_obj.month:02d}/dia={dt_obj.day:02d}"
BASE_VOLUME_PATH = f"/Volumes/{CATALOGO}/landing/raw_files"


# ==============================================================================
# 3. FUNÇÃO GENÉRICA DE INGESTÃO BRONZE (Reaproveitamento de Código)
# Por que usar: Evita duplicar lógica de leitura JSON, adição de metadados
# técnicos e escrita Delta entre as entidades IBGE e Open-Meteo.
# ==============================================================================
def ingerir_para_bronze(entidade: str, nome_arquivo: str, tabela_destino: str) -> None:
    caminho_origem = f"{BASE_VOLUME_PATH}/{entidade}/{PARTICAO_PATH}/{nome_arquivo}"
    tabela_completa = f"{CATALOGO}.bronze.{tabela_destino}"
    
    logger.info(f"Lendo arquivo bruto do Volume: {caminho_origem}")
    
    # Lê o JSON mantendo toda a estrutura original aninhada
    df_raw = (
        spark.read
        .option("multiLine", True)
        .json(caminho_origem)
    )
    
    # Adiciona metadados técnicos de auditoria
    df_bronze = (
        df_raw
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_data_referencia", F.lit(DATA_REF))
    )
    
    logger.info(f"Gravando tabela Delta gerenciada: {tabela_completa}")
    
    # Grava em formato Delta preservando a fidelidade bruta (append mantém histórico de cargas)
    (
        df_bronze.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(tabela_completa)
    )
    
    total_linhas = spark.table(tabela_completa).count()
    logger.info(f"Sucesso! Tabela {tabela_completa} atualizada. Total acumulado de registros: {total_linhas}")


# ==============================================================================
# 4. EXECUÇÃO DAS DUAS ENTIDADES NA CAMADA BRONZE
# ==============================================================================
ingerir_para_bronze(
    entidade="ibge_municipios",
    nome_arquivo="ibge_raw.json",
    tabela_destino="ibge_municipios_raw"
)

ingerir_para_bronze(
    entidade="openmeteo_clima",
    nome_arquivo="clima_raw.json",
    tabela_destino="openmeteo_clima_raw"
)

# ==============================================================================
# 5. Verificação: Exibe uma amostra com os metadados técnicos
# ==============================================================================
print("\nAmostra da Tabela Bronze - IBGE :")
display(spark.sql(f"SELECT id, nome, populacao_estimada, _ingested_at, _source_file FROM {CATALOGO}.bronze.ibge_municipios_raw LIMIT 5"))

print("\nAmostra da Tabela Bronze - Clima:")
display(spark.sql(f"SELECT municipio_id, latitude, longitude, _ingested_at, _source_file FROM {CATALOGO}.bronze.openmeteo_clima_raw LIMIT 5"))