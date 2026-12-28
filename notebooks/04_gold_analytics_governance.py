# Databricks notebook source
import logging
from datetime import datetime

# ==============================================================================
# 1. OBSERVABILIDADE E PARAMETRIZAÇÃO
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(message)s",
    force=True
)
logger = logging.getLogger("CamadaGold")

dbutils.widgets.text("catalogo", "workspace", "1. Catálogo Unity Catalog")
dbutils.widgets.text("data_referencia", datetime.now().strftime("%Y-%m-%d"), "2. Data de Referência (YYYY-MM-DD)")

CATALOGO = dbutils.widgets.get("catalogo")
DATA_REF = dbutils.widgets.get("data_referencia")

# ==============================================================================
# 2. MODELAGEM ANALÍTICA GOLD: Cruzamento Silver + Métricas de Negócio
# Por que usar: Une a Dimensão (IBGE) e a Fato (Clima) via INNER JOIN e cria
# indicadores acionáveis prontos para tomada de decisão e BI.
# ==============================================================================
logger.info("Construindo tabela analítica principal na camada Gold...")

tabela_gold_principal = f"{CATALOGO}.gold.gold_vulnerabilidade_climatica"

spark.sql(f"""
    CREATE OR REPLACE TABLE {tabela_gold_principal} AS
    SELECT
        d.municipio_id,
        d.municipio_nome,
        d.uf_sigla,
        d.uf_nome,
        d.regiao_nome,
        d.latitude,
        d.longitude,
        d.populacao_estimada,
        f.data_previsao,
        f.ano,
        f.mes,
        f.temp_minima_c,
        f.temp_media_c,
        f.temp_maxima_c,
        f.precipitacao_acumulada_mm,
        
        -- Métrica Enriquecida 1: Índice de Exposição Hídrica (População x Chuva em milhões)
        ROUND((d.populacao_estimada * f.precipitacao_acumulada_mm) / 1000000.0, 4) AS indice_exposicao_hidrica,
        
        -- Métrica Enriquecida 2: Score de Vulnerabilidade Infraestrutural & Climática (0 a 100)
        ROUND(
            LEAST(40.0, (d.populacao_estimada / 12000000.0) * 40.0) +
            LEAST(40.0, (f.precipitacao_acumulada_mm / 50.0) * 40.0) +
            CASE 
                WHEN f.temp_maxima_c >= 32.0 THEN 20.0 
                ELSE (f.temp_maxima_c / 32.0) * 10.0 
            END
        , 2) AS score_vulnerabilidade,
        
        -- Métrica Enriquecida 3: Classificação de Alerta Operacional
        CASE 
            WHEN f.precipitacao_acumulada_mm >= 30.0 AND d.populacao_estimada >= 2000000 
                THEN 'CRÍTICO - RISCO INFRAESTRUTURAL'
            WHEN f.precipitacao_acumulada_mm >= 15.0 OR f.temp_maxima_c >= 34.0 
                THEN 'ALERTA MODERADO'
            ELSE 'NORMAL'
        END AS status_alerta_climatico,
        
        current_timestamp() AS _gold_processed_at
    FROM {CATALOGO}.silver.fato_clima_diario f
    INNER JOIN {CATALOGO}.silver.dim_municipios d
        ON f.municipio_id = d.municipio_id
""")

# ==============================================================================
# 3. TABELA AGREGADA EXECUTIVA GOLD (Visão Regional para BI)
# ==============================================================================
tabela_gold_regional = f"{CATALOGO}.gold.gold_resumo_regional_risco"

spark.sql(f"""
    CREATE OR REPLACE TABLE {tabela_gold_regional} AS
    SELECT
        regiao_nome,
        COUNT(DISTINCT municipio_id) AS qtd_capitais_monitoradas,
        SUM(populacao_estimada) / COUNT(DISTINCT data_previsao) AS populacao_total_regiao,
        ROUND(AVG(temp_maxima_c), 2) AS media_temp_maxima_c,
        ROUND(SUM(precipitacao_acumulada_mm), 2) AS volume_total_chuva_mm,
        ROUND(AVG(score_vulnerabilidade), 2) AS score_medio_vulnerabilidade,
        MAX(score_vulnerabilidade) AS score_pico_vulnerabilidade,
        SUM(CASE WHEN status_alerta_climatico != 'NORMAL' THEN 1 ELSE 0 END) AS total_dias_em_alerta
    FROM {tabela_gold_principal}
    GROUP BY regiao_nome
    ORDER BY score_medio_vulnerabilidade DESC
""")

# ==============================================================================
# 4. GOVERNANÇA NO UNITY CATALOG (Documentação de Tabela e Colunas)
# Por que usar: Garante Data Discovery para que qualquer usuário entenda as
# regras de negócio diretamente no Catalog Explorer.
# ==============================================================================
logger.info("Aplicando documentação de governança no Unity Catalog...")

spark.sql(f"""
    COMMENT ON TABLE {tabela_gold_principal} IS 
    'Tabela analítica Gold cruzando dados demográficos do IBGE com previsões climáticas diárias da Open-Meteo para monitoramento de vulnerabilidade urbana.'
""")

comentarios_colunas = {
    "municipio_id": "Código oficial único do município no IBGE (Chave de negócio).",
    "indice_exposicao_hidrica": "Impacto humano potencial da chuva: (populacao_estimada * precipitacao_acumulada_mm) / 1.000.000.",
    "score_vulnerabilidade": "Índice sintético de risco (0 a 100) combinando pressão demográfica (40 pts), chuva acumulada (40 pts) e calor extremo (20 pts).",
    "status_alerta_climatico": "Classificação operacional acionável: NORMAL, ALERTA MODERADO ou CRÍTICO - RISCO INFRAESTRUTURAL."
}

for coluna, descricao in comentarios_colunas.items():
    spark.sql(f"ALTER TABLE {tabela_gold_principal} ALTER COLUMN {coluna} COMMENT '{descricao}'")

# ==============================================================================
# 5. RECURSOS DELTA LAKE: Otimização Física (OPTIMIZE / VACUUM) e Time Travel
# ==============================================================================
logger.info("Executando OPTIMIZE e VACUUM nas tabelas Gold...")
spark.sql(f"OPTIMIZE {tabela_gold_principal}")
spark.sql(f"VACUUM {tabela_gold_principal}")

print("\n--- AUDITORIA DELTA LAKE: HISTÓRICO DE VERSÕES (TIME TRAVEL) ---")
display(spark.sql(f"DESCRIBE HISTORY {tabela_gold_principal}"))

# Consulta dinamicamente a versão mais recente (garante que nunca quebre após o VACUUM de 7 dias / 168h)
versao_atual = spark.sql(f"DESCRIBE HISTORY {tabela_gold_principal} LIMIT 1").collect()[0]["version"]
print(f"Demonstrando Time Travel na versão mais recente disponível: v{versao_atual}")

df_time_travel = spark.sql(
    f"SELECT COUNT(*) AS total_registros_v{versao_atual} FROM {tabela_gold_principal} VERSION AS OF {versao_atual}"
)
display(df_time_travel)

# ==============================================================================
# 6. RESPONDENDO ÀS 4 PERGUNTAS DE NEGÓCIO (Seção 3.4)
# ==============================================================================
print("\n=== PERGUNTA 1: Quais capitais apresentam o maior Score de Vulnerabilidade nos próximos 5 dias? ===")
display(spark.sql(f"""
    SELECT municipio_nome, uf_sigla, data_previsao, temp_maxima_c, precipitacao_acumulada_mm,
           indice_exposicao_hidrica, score_vulnerabilidade, status_alerta_climatico
    FROM {tabela_gold_principal}
    ORDER BY score_vulnerabilidade DESC
    LIMIT 10
"""))

print("\n=== PERGUNTA 2: Quais regiões do Brasil concentram maior risco médio e dias em alerta? ===")
display(spark.sql(f"SELECT * FROM {tabela_gold_regional}"))

print("\n=== PERGUNTA 3: Quais eventos dispararam alertas (MODERADO ou CRÍTICO) para ação preventiva? ===")
display(spark.sql(f"""
    SELECT data_previsao, municipio_nome, uf_sigla, precipitacao_acumulada_mm, temp_maxima_c, status_alerta_climatico
    FROM {tabela_gold_principal}
    WHERE status_alerta_climatico != 'NORMAL'
    ORDER BY data_previsao ASC, precipitacao_acumulada_mm DESC
"""))

print("\n=== PERGUNTA 4: Como evolui a temperatura média e o volume total de chuva dia a dia no país? ===")
display(spark.sql(f"""
    SELECT data_previsao,
           ROUND(AVG(temp_media_c), 2) AS temp_media_nacional_c,
           ROUND(MAX(temp_maxima_c), 2) AS pico_calor_c,
           ROUND(SUM(precipitacao_acumulada_mm), 2) AS chuva_total_capitais_mm
    FROM {tabela_gold_principal}
    GROUP BY data_previsao
    ORDER BY data_previsao ASC
"""))