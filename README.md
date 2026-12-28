Markdown
# Pipeline de Dados End-to-End no Databricks — Monitoramento de Vulnerabilidade Climática

Projeto desenvolvido para o **Desafio Prático Fast Track 3 – Engenharia de Dados (Tiller Petrobras)** utilizando **Databricks Free Edition (Serverless)**, **Unity Catalog**, **PySpark**, **Spark SQL**, **Delta Lake** e **Databricks Workflows**.

---

## 1. Contexto e Problema de Negócio

Eventos climáticos extremos (chuvas intensas e ondas de calor) geram impactos operacionais e infraestruturais desproporcionais conforme a densidade demográfica de cada metrópole. Este pipeline integra dados demográficos e geográficos oficiais do **IBGE** com previsões meteorológicas horárias da **Open-Meteo** para calcular indicadores acionáveis de risco urbano em 12 capitais estratégicas cobrindo as 5 macrorregiões brasileiras.

### Perguntas de Negócio Respondidas na Camada Gold
1. **Ranking de Exposição:** Quais capitais apresentam o maior *Score de Vulnerabilidade* nos próximos 5 dias?
2. **Distribuição Regional:** Quais macrorregiões do Brasil concentram maior risco médio e maior número de dias em alerta?
3. **Gatilhos Operacionais:** Quais eventos dispararam classificações de `ALERTA MODERADO` ou `CRÍTICO - RISCO INFRAESTRUTURAL`?
4. **Evolução Temporal:** Como evoluem a temperatura média, o pico de calor e o volume acumulado de chuva dia a dia?

---

## 2. Arquitetura Medalhão no Unity Catalog

Todos os ativos são governados sob a hierarquia de 3 níveis do Unity Catalog (`workspace.<esquema>.<objeto>`):

```text
[APIs REST: IBGE & Open-Meteo]
         │
         ▼  (01_ingestao_api_volume.py — Python + Retry/Backoff + Widgets)
┌─────────────────────────────────────────────────────────────┐
│ CAMADA LANDING (Unity Catalog Volume)                       │
│ /Volumes/workspace/landing/raw_files/<entidade>/ano/mes/dia │
└─────────────────────────────────────────────────────────────┘
         │
         ▼  (02_bronze_ingestion.py — PySpark + Metadados de Auditoria)
┌─────────────────────────────────────────────────────────────┐
│ CAMADA BRONZE (Tabelas Delta Gerenciadas)                   │
│ • workspace.bronze.ibge_municipios_raw                      │
│ • workspace.bronze.openmeteo_clima_raw                      │
└─────────────────────────────────────────────────────────────┘
         │
         ▼  (03_silver_transformations.py — arrays_zip + explode + MERGE INTO)
┌─────────────────────────────────────────────────────────────┐
│ CAMADA SILVER (Modelagem Dimensional & Upsert Idempotente)  │
│ • workspace.silver.dim_municipios                           │
│ • workspace.silver.fato_clima_diario                        │
└─────────────────────────────────────────────────────────────┘
         │
         ▼  (04_gold_analytics_governance.py — Spark SQL + OPTIMIZE/VACUUM)
┌─────────────────────────────────────────────────────────────┐
│ CAMADA GOLD (Tabelas Analíticas & Governança de Catálogo)   │
│ • workspace.gold.gold_vulnerabilidade_climatica             │
│ • workspace.gold.gold_resumo_regional_risco                 │
└─────────────────────────────────────────────────────────────┘
3. Regras de Negócio e Modelagem Gold
Índice de Exposição Hídrica (indice_exposicao_hidrica):
(populacao_estimada * precipitacao_acumulada_mm) / 1.000.000

Score de Vulnerabilidade (score_vulnerabilidade — 0 a 100): Combina pressão demográfica (até 40 pts, teto 12 mi hab.), severidade pluviométrica (até 40 pts, teto 50 mm/dia) e estresse térmico (20 pts para máximas ≥ 32 °C), utilizando LEAST() como trava de segurança para não ultrapassar 100 pontos.

Status de Alerta Climático (status_alerta_climatico):

CRÍTICO - RISCO INFRAESTRUTURAL: Chuva acumulada ≥ 30,0 mm e população ≥ 2.000.000.

ALERTA MODERADO: Chuva acumulada ≥ 15,0 mm ou temperatura máxima ≥ 34,0 °C.

NORMAL: Demais condições.

4. Boas Práticas de Engenharia Implementadas
Infraestrutura Declarativa (DDL): Provisionamento isolado dos esquemas e Volume em SQL puro (00_setup_unity_catalog.sql).

Resiliência na Ingestão: Cliente HTTP orientado a objetos (BaseAPIClient) com requests.Session, rate-limiting (0.25s) e retentativas automáticas (Exponential Backoff para erros HTTP 429 e 5xx).

Rastreabilidade & Linhagem (Bronze): Leitura flexível (multiLine=True e mergeSchema=true) enriquecida com metadados técnicos (_ingested_at, _source_file e _data_referencia).

Desaninhamento & Idempotência (Silver): Uso de arrays_zip + explode para tratar arrays horários da Open-Meteo, filtros de qualidade física e carga incremental idempotente (MERGE INTO / Upsert) garantindo zero duplicatas em reexecuções.

Recursos Delta Lake & Governança (Gold): Aplicação explícita de OPTIMIZE, VACUUM, documentação de metadados (COMMENT ON TABLE / COLUMN) no Unity Catalog e Time Travel resiliente (DESCRIBE HISTORY consultando dinamicamente a versão mais recente disponível após a retenção padrão de 168 horas / 7 dias do VACUUM).

Orquestração Parametrizada: Notebooks parametrizados via dbutils.widgets e encadeados em um Databricks Workflow (Job) multi-tarefa (pipeline_vulnerabilidade_climatica_medalhao) em computação Serverless.

5. Estrutura do Repositório
Plaintext
desafio-pipeline-climatico_databricks/
├── notebooks/
│   ├── 00_setup_unity_catalog.sql        # Criação dos schemas e Volume no Unity Catalog
│   ├── 01_ingestao_api_volume.py         # Extração resiliente das APIs para o Volume
│   ├── 02_bronze_ingestion.py            # Carga fiel para Delta com metadados técnicos
│   ├── 03_silver_transformations.py      # Desaninhamento, qualidade e Upsert (MERGE)
│   └── 04_gold_analytics_governance.py   # Modelagem Gold, 4 perguntas, Delta e Governança
├── docs/
│   ├── evidencia_workflow_dag.png        # Diagrama de tarefas encadeadas no Databricks
│   └── evidencia_workflow_execucao.png   # Execução concluída com sucesso (Succeeded)
└── README.md
6. Como Executar
Importe os arquivos da pasta notebooks/ para o seu workspace no Databricks Free Edition.

Execute o script 00_setup_unity_catalog.sql uma única vez para provisionar os esquemas (landing, bronze, silver, gold) e o Volume raw_files no Unity Catalog.

No menu Jobs & Pipelines, crie um Job chamado pipeline_vulnerabilidade_climatica_medalhao encadeando sequencialmente os notebooks:

01_ingestao_landing → 01_ingestao_api_volume.py

02_camada_bronze → 02_bronze_ingestion.py (depende de 01)

03_camada_silver → 03_silver_transformations.py (depende de 02)

04_camada_gold → 04_gold_analytics_governance.py (depende de 03)

Configure os Job parameters globais (catalogo = workspace, dias_previsao = 5) em computação Serverless.

Clique em Run now para executar o pipeline completo de ponta a ponta.