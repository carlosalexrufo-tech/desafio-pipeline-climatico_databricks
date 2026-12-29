# Monitoramento de Vulnerabilidade Climática — Databricks Lakehouse

![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?style=flat-square&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%7C%20Time%20Travel-003366?style=flat-square)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governan%C3%A7a-00A4EF?style=flat-square)

Pipeline de dados **End-to-End** construído no **Databricks Free Edition** integrando dados demográficos (**IBGE**) e previsões meteorológicas horárias (**Open-Meteo**). O objetivo é transformar dados brutos de APIs REST em indicadores acionáveis de risco urbano e infraestrutura para capitais brasileiras.

---

## 1. Arquitetura Medalhão

```text
[IBGE & Open-Meteo APIs]
          │
          ▼  01_ingestao_api_volume.py (requests + Retry/Backoff)
   ┌─────────────┐
   │   LANDING   │  /Volumes/workspace/landing/raw_files/<entidade>/ano/mes/dia
   └──────┬──────┘
          │
          ▼  02_bronze_ingestion.py (JSON -> Delta + Metadados)
   ┌─────────────┐
   │   BRONZE    │  workspace.bronze.{ibge_municipios_raw, openmeteo_clima_raw}
   └──────┬──────┘
          │
          ▼  03_silver_transformations.py (arrays_zip + explode + MERGE INTO)
   ┌─────────────┐
   │   SILVER    │  workspace.silver.{dim_municipios, fato_clima_diario}
   └──────┬──────┘
          │
          ▼  04_gold_analytics_governance.py (Spark SQL + OPTIMIZE/VACUUM)
   ┌─────────────┐
   │    GOLD     │  workspace.gold.{gold_vulnerabilidade_climatica, gold_resumo_regional_risco}
   └─────────────┘
```

---

## 2. Dicionário de Camadas & Tabelas

| Camada | Objeto no Unity Catalog | Tipo | Responsabilidade Técnica |
| :--- | :--- | :--- | :--- |
| **Landing** | `workspace.landing.raw_files` | Volume | Armazenamento bruto particionado (`ano/mes/dia`) dos JSONs extraídos. |
| **Bronze** | `workspace.bronze.ibge_municipios_raw` | Delta Table | Carga fiel com metadados de linhagem (`_ingested_at`, `_source_file`). |
| **Bronze** | `workspace.bronze.openmeteo_clima_raw` | Delta Table | Dados horários aninhados preservados com `mergeSchema=true`. |
| **Silver** | `workspace.silver.dim_municipios` | Delta Table | Dimensão cadastral tipada, deduplicada e atualizada via `MERGE INTO`. |
| **Silver** | `workspace.silver.fato_clima_diario` | Delta Table | Séries horárias desaninhadas e agregadas por dia via `MERGE INTO`. |
| **Gold** | `workspace.gold.gold_vulnerabilidade_climatica` | Delta Table | Tabela analítica com *Scores*, alertas e comentários de catálogo. |
| **Gold** | `workspace.gold.gold_resumo_regional_risco` | Delta Table | Agregação executiva por macrorregião para consumo em BI. |

---

## 3. Regras de Negócio (Camada Gold)

| Métrica / Coluna | Fórmula / Regra Aplicada |
| :--- | :--- |
| **`indice_exposicao_hidrica`** | `(populacao_estimada * precipitacao_acumulada_mm) / 1.000.000` |
| **`score_vulnerabilidade`** | Escala `0–100`: População (até 40 pts) + Chuva (até 40 pts) + Calor $\ge 32^\circ\text{C}$ (até 20 pts) |
| **`status_alerta_climatico`** | • **CRÍTICO:** Chuva $\ge 30\text{ mm}$ **e** população $\ge 2.000.000$<br>• **ALERTA MODERADO:** Chuva $\ge 15\text{ mm}$ **ou** Temp. Máx. $\ge 34^\circ\text{C}$<br>• **NORMAL:** Demais cenários |

### Perguntas de Negócio Respondidas
1. Ranking das capitais com maior **Score de Vulnerabilidade** nos próximos 5 dias.
2. Concentração de risco médio e dias em alerta por **macrorregião**.
3. Mapeamento dos gatilhos de alerta (`MODERADO` / `CRÍTICO`) para ação preventiva.
4. Evolução diária de temperatura média, pico de calor e volume acumulado de chuva.

---

## 4. Boas Práticas de Engenharia

* **Ingestão Resiliente:** `requests.Session` com *rate-limiting* e *Exponential Backoff* para erros HTTP `429`/`5xx`.
* **Idempotência:** Carga incremental via `MERGE INTO` (*Upsert*) na camada Silver, evitando duplicatas em reexecuções.
* **Desaninhamento Seguro:** Uso de `arrays_zip` + `explode` para parear vetores horários da Open-Meteo sem produto cartesiano.
* **Delta Lake & Performance:** `OPTIMIZE` e `VACUUM` aplicados nas tabelas Gold + **Time Travel dinâmico** via `DESCRIBE HISTORY` (resiliente à retenção de 168 h).
* **Governança:** Hierarquia de 3 níveis no Unity Catalog (`catalog.schema.table`) e metadados documentados via `COMMENT ON TABLE / COLUMN`.

---

## 5. Estrutura do Repositório

```text
desafio-pipeline-climatico_databricks/
├── notebooks/
│   ├── 00_setup_unity_catalog.sql        # DDL: schemas e Volume no Unity Catalog
│   ├── 01_ingestao_api_volume.py         # Extração das APIs -> Landing Volume
│   ├── 02_bronze_ingestion.py            # JSON -> Delta Lake (Bronze)
│   ├── 03_silver_transformations.py      # Transformação, qualidade e MERGE (Silver)
│   └── 04_gold_analytics_governance.py   # Modelagem analítica, Delta e Governança (Gold)
├── docs/
│   ├── TASK_Encadeada.png                # DAG de tarefas encadeadas no Job
│   └── TAKS_Succeeded.png                # Execução concluída com sucesso
└── README.md
```

---

## 6. Como Executar

1. Importe os arquivos de `notebooks/` para o **Databricks Free Edition**.
2. Execute `00_setup_unity_catalog.sql` para criar os schemas (`landing`, `bronze`, `silver`, `gold`) e o Volume `raw_files`.
3. Em **Jobs & Pipelines**, crie o Job `pipeline_vulnerabilidade_climatica_medalhao` em computação **Serverless**:
   * **Parâmetros Globais:** `catalogo = workspace` | `dias_previsao = 5`
   * **Ordem de Dependência:** `01` → `02` → `03` → `04`
4. Acione **Run now**.

---

## 7. Evidências do Workflow

### DAG de Tarefas Encadeadas
![DAG do Workflow](docs/TASK_Encadeada.png)

### Execução Concluída (`Succeeded`)
![Execução Concluída](docs/TAKS_Succeeded.png)

### Dashboard AI/BI (Camada Gold)
![Dashboard Gold](docs/evidencia_dashboard_gold.png)