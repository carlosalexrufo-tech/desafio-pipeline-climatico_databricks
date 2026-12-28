# Databricks notebook source
import os
import json
import time
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ==============================================================================
# 1. OBSERVABILIDADE: Configuração centralizada de Logs
# Por que usar: Substitui o print() comum por registros com data, hora e nível
# de severidade (INFO, ERROR), essencial para auditar execuções em produção.
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(message)s",
    force=True
)
logger = logging.getLogger("IngestaoAPIVolume")

# ==============================================================================
# 2. PARAMETRIZAÇÃO DINÂMICA: Widgets do Databricks
# Por que usar: Evita valores fixos no código (hardcoded) e permite que o
# Databricks Workflows passe parâmetros dinamicamente em tempo de execução.
# ==============================================================================
dbutils.widgets.text("catalogo", "workspace", "1. Catálogo Unity Catalog")
dbutils.widgets.text("data_referencia", datetime.now().strftime("%Y-%m-%d"), "2. Data de Referência (YYYY-MM-DD)")
dbutils.widgets.text("dias_previsao", "5", "3. Dias de Previsão Climática")

CATALOGO = dbutils.widgets.get("catalogo")
DATA_REF = dbutils.widgets.get("data_referencia")
DIAS_PREVISAO = int(dbutils.widgets.get("dias_previsao"))

# Constrói o caminho particionado no Volume do Unity Catalog (ano=YYYY/mes=MM/dia=DD)
dt_obj = datetime.strptime(DATA_REF, "%Y-%m-%d")
PARTICAO_PATH = f"ano={dt_obj.year}/mes={dt_obj.month:02d}/dia={dt_obj.day:02d}"
BASE_VOLUME_PATH = f"/Volumes/{CATALOGO}/landing/raw_files"


# ==============================================================================
# 3. ARQUITETURA ORIENTADA A OBJETOS (POO): Cliente HTTP Resiliente
# Por que usar: Centraliza o controle de rede, timeout, rate-limiting e retries
# em uma classe base reutilizável por qualquer conector de API do projeto.
# ==============================================================================
class BaseAPIClient:
    """Cliente HTTP base com política de retentativas (Exponential Backoff) e Rate Limiting."""

    def __init__(self, retries: int = 3, backoff_factor: float = 1.0, rate_limit_sec: float = 0.25) -> None:
        self.rate_limit_sec = rate_limit_sec
        self.session = requests.Session()
        
        retry_strategy = Retry(
            total=retries,
            backoff_factor=backoff_factor,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def fetch_data(self, url: str, params: Optional[Dict[str, Any]] = None) -> Any:
        time.sleep(self.rate_limit_sec)  # Evita bloqueio por excesso de requisições (HTTP 429)
        response = self.session.get(url, params=params, timeout=15)
        response.raise_for_status()
        return response.json()


class IBGEExtractor(BaseAPIClient):
    """Extrator especializado na API de Localidades do IBGE."""

    # Capitais estratégicas cobrindo as 5 macrorregiões do Brasil
    CAPITAIS_ALVO: Dict[int, Dict[str, Any]] = {
        3550308: {"lat": -23.5505, "lon": -46.6333, "pop": 11451245},  # São Paulo - SP
        3304557: {"lat": -22.9068, "lon": -43.1729, "pop": 6211423},   # Rio de Janeiro - RJ
        5300108: {"lat": -15.7975, "lon": -47.8919, "pop": 2817068},   # Brasília - DF
        2304400: {"lat": -3.7172,  "lon": -38.5433, "pop": 2428678},   # Fortaleza - CE
        2927408: {"lat": -12.9714, "lon": -38.5014, "pop": 2418005},   # Salvador - BA
        3106200: {"lat": -19.9167, "lon": -43.9345, "pop": 2315560},   # Belo Horizonte - MG
        1302603: {"lat": -3.1190,  "lon": -60.0217, "pop": 2063547},   # Manaus - AM
        4106902: {"lat": -25.4284, "lon": -49.2733, "pop": 1773733},   # Curitiba - PR
        2611606: {"lat": -8.0476,  "lon": -34.8770, "pop": 1488920},   # Recife - PE
        4314902: {"lat": -30.0346, "lon": -51.2177, "pop": 1332570},   # Porto Alegre - RS
        1501402: {"lat": -1.4558,  "lon": -48.4902, "pop": 1303389},   # Belém - PA
        5208707: {"lat": -16.6869, "lon": -49.2648, "pop": 1437237},   # Goiânia - GO
    }

    def __init__(self) -> None:
        super().__init__()
        self.base_url = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"

    def extract(self) -> List[Dict[str, Any]]:
        logger.info("Iniciando extração da API do IBGE...")
        todos_municipios = self.fetch_data(self.base_url)
        selecionados = []

        for mun in todos_municipios:
            mun_id = mun.get("id")
            if mun_id in self.CAPITAIS_ALVO:
                geo = self.CAPITAIS_ALVO[mun_id]
                mun["latitude"] = geo["lat"]
                mun["longitude"] = geo["lon"]
                mun["populacao_estimada"] = geo["pop"]
                mun["data_extracao"] = DATA_REF
                selecionados.append(mun)

        logger.info(f"Extração IBGE concluída: {len(selecionados)} capitais selecionadas.")
        return selecionados


class OpenMeteoExtractor(BaseAPIClient):
    """Extrator especializado na API Meteorológica Open-Meteo."""

    def __init__(self) -> None:
        super().__init__()
        self.base_url = "https://api.open-meteo.com/v1/forecast"

    def extract_for_municipalities(self, municipios: List[Dict[str, Any]], forecast_days: int) -> List[Dict[str, Any]]:
        logger.info(f"Iniciando extração climática na Open-Meteo ({forecast_days} dias de previsão)...")
        registros_clima = []

        for mun in municipios:
            params = {
                "latitude": mun["latitude"],
                "longitude": mun["longitude"],
                "hourly": "temperature_2m,precipitation",
                "forecast_days": forecast_days,
                "timezone": "America/Sao_Paulo"
            }
            dados_clima = self.fetch_data(self.base_url, params=params)
            # Injeta a chave de relacionamento (municipio_id) para permitir o JOIN nas camadas seguintes
            dados_clima["municipio_id"] = mun["id"]
            dados_clima["data_extracao"] = DATA_REF
            registros_clima.append(dados_clima)

        logger.info(f"Extração Open-Meteo concluída: {len(registros_clima)} séries horárias coletadas.")
        return registros_clima


# ==============================================================================
# 4. PERSISTÊNCIA NA CAMADA LANDING (Unity Catalog Volume)
# ==============================================================================
def salvar_json_volume(dados: Any, entidade: str, nome_arquivo: str) -> str:
    diretorio_destino = f"{BASE_VOLUME_PATH}/{entidade}/{PARTICAO_PATH}"
    os.makedirs(diretorio_destino, exist_ok=True)
    
    caminho_completo = f"{diretorio_destino}/{nome_arquivo}"
    with open(caminho_completo, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False, indent=2)
        
    logger.info(f"Arquivo salvo com sucesso no Volume: {caminho_completo}")
    return caminho_completo


# Execução principal da etapa de Ingestão
ibge_extractor = IBGEExtractor()
dados_ibge = ibge_extractor.extract()
path_ibge = salvar_json_volume(dados_ibge, entidade="ibge_municipios", nome_arquivo="ibge_raw.json")

clima_extractor = OpenMeteoExtractor()
dados_clima = clima_extractor.extract_for_municipalities(dados_ibge, forecast_days=DIAS_PREVISAO)
path_clima = salvar_json_volume(dados_clima, entidade="openmeteo_clima", nome_arquivo="clima_raw.json")

print("\nIngestão finalizada com sucesso!")
print(f"Caminho IBGE : {path_ibge}")
print(f"Caminho Clima: {path_clima}")