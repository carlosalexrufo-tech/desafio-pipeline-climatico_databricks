# Databricks notebook source
# MAGIC %sql
# MAGIC -- 1. Seleciona o catálogo principal do seu ambiente Databricks Free Edition
# MAGIC -- (Se o seu catálogo tiver outro nome, como 'main', altere a palavra 'workspace' abaixo)
# MAGIC USE CATALOG workspace;
# MAGIC
# MAGIC -- 2. Cria os 4 esquemas (pastas) da Arquitetura Medalhão
# MAGIC CREATE SCHEMA IF NOT EXISTS landing
# MAGIC COMMENT 'Camada de aterrissagem para arquivos brutos extraídos das APIs REST';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze
# MAGIC COMMENT 'Camada Bronze: ingestão fiel dos dados brutos em formato Delta com metadados de auditoria';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS silver
# MAGIC COMMENT 'Camada Silver: dados limpos, tipados, desaninhados e deduplicados via Upsert';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS gold
# MAGIC COMMENT 'Camada Gold: tabelas analíticas modeladas para tomada de decisão e BI';
# MAGIC
# MAGIC -- 3. Cria o Volume dentro do esquema 'landing' para armazenar os arquivos JSON originais
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.landing.raw_files
# MAGIC COMMENT 'Armazenamento particionado (ano/mes/dia) dos arquivos JSON brutos do IBGE e Open-Meteo';
# MAGIC
# MAGIC -- 4. Confirma se todas as pastas e o Volume foram criados com sucesso
# MAGIC SHOW SCHEMAS IN workspace;
# MAGIC SHOW VOLUMES IN workspace.landing;