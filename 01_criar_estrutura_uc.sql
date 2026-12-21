-- =================================================
-- FASE 1: Criação do Catálogo e Schemas do Unity Catalog
-- =================================================

-- 1. Criar catálogo se não existir
CREATE CATALOG IF NOT EXISTS dados_climaticos;

-- 2. Usar o catálogo recém-criado
USE CATALOG dados_climaticos;

-- 3. Criar schemas da arquitetura Medalhão (nomenclatura em português)
-- raw_files -> Pouso  : armazena os JSONs crus (volumes), particionados ano/mes/dia
-- bruto     -> Bronze : tabelas Delta com dados brutos ingeridos + dt_ingestao
-- curado    -> Silver : tabelas Delta limpas, tipadas, desninhadas, deduplicadas
-- consumo   -> Gold   : modelagem dimensional (fato/dimensão) e perguntas de negócio
CREATE SCHEMA IF NOT EXISTS raw_files;
CREATE SCHEMA IF NOT EXISTS bruto;
CREATE SCHEMA IF NOT EXISTS curado;
CREATE SCHEMA IF NOT EXISTS consumo;

-- 4. Definir contexto de trabalho para o schema raw_files
USE SCHEMA raw_files;

-- 5. Criar Volumes para armazenamento de JSONs brutos (Pouso)
-- Estes volumes mapearão para diretórios no sistema de arquivos do Databricks
CREATE VOLUME IF NOT EXISTS raw_files.ibge;                          -- IBGE: municípios
CREATE VOLUME IF NOT EXISTS raw_files.meteo;                         -- Open-Meteo: previsão diária
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico;           -- Radar: alertas
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico_cidades;   -- Radar: cidades (lat/lon) por UF

-- 6. Mover contexto para o schema bruto (trabalho padrão)
USE SCHEMA bruto;

-- 7. (Opcional) Criar tabelas inicializadas como placeholder
-- As tabelas reais serão criadas durante a ingestão (Fases 2-3)
-- Mas podemos criar tabelas Delta "gerenciadas" vazias com metadados

-- =================================================
-- RESUMO DA ESTRUTURA CRIADA
-- =================================================
SELECT '📁 Estrutura Unity Catalog:' AS status;
SELECT 'Catálogo: dados_climaticos' AS catalogo;
SELECT 'Schemas: raw_files, bruto, curado, consumo' AS schemas;
SELECT 'Volumes raw_files: ibge, meteo, radar_meteorologico, radar_meteorologico_cidades' AS volumes;
SELECT 'Tabelas Bruto (criadas na Fase 2): ibge_municipios, meteo_dados_climaticos, radar_municipios_lat_long, alertas_radar_meteorologico' AS tabelas_bruto;
SELECT 'Tabelas Curado (criadas na Fase 3): municipios_ibge, meteo_dados_climaticos, alertas_radar_meteorologico' AS tabelas_curado;
SELECT 'Tabelas Consumo (criadas na Fase 4): dim_municipio, dim_data, fact_clima_municipio_dia + 4 tabelas de negócio' AS tabelas_consumo;