-- =================================================
-- FASE 1: Criação do Catálogo e Schemas do Unity Catalog
-- =================================================

-- 1. Criar catálogo se não existir
CREATE CATALOG IF NOT EXISTS dados_climaticos;

-- 2. Usar o catálogo recém-criado
USE CATALOG dados_climaticos;

-- 3. Criar schemas da arquitetura Medalhão
-- raw_files: armazenará os JSONs brutos (volumes)
-- bronze: tabelas Delta com dados brutos ingeridos
-- silver: tabelas Delta limpas, tipadas, desninhadas
-- gold: modelagem dimensional (fato/dimensão)
CREATE SCHEMA IF NOT EXISTS raw_files;
CREATE SCHEMA IF NOT EXISTS bruto;
CREATE SCHEMA IF NOT EXISTS curado;
CREATE SCHEMA IF NOT EXISTS consumo;

-- 4. Definir contexto de trabalho para o schema raw_files
USE SCHEMA raw_files;

-- 5. Criar Volumes para armazenamento de JSONs brutos
-- Estes volumes mapearão para diretórios no sistema de arquivos do Databricks
CREATE VOLUME IF NOT EXISTS raw_files.ibge;
CREATE VOLUME IF NOT EXISTS raw_files.meteo;
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico;
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico_cidades;

-- 6. Mover contexto para o schema bronze (trabalho padrão)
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
SELECT 'Volumes raw_files: ibge, meteo' AS volumes;
SELECT 'Tabelas Bruto: ibge, meteo (serão criadas)' AS tabelas_bronze;
SELECT 'Tabelas Curado: ibge, meteo (serão criadas)' AS tabelas_silver;
SELECT 'Tabelas Consumo: dimensional modeling (serão criadas)' AS tabelas_gold;