# 📋 Fase 1: Passo a Passo - Criação do Unity Catalog

## Instruções para execução no Databricks

### Acesso:
1. Abra o Databricks Workspace
2. Crie um novo notebook (ou use este: `01_criar_estrutura_uc.sql`)
3. Selecione o cluster associado à sua conta Free Edition

---

## 🗺️ Mapa da Arquitetura Medalhão (nomenclatura do projeto)

O catálogo usa a nomenclatura em **português**, alinhada às camadas do Medalhão:

| Camada Medalhão | Schema no UC | Tipo de armazenamento | Conteúdo |
|---|---|---|---|
| **Pouso / Raw** | `raw_files` | **Volumes** (arquivos JSON) | Payload cru das APIs, particionado `ano/mes/dia` |
| **Bruto / Bronze** | `bruto` | Tabelas **Delta** gerenciadas | JSON parseado + metadados de auditoria (`dt_ingestao`) |
| **Curado / Silver** | `curado` | Tabelas **Delta** gerenciadas | Tipagem, dedup, qualidade e upsert idempotente (MERGE) |
| **Consumo / Gold** | `consumo` | Tabelas **Delta** gerenciadas | Modelagem dimensional (fato/dimensão) + perguntas de negócio |

> ⚠️ **Atenção à nomenclatura:** o schema da camada Gold chama-se **`consumo`** (não `gold`).
> Todas as tabelas de consumo devem ser criadas como `dados_climaticos.consumo.<nome_tabela>`.

### Fontes de dados (3 APIs)

| API | Volume (Pouso) | Tabelas Bruto | Tabelas Curado |
|---|---|---|---|
| **IBGE** (municípios) | `raw_files.ibge` | `bruto.ibge_municipios` | `curado.municipios_ibge` |
| **Open-Meteo** (clima) | `raw_files.meteo` | `bruto.meteo_dados_climaticos` | `curado.meteo_dados_climaticos` |
| **Radar Meteorológico** (lat/lon) | `raw_files.radar_meteorologico` | `bruto.radar_municipios_lat_long` | — (usado no enriquecimento do Meteo) |
| **Radar Meteorológico** (alertas) | `raw_files.radar_meteorologico` | `bruto.alertas_radar_meteorologico` | `curado.alertas_radar_meteorologico` |

---

## Execução dos comandos SQL

### Passo 1: Criar catálogo, schemas e volumes
Copie e execute este bloco no seu notebook:

```sql
-- 1. Criar catálogo se não existir
CREATE CATALOG IF NOT EXISTS dados_climaticos;

-- 2. Usar o catálogo recém-criado
USE CATALOG dados_climaticos;

-- 3. Criar schemas da arquitetura Medalhão
--    raw_files -> Pouso   (Volumes com JSONs crus)
--    bruto     -> Bronze  (tabelas Delta com dados brutos ingeridos)
--    curado    -> Silver  (tabelas Delta limpas, tipadas, desninhadas)
--    consumo   -> Gold    (modelagem dimensional fato/dimensão)
CREATE SCHEMA IF NOT EXISTS raw_files;
CREATE SCHEMA IF NOT EXISTS bruto;
CREATE SCHEMA IF NOT EXISTS curado;
CREATE SCHEMA IF NOT EXISTS consumo;

-- 4. Definir contexto de trabalho para o schema raw_files
USE SCHEMA raw_files;

-- 5. Criar Volumes para armazenamento dos JSONs crus (Pouso)
CREATE VOLUME IF NOT EXISTS raw_files.ibge;
CREATE VOLUME IF NOT EXISTS raw_files.meteo;
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico;

-- 6. Mover contexto para o schema bruto (área de trabalho padrão)
USE SCHEMA bruto;
```

### Passo 2: Verificar a estrutura criada

```sql
-- Verificar catálogos disponíveis
SHOW CATALOGS;

-- Verificar schemas dentro de dados_climaticos
SHOW SCHEMAS IN CATALOG dados_climaticos;

-- Verificar volumes no schema raw_files
SHOW VOLUMES IN SCHEMA raw_files;
```

### Expected Output:
- ✅ Catálogo `dados_climaticos` criado
- ✅ Schemas listados: `raw_files`, `bruto`, `curado`, `consumo`
- ✅ Volumes disponíveis: `raw_files.ibge`, `raw_files.meteo`, `raw_files.radar_meteorologico`

---

## 📂 Padrão de gravação no Pouso (Volumes)

Todo arquivo JSON cru é gravado em:

```
/Volumes/dados_climaticos/raw_files/<volume>/<ano>/<mes>/<dia>/<arquivo>.json
```

O particionamento `ano/mes/dia` é feito no próprio notebook de ingestão (Pouso), o que
permite **reprocessar um dia específico** sem varrer o volume inteiro.

---

## 🎯 Entregável da Fase 1:
- [x] Catálogo `dados_climaticos` criado no Unity Catalog
- [x] Schemas `raw_files`, `bruto`, `curado`, `consumo` definidos
- [x] Volumes `raw_files.ibge`, `raw_files.meteo` e `raw_files.radar_meteorologico` prontos para receber JSONs
- [x] Contexto definido para o schema `bruto`

## ➡️ Próxima Etapa: Fase 2

**Fase 2: Ingestão Pouso → Bruto**, com um notebook por fonte:

1. `nb_ingestao_municipios_ibge_pouso` — consome `GET /localidades/municipios` do IBGE
2. `nb_ingestao_meteorologia_mateo_pouso` — consome `GET /v1/forecast` do Open-Meteo
3. `nb_ingestao_municipios_radar_meteorologico_bruto` — resolve lat/lon via código IBGE (Radar)
4. `nb_alertas_radar_meteorologico_pouso` — consome os alertas do Radar

Cada fonte grava o JSON cru no respectivo Volume (`raw_files.*`) e, na sequência, cria a
tabela **Delta** correspondente em `bruto`, já com os metadados de auditoria
(`dt_ingestao`).
