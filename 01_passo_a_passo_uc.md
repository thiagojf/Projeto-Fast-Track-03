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
| **Radar Meteorológico** (cidades / lat-lon) | `raw_files.radar_meteorologico_cidades` | `bruto.radar_municipios_lat_long` | — (consumido direto no `consumo.dim_municipio` e no Pouso do Meteo) |
| **Radar Meteorológico** (alertas) | `raw_files.radar_meteorologico` | `bruto.alertas_radar_meteorologico` | `curado.alertas_radar_meteorologico` |

> Os dois fluxos do Radar ficam em **volumes separados** de propósito: `radar_meteorologico_cidades`
> guarda o array de cidades (lat/lon) e `radar_meteorologico` guarda os alertas. Assim um não
> contamina a leitura do outro.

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
CREATE VOLUME IF NOT EXISTS raw_files.radar_meteorologico_cidades;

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
- ✅ Volumes disponíveis: `raw_files.ibge`, `raw_files.meteo`, `raw_files.radar_meteorologico`, `raw_files.radar_meteorologico_cidades`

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
- [x] Volumes `raw_files.ibge`, `raw_files.meteo`, `raw_files.radar_meteorologico` e `raw_files.radar_meteorologico_cidades` prontos para receber JSONs
- [x] Contexto definido para o schema `bruto`

## ➡️ Próxima Etapa: Fase 2 (Pouso → Bruto → Curado → Consumo)

Notebooks por camada (em `dados_climaticos/<camada>/<api>/objetos/`):

| Camada | Notebook | Papel |
|---|---|---|
| **Pouso** | `nb_ingestao_municipios_ibge_pouso` | Consome `GET /localidades/municipios` (IBGE) → JSON em `raw_files.ibge` (5.571 municípios) |
| **Pouso** | `nb_ingestao_cidades_radar_meteorologico_pouso` | Consome `GET /cidades?uf=<UF>` em 27 chamadas (uma por UF) → JSON em `raw_files.radar_meteorologico_cidades` (5.571 cidades com lat/lon) |
| **Pouso** | `nb_ingestao_meteorologia_mateo_pouso` | Lê o JSON do Pouso Radar (lat/lon) e consulta `GET /v1/forecast` em lotes de 100 → JSON em `raw_files.meteo` |
| **Pouso** | `nb_alertas_radar_meteorologico_pouso` | Consome `GET /alertas` (Radar) → JSON em `raw_files.radar_meteorologico` |
| **Bruto** | `nb_municipios_ibge_json_bruto` | Lê JSON do IBGE → Delta `bruto.ibge_municipios` |
| **Bruto** | `nb_cidades_radar_meteorologico_bruto` | Lê JSON de cidades do Radar → Delta `bruto.radar_municipios_lat_long` |
| **Bruto** | `nb_dados_climatico_open_meteo_json_bruto` | Lê JSON do Meteo → Delta `bruto.meteo_dados_climaticos` |
| **Bruto** | `nb_alertas_radar_meteorologico_bruto` | Lê JSON de alertas do Radar → Delta `bruto.alertas_radar_meteorologico` |
| **Curado** | `nb_municipios_ibge_curado` | Flatten de structs + tipagem + dedup → `curado.municipios_ibge` |
| **Curado** | `nb_dados_climaticos_open_meteo_curado` | `arrays_zip` + `explode` + tipagem + qualidade + MERGE idempotente → `curado.meteo_dados_climaticos` |
| **Curado** | `nb_dados_climaticos_radar_meteorologico_curado` | `explode` de `descricao` + tipagem + dedup + MERGE idempotente → `curado.alertas_radar_meteorologico` |
| **Consumo** | `nb_br_municipios_ibge_consumo` (dim) | Dimensão de municípios (IBGE + lat/lon do Radar) |
| **Consumo** | `nd_calendario_consumo` | Dimensão de calendário |
| **Consumo** | `nb_dados_clima_municipio_consumo` | Fato clima por município/dia (Meteo + geografia) |
| **Consumo** | `nb_temperatura_media_estado_consumo` | Pergunta 1 — ranking de temperatura por estado |
| **Consumo** | `nb_chuva_acumulada_município_consumo` | Pergunta 2 — top 10 chuva acumulada por município |
| **Consumo** | `nb_comparacao_cidades_dia_consumo` | Pergunta 3 — comparação entre cidades, dia a dia |
| **Consumo** | `nb_resumo_regiao_consumo` | Pergunta 4 — resumo por região/estado (base do dashboard) |

Os notebooks de Pouso gravam o JSON cru no respectivo Volume (`raw_files.*`, em `ano/mes/dia`);
os de Bruto leem o dia mais recente e criam a tabela **Delta** já com os metadados de
auditoria (`dt_ingestao`, `nome_arquivo`, `data_modificacao_json`).
