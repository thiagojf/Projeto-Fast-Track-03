# Projeto Analítico Climático — Dados Climáticos do Brasil

## Visão Geral

Este projeto tem como objetivo construir uma plataforma analítica de dados climáticos utilizando arquitetura Medalhão (**Pouso/Raw → Bruto/Bronze → Curado/Silver → Consumo/Gold**) desenvolvida no Databricks com PySpark e Spark SQL, a partir de dados públicos de três APIs: **IBGE** (municípios), **Radar Meteorológico** (cidades com coordenadas e alertas) e **Open-Meteo** (previsão do tempo para os próximos 7 dias).

O projeto contempla ingestão, tratamento, modelagem dimensional e disponibilização de tabelas analíticas para consumo em ferramentas de Business Intelligence, Analytics e Data Science, atendendo a 4 perguntas de negócio sobre o clima nos municípios brasileiros.

---

## Arquitetura do Projeto

```text
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                         CATÁLOGO UNITY CATALOG: dados_climaticos                   │
│                                                                                     │
│  ┌───────────────────────┐   ┌───────────────────────┐   ┌───────────────────────┐  │
│  │  raw_files (Pouso)    │   │  bruto (Bronze)       │   │  curado (Silver)      │  │
│  │  UC Volumes (JSON)    │──▶│  Delta gerenciado     │──▶│  Delta gerenciado     │  │
│  │  ano/mes/dia          │   │  JSON + auditoria     │   │  tipagem, dedup,      │  │
│  │  payload cru das APIs │   │  snapshot do dia      │   │  qualidade e MERGE    │  │
│  └───────────────────────┘   └───────────────────────┘   └───────────┬───────────┘  │
│                                                                       │              │
│                                                           ┌───────────▼───────────┐  │
│                                                           │  consumo (Gold)       │  │
│                                                           │  Delta gerenciado     │  │
│                                                           │  fato/dimensões +     │  │
│                                                           │  4 perguntas negócio  │  │
│                                                           └───────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

| Camada Medalhão | Schema no UC | Tipo de armazenamento | Conteúdo |
|---|---|---|---|
| **Pouso / Raw** | `raw_files` | **Volumes** (arquivos JSON) | Payload cru das APIs, particionado `ano/mes/dia` |
| **Bruto / Bronze** | `bruto` | Tabelas **Delta** gerenciadas | JSON parseado + metadados de auditoria (`dt_ingestao`) |
| **Curado / Silver** | `curado` | Tabelas **Delta** gerenciadas | Tipagem, dedup, qualidade e upsert idempotente (MERGE) |
| **Consumo / Gold** | `consumo` | Tabelas **Delta** gerenciadas | Modelagem dimensional (fato/dimensão) + perguntas de negócio |

> ⚠️ **Atenção à nomenclatura:** o schema da camada Gold chama-se **`consumo`** (não `gold`). Todas as tabelas de consumo são criadas como `dados_climaticos.consumo.<nome_tabela>`.

---

## Tecnologias Utilizadas

| Tecnologia | Finalidade |
|---|---|
| Databricks (Free Edition) | Plataforma principal de processamento |
| PySpark | Ingestão e transformações |
| Spark SQL | Modelagem dimensional e analytics |
| Delta Lake | Armazenamento transacional |
| Unity Catalog | Governança de dados (catálogo, schemas e volumes) |
| API IBGE | Fonte de dados de municípios |
| API Radar Meteorológico | Fonte de cidades (lat/lon) e alertas |
| API Open-Meteo | Fonte de previsão climática |
| AI/BI Dashboard | Consumo analítico (opcional) |

---

## Fontes de Dados / Endpoints

| API | Endpoint | Finalidade | Camada |
|---|---|---|---|
| IBGE | `GET /servicodados.ibge.gov.br/api/v1/localidades/municipios` (paginado, 1000/página) | Cadastro dos 5.571 municípios | Pouso (`raw_files.ibge`) |
| Radar Meteorológico | `GET /api/v1/cidades?uf=<UF>` (27 chamadas, uma por UF) | Cidades com latitude/longitude (5.571) | Pouso (`raw_files.radar_meteorologico_cidades`) |
| Radar Meteorológico | `GET /api/v1/alertas` | Alertas meteorológicos vigentes | Pouso (`raw_files.radar_meteorologico`) |
| Open-Meteo | `GET /v1/forecast` (multi-location, lotes de 100) | Previsão diária 7 dias: temp. máx/mín, chuva, vento e weather code | Pouso (`raw_files.meteo`) |

### Volume → Tabela por API

| API | Volume (Pouso) | Tabela Bruto | Tabela Curado |
|---|---|---|---|
| **IBGE** | `raw_files.ibge` | `bruto.ibge_municipios` | `curado.municipios_ibge` |
| **Open-Meteo** | `raw_files.meteo` | `bruto.meteo_dados_climaticos` | `curado.meteo_dados_climaticos` |
| **Radar** (cidades / lat-lon) | `raw_files.radar_meteorologico_cidades` | `bruto.radar_municipios_lat_long` | — (consumido direto no `consumo.br_municipios_ibge`) |
| **Radar** (alertas) | `raw_files.radar_meteorologico` | `bruto.alertas_radar_meteorologico` | `curado.alertas_radar_meteorologico` |

> Os dois fluxos do Radar ficam em **volumes separados** de propósito: `radar_meteorologico_cidades` guarda o array de cidades (lat/lon) e `radar_meteorologico` guarda os alertas, evitando que um contamine a leitura do outro.

---

## Arquitetura Medalhão

### Dimensões

* `br_municipios_ibge` — dimensão de municípios (IBGE + lat/lon do Radar)
* `calendrario` — dimensão de calendário (dim_data)

### Fatos

* `clima_municipio_dia` — fato clima por município e dia

### Perguntas de Negócio (tabelas analíticas)

* `temperatura_media_estado`
* `top10_chuva_acumulada_municipio`
* `comparacao_municipios_periodo`
* `clima_resumo_regiao`

---

## Camada Pouso (Raw)

### Padrão de gravação

Todo arquivo JSON cru é gravado no respectivo Volume do Unity Catalog em:

```text
/Volumes/dados_climaticos/raw_files/<volume>/<ano>/<mes>/<dia>/<arquivo>.json
```

O particionamento `ano/mes/dia` é feito no próprio notebook de ingestão, o que permite reprocessar um dia específico sem varrer o volume inteiro. Os nomes de arquivo são **fixos por dia** (sem timestamp) — reexecuções no mesmo dia sobrescrevem o snapshot diário.

### Principais notebooks

#### IBGE — `nb_ingestao_municipios_ibge_pouso`

* Consome a API do IBGE com paginação (1000 registros por página) e proteção contra API que ignora paginação / loop infinito (`MAX_PAGINAS`).
* Retry progressivo em erros HTTP (429) e de rede.
* Preserva o retorno original da API em `raw_files.ibge/.../municipios_ibge.json` (5.571 municípios).

#### Radar cidades — `nb_ingestao_cidades_radar_meteorologico_pouso`

* Consulta `GET /api/v1/cidades?uf=<UF>` para as 27 UFs (uma chamada por UF), consolidando todas as cidades em `raw_files.radar_meteorologico_cidades/.../cidades_radar.json`.
* Retry com backoff e asserts antes de salvar: nenhuma UF com falha, 5.571 cidades, 27 UFs e códigos IBGE únicos. Se qualquer validação falhar, nada é gravado.

#### Open-Meteo — `nb_ingestao_meteorologia_mateo_pouso`

* Lê o JSON do Pouso Radar diretamente do volume (lat/lon), garantindo autonomia do Pouso em relação à camada Bruto.
* Consulta a Open-Meteo em **lotes de 100 municípios** (multi-location), respeitando os limites do plano gratuito.
* Retry com backoff exponencial e `Retry-After` em 429; erros esgotados levantam exceção.
* **Checkpoint incremental**: cada lote é gravado em `raw_files.meteo/{ano}/{mes}/{dia}/lote_XXX_de_YYY_ZZ_Meteo_Clima.json`; reexecuções no mesmo dia retomam apenas checkpoints completos e válidos.

#### Radar alertas — `nb_alertas_radar_meteorologico_pouso`

* Consome `GET /api/v1/alertas` com retry e grava a resposta original em `raw_files.radar_meteorologico/.../alertas_radar.json`.

---

## Camada Bruto (Bronze)

### Principais tabelas

#### Municípios

* `bruto.ibge_municipios` — JSON do IBGE, com structs aninhados preservados

#### Radar (cidades)

* `bruto.radar_municipios_lat_long` — cidades do Radar com latitude/longitude

#### Clima

* `bruto.meteo_dados_climaticos` — lotes da Open-Meteo com struct `daily` (arrays de 7 dias por município)

#### Alertas

* `bruto.alertas_radar_meteorologico` — resposta da API de alertas com array `alertas`

### Auditoria

Todas as tabelas Bruto leem o **dia mais recente** do volume (`recursiveFileLookup`, `multiLine`, `inferSchema`) com escrita `overwrite` e armazenam:

* `dt_ingestao` — timestamp da ingestão na camada Bruto
* `nome_arquivo` — arquivo JSON de origem (`_metadata.file_name`)
* `data_modificacao_json` — data de modificação do arquivo (`_metadata.file_modification_time`)

---

## Camada Curado (Silver)

### Principais transformações

#### Municípios — `curado.municipios_ibge`

* `flatten_struct` recursivo: desnormaliza todos os `STRUCT`s aninhados em colunas planas.
* Tipagem das colunas e renomeação para o padrão do projeto (`codigo_ibge`, `municipio`, `sigla_estado`, `estado`, `regiao_brasil`, `mesorregiao`, `microrregiao`, etc.).
* Deduplicação por `codigo_ibge`.
* Estratégia de `overwrite` (snapshot da fonte — sem SCD2).

#### Clima — `curado.meteo_dados_climaticos`

* `arrays_zip` + `explode` das colunas de array do struct `daily`: cada município (7 dias) vira 7 linhas — **5.571 × 7 = 38.997 registros**.
* Tipagem: `data` via `to_date`, temperaturas/chuva/vento como `double`, `codigo_clima` como `integer`.
* Regras de qualidade:

| Regra | Descrição |
|---|---|
| `codigo_clima BETWEEN 0 AND 99` | Range WMO válido |
| `temp_max >= temp_min` | Evita erro de sensor |
| `chuva_mm >= 0` e `vento_kmh >= 0` | Valores não negativos |
| `temp_max`/`temp_min BETWEEN -10 AND 50` | Faixa plausível para o Brasil |

* Deduplicação por `(codigo_ibge, data)`, mantendo o registro com maior `dt_ingestao`.
* **MERGE idempotente** por `(codigo_ibge, data)` — primeira execução cria a Delta; próximas fazem upsert.

#### Alertas — `curado.alertas_radar_meteorologico`

* `explode` do array `alertas`, depois `explode` de `geocodes`: cada município afetado vira uma linha com os atributos do alerta.
* Tipagem: `codigo_ibge` integer, `inicio`/`fim` timestamp, strings para evento/severidade/descrição.
* Mapeamento `instrucoes` → `descricao`.
* Deduplicação por chave de negócio `(codigo_ibge, evento, inicio, descricao)`.
* **MERGE idempotente** com `coalesce(target.descricao, '') = coalesce(source.descricao, '')` (null-safe).

> A tabela de cidades do Radar (lat/lon) não tem versão Curado: é consumida diretamente do Bruto na dimensão de municípios do Consumo.

---

## Camada Consumo (Gold)

Toda a camada é implementada em **Spark SQL**.

### Módulo 1 — Modelagem Dimensional

Status: ✅ Entregue

Tabelas:

* `consumo.br_municipios_ibge` — dimensão de municípios: geografia do IBGE (`codigo_ibge`, `municipio`, `sigla_estado`, `estado`, `regiao_brasil`, `mesorregiao`, `microrregiao`) enriquecida com coordenadas do Radar (`latitude`, `longitude`, `capital`) via `inner join` e `ROW_NUMBER` para garantir unicidade.
* `consumo.clima_municipio_dia` — fato clima por município/dia: `codigo_ibge`, `data`, `temp_max`, `temp_min`, `temp_medio`, `chuva_mm`, `vento_kmh`, `codigo_clima`, `latitude`, `longitude`, `sigla_estado`, `estado`, `regiao_brasil`.
* `consumo.calendrario` — dimensão de calendário (`dim_data`): datas geradas de `MIN(data)` a `MAX(data)` da fato, com ano, mês, `nome_mes`, trimestre, semana do ano, dia da semana, `fim_de_semana`, `dia_util`, `inicio_mes`, `fim_mes`.

### Módulo 2 — Perguntas de Negócio

Status: ✅ Entregue

#### Pergunta 1 — Ranking de temperatura por estado

> Qual estado brasileiro apresenta a maior temperatura média prevista para os próximos 7 dias, e como os 27 estados se ordenam nesse ranking?

Tabela: `consumo.temperatura_media_estado`

Indicadores:

* Temperatura média por estado (`AVG(temp_medio)`)
* Quantidade de municípios por estado
* Ranking por temperatura média (`RANK()` decrescente) — 27 estados

#### Pergunta 2 — Top 10 chuva acumulada por município

> Quais 10 municípios terão o maior volume de chuva acumulada nos próximos 7 dias?

Tabela: `consumo.top10_chuva_acumulada_municipio`

Indicadores:

* Posição no ranking
* Chuva acumulada (`SUM(chuva_mm)`) — 10 municípios
* Temperatura média do período

#### Pergunta 3 — Comparação entre cidades, dia a dia

> Comparando duas cidades escolhidas, como temperatura e chuva se comportam lado a lado ao longo dos 7 dias?

Tabela: `consumo.comparacao_municipios_periodo`

Indicadores:

* Temperatura média diária de São Paulo e Rio de Janeiro (pivot por dia)
* Chuva diária de São Paulo e Rio de Janeiro
* 7 dias de comparação

#### Pergunta 4 — Resumo por região

> Como as 5 regiões brasileiras se resumem em clima — temperatura média, chuva total e cobertura de municípios — e como isso se distribui por estado?

Tabela: `consumo.clima_resumo_regiao`

Indicadores:

* `ROLLUP` por região e estado — 27 estados + 5 regiões + 1 total (33 linhas)
* Coluna `nivel` (`Estado`, `Região` ou `Total geral`) e substituição dos `NULL` do `ROLLUP` por rótulos (`regiao_brasil = Brasil`, `sigla_estado = Todas`) para consumo direto no dashboard
* Temperatura média, máxima e mínima
* Chuva total (`SUM(chuva_mm)`)
* Quantidade de municípios e quantidade de municípios com chuva (`chuva_mm > 0`)

---

## Principais Indicadores

### Temperatura média

```text
temp_medio = (temp_max + temp_min) / 2
```

### Chuva acumulada

```text
chuva_acumulada_mm = SUM(chuva_mm)
```

### Ranking de temperatura

```text
RANK() OVER (ORDER BY AVG(temp_medio) DESC)
```

### Cobertura de municípios com chuva

```text
COUNT(DISTINCT CASE WHEN chuva_mm > 0 THEN codigo_ibge END)
```

---

## Validação / Resultados Esperados

| Tabela | Registros esperados |
|---|---|
| `curado.municipios_ibge` | 5.571 |
| `bruto.radar_municipios_lat_long` | 5.571 |
| `curado.meteo_dados_climaticos` | 38.997 (5.571 × 7) |
| `consumo.br_municipios_ibge` | 5.571 |
| `consumo.clima_municipio_dia` | 38.997 |
| `consumo.calendrario` | 7 (dias do período) |
| `consumo.temperatura_media_estado` | 27 |
| `consumo.top10_chuva_acumulada_municipio` | 10 |
| `consumo.comparacao_municipios_periodo` | 7 |
| `consumo.clima_resumo_regiao` | 33 |

---

## Estratégia de Persistência

O projeto utiliza três estratégias:

#### OVERWRITE

Utilizado em snapshots e tabelas derivadas:

* **Pouso**: nomes fixos por dia — reexecução no mesmo dia sobrescreve o JSON do volume.
* **Bruto**: todas as tabelas são `overwrite` do snapshot do dia mais recente.
* **Curado IBGE** (`curado.municipios_ibge`): a fonte é um cadastro completo; cada execução representa o estado completo (snapshot).
* **Consumo**: tabelas derivadas são reconstruídas via `CREATE OR REPLACE TABLE`.
* **Curado Alertas / Meteo — primeira execução**: criação da tabela Delta.

#### MERGE (UPSERT)

Utilizado em entidades transacionais ou passíveis de atualização:

* `curado.meteo_dados_climaticos` — chave `(codigo_ibge, data)`
* `curado.alertas_radar_meteorologico` — chave `(codigo_ibge, evento, inicio, descricao)` com `coalesce(descricao, '')`

Objetivos:

* Evitar duplicidade
* Garantir idempotência
* Permitir reprocessamentos

#### CHECKPOINT

Utilizado na ingestão Open-Meteo (Pouso):

* Cada lote é gravado imediatamente no volume.
* Reexecuções no mesmo dia reaproveitam apenas checkpoints completos e válidos.
* Lotes incompletos ou corrompidos são reconsultados.

---

## Decisões Arquiteturais

### Delta Lake

Escolhido para:

* ACID Transactions
* Versionamento (Time Travel)
* Performance (`OPTIMIZE`)
* Compatibilidade com Databricks

### Unity Catalog

* Catálogo único `dados_climaticos` com schemas `raw_files`, `bruto`, `curado` e `consumo`.
* Volumes para o Pouso: `ibge`, `meteo`, `radar_meteorologico` e `radar_meteorologico_cidades`.

### Pouso autocontido

O Pouso Open-Meteo lê as coordenadas diretamente do JSON do Pouso Radar (volume `radar_meteorologico_cidades`), sem depender da camada Bruto. Isso mantém o Pouso independente e permite encadear as camadas em sequência.

### Radar cidades por UF

Em vez de 5.571 chamadas (uma por município), a ingestão do Radar consulta `GET /api/v1/cidades?uf=<UF>` em 27 chamadas (uma por UF), reduzindo drasticamente o volume de requisições.

### Arquitetura Pouso → Bruto → Curado → Consumo

Separação clara entre:

* Ingestão (payload cru preservado)
* Tratamento (tipagem, deduplicação, qualidade)
* Consumo analítico (modelagem dimensional e perguntas de negócio)

### Overwrite no Curado IBGE

Como o IBGE fornece o cadastro completo de municípios e o projeto não adota SCD2, o Curado IBGE é reconstruído integralmente a cada execução.

### Spark SQL no Consumo

As tabelas da camada Gold são criadas inteiramente via `spark.sql`, com modelagem dimensional e tabelas já no grão final de consumo.

---

## Estrutura de Diretórios

```text
Databricks_REST_API
│
├── 01_criar_estrutura_uc.sql
├── 01_passo_a_passo_uc.md
│
├── dados_climaticos/
│   ├── raw_pouso/
│   │   ├── nb_ORQUESTRADOR_PADRAO_pouso.ipynb
│   │   ├── api_ibge/objetos/
│   │   │   └── nb_ingestao_municipios_ibge_pouso.ipynb
│   │   ├── api_open-meteo/objetos/
│   │   │   └── nb_ingestao_meteorologia_mateo_pouso.ipynb
│   │   └── api_rada_rmeteorologico/objetos/
│   │       ├── nb_ingestao_cidades_radar_meteorologico_pouso.ipynb
│   │       └── nb_alertas_radar_meteorologico_pouso.ipynb
│   │
│   ├── bruto/
│   │   ├── nb_ORQUESTRADOR_PADRAO_bruto.ipynb
│   │   ├── api_ibge/objetos/
│   │   │   └── nb_municipios_ibge_json_bruto.ipynb
│   │   ├── api_open-meteo/objetos/
│   │   │   └── nb_dados_climatico_open_meteo_json_bruto.ipynb
│   │   └── api_rada_rmeteorologico/objetos/
│   │       ├── nb_cidades_radar_meteorologico_bruto.ipynb
│   │       └── nb_alertas_radar_meteorologico_bruto.ipynb
│   │
│   ├── curado/
│   │   ├── nb_ORQUESTRADOR_PADRAO_curado.ipynb
│   │   ├── api_ibge/objetos/
│   │   │   └── nb_municipios_ibge_curado.ipynb
│   │   ├── api_open-meteo/objetos/
│   │   │   └── nb_dados_climaticos_open_meteo_curado.ipynb
│   │   └── api_rada_rmeteorologico/objetos/
│   │       └── nb_dados_climaticos_radar_meteorologico_curado.ipynb
│   │
│   ├── consumo/
│   │   ├── nb_ORQUESTRADOR_PADRAO_consumo.ipynb
│   │   └── objetos/
│   │       ├── nb_br_municipios_ibge_consumo.ipynb
│   │       ├── nb_dados_clima_municipio_consumo.ipynb
│   │       ├── nd_calendario_consumo.ipynb
│   │       ├── nb_temperatura_media_estado_consumo.ipynb
│   │       ├── nb_chuva_acumulada_município_consumo.ipynb
│   │       ├── nb_comparacao_cidades_dia_consumo.ipynb
│   │       └── nb_resumo_regiao_consumo.ipynb
│   │
│   ├── governanca/
│   │   ├── 02_governanca_delta.ipynb
│   │   ├── nb_governanca_comments_uc.ipynb
│   │   └── nb_governanca_optimize_zorder.ipynb
│   │
│   └── job/
│       └── Job_Projeto_Fast_Track_T3.py
│
└── README.md
```

---

## Ordem de Execução dos Notebooks

Cada camada possui um notebook orquestrador (`nb_ORQUESTRADOR_PADRAO_<camada>`) que executa os notebooks da camada em sequência, na ordem abaixo, via `dbutils.notebook.run`. A ordem também vale para execução manual dos notebooks.

### Pouso

1. `nb_ingestao_cidades_radar_meteorologico_pouso` (deve rodar antes do Open-Meteo, que lê as coordenadas do seu JSON)
2. `nb_ingestao_municipios_ibge_pouso`
3. `nb_ingestao_meteorologia_mateo_pouso`
4. `nb_alertas_radar_meteorologico_pouso`

### Bruto

1. `nb_cidades_radar_meteorologico_bruto`
2. `nb_municipios_ibge_json_bruto`
3. `nb_dados_climatico_open_meteo_json_bruto`
4. `nb_alertas_radar_meteorologico_bruto`

### Curado

1. `nb_municipios_ibge_curado`
2. `nb_dados_climaticos_open_meteo_curado`
3. `nb_dados_climaticos_radar_meteorologico_curado`

### Consumo

1. `nb_br_municipios_ibge_consumo` (dimensão de municípios)
2. `nb_dados_clima_municipio_consumo` (fato clima por município/dia)
3. `nd_calendario_consumo` (dimensão de calendário — lê `MIN/MAX(data)` da fato, deve rodar após a fato)
4. `nb_temperatura_media_estado_consumo` (pergunta 1)
5. `nb_chuva_acumulada_município_consumo` (pergunta 2)
6. `nb_comparacao_cidades_dia_consumo` (pergunta 3)
7. `nb_resumo_regiao_consumo` (pergunta 4)

### Governança (5ª task do Workflow)

8. `nb_governanca_optimize_zorder` — executa `OPTIMIZE` + `ZORDER BY` nas tabelas Delta após a conclusão da camada Consumo (task `Governanca_OPTIMIZE_e_ZORDER_BY`, com `Depends on: Carga_Consumo`).

---

## Orquestração — Workflow (Job)

O pipeline completo é orquestrado por um Job do Databricks Workflows com **5 tasks encadeadas** (cada task depende da anterior):

```text
Carga_Pouso → Carga_Bruto → Carga_Curado → Carga_Consumo → Governanca_OPTIMIZE_e_ZORDER_BY
```

| Task | Notebook executado | Depende de |
|---|---|---|
| `Carga_Pouso` | `raw_pouso/nb_ORQUESTRADOR_PADRAO_pouso` | — |
| `Carga_Bruto` | `bruto/nb_ORQUESTRADOR_PADRAO_bruto` | `Carga_Pouso` |
| `Carga_Curado` | `curado/nb_ORQUESTRADOR_PADRAO_curado` | `Carga_Bruto` |
| `Carga_Consumo` | `consumo/nb_ORQUESTRADOR_PADRAO_consumo` | `Carga_Curado` |
| `Governanca_OPTIMIZE_e_ZORDER_BY` | `governanca/nb_governanca_optimize_zorder` | `Carga_Consumo` |

Configuração do Job:

* **Nome:** `Job Projeto-Fast-Track-T3`
* **Definição (Databricks SDK):** `dados_climaticos/job/Job_Projeto_Fast_Track_T3.py`
* **Agendamento:** diário às 12:30 (timezone `America/Sao_Paulo`), trigger `UNPAUSED`
* **Fila:** habilitada (`queue.enabled = true`)
* **Performance target:** `PERFORMANCE_OPTIMIZED`

As tasks chamam os notebooks orquestradores de cada camada, que executam os notebooks de objetos em sequência via `dbutils.notebook.run`.

---

## Governança (Unity Catalog e Delta Lake)

### Comentários de tabelas e colunas (Unity Catalog)

* **14 tabelas** comentadas (4 Bruto + 3 Curado + 7 Consumo), totalizando **142 colunas** com comentários de negócio no Unity Catalog.
* Os comandos `COMMENT ON TABLE ... IS '...'` e `COMMENT ON TABLE ... COLUMN (col IS '...', ...)` ficam **ao final de cada notebook de origem** — assim o comentário é gravado/atualizado junto com a tabela a cada execução do pipeline (inclusive nas tabelas do Consumo, recriadas com `CREATE OR REPLACE TABLE`).
* A camada Pouso (`raw_files`) é composta por Volumes com JSON cru, sem tabelas/colunas Delta — não recebe comentários.
* `dados_climaticos/governanca/nb_governanca_comments_uc.ipynb` é a versão centralizada de referência dos textos (não faz parte do Workflow, pois os comentários já estão embutidos nos notebooks de origem).
* A sintaxe `COMMENT ON TABLE ... COLUMN (...)` requer Databricks Runtime 16.4+ / Databricks SQL; em runtime anterior, usar `ALTER TABLE ... ALTER COLUMN ... COMMENT '...'` por coluna.

### OPTIMIZE + ZORDER BY

* Executado pela 5ª task `Governanca_OPTIMIZE_e_ZORDER_BY` (`dados_climaticos/governanca/nb_governanca_optimize_zorder.ipynb`), sempre após a camada Consumo.
* **10 tabelas** recebem `OPTIMIZE` (8 com `ZORDER BY`): Curado Meteo `(codigo_ibge, data)`, Curado IBGE `(codigo_ibge, sigla_estado)`, Curado Alertas `(codigo_ibge, evento)`, Consumo `clima_municipio_dia` `(codigo_ibge, data)`, Consumo `br_municipios_ibge` `(codigo_ibge, sigla_estado)`, Consumo `calendrario` `(data)`, Bruto Meteo `(ibge)` e Bruto Radar lat/long `(ibge)`; Bruto IBGE e Bruto Alertas recebem apenas `OPTIMIZE`.
* As 4 tabelas analíticas (7 a 33 linhas) não recebem comando de manutenção.
* O notebook registra evidência **antes/depois** via `DESCRIBE DETAIL` (`numFiles`, `sizeInBytes`) e as métricas retornadas por cada `OPTIMIZE`. No volume atual do projeto o efeito prático é pequeno (tabelas pequenas/recém-criadas); o recurso está implementado e demonstrado.
* Como `consumo.*` é recriada via `CREATE OR REPLACE TABLE` a cada execução, o `OPTIMIZE`/`ZORDER` é reaplicado após o Consumo em todo run do Workflow.

### Time Travel e histórico de versões

* `dados_climaticos/governanca/02_governanca_delta.ipynb` é um **runbook manual** (não faz parte do Workflow): `DESCRIBE HISTORY`, consultas `VERSION AS OF` e `TIMESTAMP AS OF`, comparação versão 0 x atual, prova de idempotência com `EXCEPT` nas colunas de negócio e `SHOW TBLPROPERTIES`.
* O `RESTORE` está documentado e comentado — é uma ação manual de contingência para restaurar uma tabela quando necessário, nunca automática no pipeline.
* Retenção padrão do Delta: log de transações por 30 dias e arquivos de dados para Time Travel por 7 dias; o projeto não executa `VACUUM`.

---

## Dashboard (AI/BI)

O dashboard **Dados Climáticos** (Databricks SQL / AI/BI) consome as tabelas da camada `consumo` e apresenta as 4 perguntas de negócio:

* **Top 10 chuva acumulada por município** — `consumo.top10_chuva_acumulada_municipio`
* **Ranking de temperatura por estado** — `consumo.temperatura_media_estado`
* **Resumo por região** — `consumo.clima_resumo_regiao` (compara cada região com o total `Brasil` usando a coluna `nivel`)
* **Comparação entre cidades, dia a dia** — `consumo.comparacao_municipios_periodo`

O dashboard reflete a foto do último run do Job (previsão dos próximos 7 dias a partir da última carga). Para atualizar, basta executar o Job e atualizar o dashboard.

---

## Desafios Técnicos

Os principais desafios enfrentados durante o desenvolvimento foram:

- Paginação da API do IBGE (limite de 1000 registros por página e proteção contra API que ignora paginação)
- Limites de rate da Open-Meteo (429 com `Retry-After`), resolvidos com multi-location em lotes de 100 + backoff exponencial + checkpoint
- Redução de 5.571 chamadas para 27 chamadas no Radar (uma por UF)
- Dados semi-estruturados (structs e arrays aninhados) — `flatten_struct`, `arrays_zip` + `explode`
- Tipagem, qualidade e deduplicação dos dados
- Idempotência e reprocessamento (MERGE, `coalesce` null-safe, overwrite de snapshots)
- Nomenclatura em português alinhada às camadas do Medalhão
- Governança de dados com Unity Catalog

---

## Dicionário de Dados

### consumo.br_municipios_ibge

| Coluna | Tipo | Descrição |
|---|---|---|
| codigo_ibge | BIGINT | Código IBGE do município (chave) |
| municipio | STRING | Nome do município |
| sigla_estado | STRING | Sigla da UF |
| estado | STRING | Nome do estado |
| regiao_brasil | STRING | Nome da região do Brasil |
| mesorregiao | STRING | Mesorregião IBGE |
| microrregiao | STRING | Microrregião IBGE |
| latitude | DOUBLE | Latitude (Radar Meteorológico) |
| longitude | DOUBLE | Longitude (Radar Meteorológico) |
| capital | BOOLEAN | Indica se o município é capital |

### consumo.clima_municipio_dia

| Coluna | Tipo | Descrição |
|---|---|---|
| codigo_ibge | STRING | Código IBGE do município |
| data | DATE | Data da previsão |
| temp_max | DOUBLE | Temperatura máxima (°C) |
| temp_min | DOUBLE | Temperatura mínima (°C) |
| temp_medio | DOUBLE | Temperatura média: `(temp_max + temp_min) / 2` |
| chuva_mm | DOUBLE | Precipitação acumulada (mm) |
| vento_kmh | DOUBLE | Vento máximo (km/h) |
| codigo_clima | INT | Código WMO do clima |
| latitude | DOUBLE | Latitude |
| longitude | DOUBLE | Longitude |
| sigla_estado | STRING | Sigla da UF |
| estado | STRING | Nome do estado |
| regiao_brasil | STRING | Nome da região do Brasil |

### consumo.calendrario

| Coluna | Tipo | Descrição |
|---|---|---|
| data | DATE | Data (chave da dimensão) |
| ano | INT | Ano |
| mes | INT | Mês |
| ano_mes | INT | Ano * 100 + mês |
| nome_mes | STRING | Nome do mês em português |
| dia | INT | Dia do mês |
| dia_semana | INT | Dia da semana (1 = domingo) |
| nome_dia_semana | STRING | Nome do dia da semana em português |
| trimestre | INT | Trimestre |
| semana_ano | INT | Semana do ano |
| fim_de_semana | BOOLEAN | Sábado ou domingo |
| dia_util | BOOLEAN | Segunda a sexta |
| inicio_mes | DATE | Primeiro dia do mês |
| fim_mes | DATE | Último dia do mês |

### consumo.temperatura_media_estado

| Coluna | Tipo | Descrição |
|---|---|---|
| sigla_estado | STRING | Sigla da UF |
| estado | STRING | Nome do estado |
| regiao_brasil | STRING | Nome da região do Brasil |
| temp_media | DOUBLE | Temperatura média do estado no período |
| qtd_municipios | BIGINT | Municípios do estado na fato |
| posicao_ranking | INT | Posição no ranking (1 = mais quente) |

### consumo.top10_chuva_acumulada_municipio

| Coluna | Tipo | Descrição |
|---|---|---|
| posicao | BIGINT | Posição no ranking |
| codigo_ibge | STRING | Código IBGE do município |
| municipio | STRING | Nome do município |
| sigla_estado | STRING | Sigla da UF |
| chuva_acumulada_mm | DOUBLE | Chuva acumulada no período (mm) |
| temp_media | DOUBLE | Temperatura média do período (°C) |

### consumo.comparacao_municipios_periodo

| Coluna | Tipo | Descrição |
|---|---|---|
| data | DATE | Data da previsão |
| temp_sao_paulo | DOUBLE | Temperatura média em São Paulo (°C) |
| temp_rio | DOUBLE | Temperatura média no Rio de Janeiro (°C) |
| chuva_sao_paulo | DOUBLE | Chuva em São Paulo (mm) |
| chuva_rio | DOUBLE | Chuva no Rio de Janeiro (mm) |

### consumo.clima_resumo_regiao

| Coluna | Tipo | Descrição |
|---|---|---|
| regiao_brasil | STRING | Região do Brasil (`Brasil` na linha de total geral) |
| sigla_estado | STRING | Sigla da UF (`Todas` nas linhas de região e total geral) |
| nivel | STRING | Nível de agregação da linha: `Estado`, `Região` ou `Total geral` |
| temp_media | DOUBLE | Temperatura média (°C) |
| temp_maxima | DOUBLE | Maior temperatura máxima (°C) |
| temp_minima | DOUBLE | Menor temperatura mínima (°C) |
| chuva_total_mm | DOUBLE | Chuva total (mm) |
| qtd_municipios | BIGINT | Municípios distintos |
| qtd_municipios_com_chuva | BIGINT | Municípios distintos com `chuva_mm > 0` |

### curado.meteo_dados_climaticos

| Coluna | Tipo | Descrição |
|---|---|---|
| codigo_ibge | STRING | Código IBGE do município |
| latitude | DOUBLE | Latitude |
| longitude | DOUBLE | Longitude |
| nome_arquivo | STRING | Arquivo JSON de origem (lote) |
| data_modificacao_json | TIMESTAMP | Data de modificação do arquivo |
| dt_ingestao | TIMESTAMP | Timestamp da ingestão |
| data | DATE | Data da previsão |
| chuva_mm | DOUBLE | Precipitação (mm) |
| temp_max | DOUBLE | Temperatura máxima (°C) |
| temp_min | DOUBLE | Temperatura mínima (°C) |
| codigo_clima | INT | Código WMO do clima |
| vento_kmh | DOUBLE | Vento máximo (km/h) |

### curado.municipios_ibge

| Coluna | Tipo |
|---|---|
| codigo_ibge, codigo_microrregiao, codigo_estado, codigo_regiao, codigo_mesorregiao, codigo_regiao_imediata, codigo_estado_intermediario, codigo_regiao_intermediaria, codigo_regiao_geografica_intermediaria | BIGINT |
| municipio, estado, regiao_brasil, sigla_regiao, sigla_estado, mesorregiao, microrregiao, regiao_imediata, estado_intermediario, regiao_brasil_intermediaria, sigla_regiao_intermediaria, sigla_estado_intermediario, regiao_geografica_intermediaria | STRING |

### curado.alertas_radar_meteorologico

| Coluna | Tipo | Descrição |
|---|---|---|
| codigo_ibge | INT | Código IBGE do município afetado |
| descricao | STRING | Instruções do alerta (`instrucoes` da API) |
| severidade | STRING | Severidade do alerta |
| evento | STRING | Tipo do evento meteorológico |
| inicio | TIMESTAMP | Início da validade do alerta |
| fim | TIMESTAMP | Fim da validade do alerta |

---

## Autor

**Thiago Faria**

Projeto desenvolvido como parte do Desafio Final de Engenharia de Dados.

---

## Licença

Este projeto utiliza exclusivamente dados públicos disponibilizados pelo IBGE, pela API Radar Meteorológico e pela Open-Meteo.

Todos os artefatos analíticos foram desenvolvidos para fins educacionais, estudos técnicos e demonstração de arquitetura de dados.
