# 📋 Fase 1: Passo a Passo - Criação do Unity Catalog

## Instruções para execução no Databricks

### Acesso:
1. Abra o Databricks Workspace
2. Crie um novo notebook (ou use este: `01_criar_estrutura_uc.sql`)
3. Selecione o cluster associado à sua conta Free Edition

### Execução das comandos SQL:

#### Passo 1: Criar Catálogo e Schemas
Copie e execute este bloco no seu notebook:

```sql
-- Criar catálogo se não existir
CREATE CATALOG IF NOT EXISTS dados_climaticos;

-- Usar o catálogo
USE CATALOG dados_climaticos;

-- Criar schemas da arquitetura Medalhão
CREATE SCHEMA IF NOT EXISTS raw_files;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Definir contexto para raw_files e criar volumes
USE SCHEMA raw_files;
CREATE VOLUME IF NOT EXISTS raw_files.ibge;
CREATE VOLUME IF NOT EXISTS raw_files.meteo;

-- Mover contexto para bronze (work area)
USE SCHEMA bronze;
```

### Verificando a estrutura:
Após executar, rode este comando para verificar:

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
- ✅ Schemas: `raw_files`, `bronze`, `silver`, `gold` listados
- ✅ Volumes: `raw_files.ibge`, `raw_files.meteo` disponíveis para receber JSONs

## 🎯 Entregável da Fase 1:
- [ ] Catálogo `dados_climaticos` criado no Unity Catalog
- [ ] Schemas `raw_files`, `bronze`, `silver`, `gold` definidos
- [ ] Volumes `raw_files.ibge` e `raw_files.meteo` prontos para receber JSONs
- [ ] Contexto definido para schema `bronze` (próma fase)

## ➡️ Próximo Etapa: Fase 2

Após confirmar que a estrutura está criada, passaremos para a **Fase 2: Ingestão IBGE → Bronze**.

No próximo passo, desenvolverei o primeiro notebook Python que:
1. Consome a API IBGE `/localidades/municipios`
2. Salva os JSONs brutos no Volume `raw_files.ibge`
3. Cria a tabela Delta no schema `bronze.ibge` com metadados de auditoria

**Para prosseguir, confirmo que a estrutura da Fase 1 foi criada com sucesso?** 

Depois de confirmar, envio o notebook Python para ingestão IBGE.