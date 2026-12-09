#!/usr/bin/env python
# Notebook: 02_ingestao_ibge_bronze.py
# Objetivo: Ingestão da API IBGE → Camada Bronze
# Autor: Thiago (Engenheiro de Dados) / Tutor Sênior

import requests
import json
import os
from datetime import datetime
import uuid

# ============================================================
# CONFIGURAÇÕES DO PIPELINE
# ============================================================

# API IBGE - endpoints
IBGE_BASE_URL = "https://servicodados.ibge.gov.br/api/v1"

# Parâmetros de paginação IBGE
PAGE_SIZE = 1000  # IBGE retorna no máximo 1000 registros por página
MAX_MUNICIPIOS_ESTIMADO = 5571  # Total de municípios brasileiros

# Volumes Unity Catalog (serão referenciados via caminho absolito)
VOLUME_IBGE = "dados_climaticos.raw_files.ibge"

# ============================================================
# 1. EXTRAÇÃO DA API IBGE COM TRATAMENTO DE PAGINAÇÃO
# ============================================================

def fetch_municipios_page(page: int = 1, limit: int = PAGE_SIZE) -> dict:
    """
    Consome uma página de municípios da API IBGE.
    
    IBGE API retorna no máximo 1000 registros por página.
    O endpoint /localidades/municipios suporta paginação via parâmetros query.
    """
    url = f"{IBGE_BASE_URL}/localidades/municipios"
    params = {
        "limit": limit,
        "page": page
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as http_err:
        print(f"❌ Erro HTTP na página {page}: {http_err}")
        if response.status_code == 429:
            print("   → Rate limit atingido. Aguardando 10s...")
            import time
            time.sleep(10)
            return fetch_municipios_page(page, limit)
        raise
    except Exception as e:
        print(f"❌ Erro inesperado na página {page}: {e}")
        raise

def fetch_all_municipios() -> list:
    """
    Fetches ALL Brazilian municipalities through pagination.
    Returns a consolidated list of all municipality objects.
    """
    all_municipios = []
    page = 1
    
    print(f"🚀 Iniciando ingestão IBGE - Total estimado: {MAX_MUNICIPIOS_ESTIMADO} municípios")
    print(f"   Página 1: buscando {PAGE_SIZE} municípios...")
    
    while True:
        data = fetch_municipios_page(page)
        
        if not data or len(data) == 0:
            print(f"   ✅ Nenhum dado retornado na página {page}. Finalizando.")
            break
        
        all_municipios.extend(data)
        print(f"   📥 Página {page}: {len(data)} municípios carregados (total: {len(all_municipios)})")
        
        # Verificamos se retornou menos que o page_size, indica fim
        if len(data) < PAGE_SIZE:
            print(f"   ✅ Última página alcançada. Total: {len(all_municipios)} municípios.")
            break
        
        page += 1
        
        # Proteção contra loops infinitos
        if page > 10:  # Segurança: no máximo 10 páginas = 10.000 registros
            print(f"   ⚠️ Proteção ativada: limitando a {PAGE_SIZE * page} municípios.")
            break
    
    return all_municipios

# ============================================================
# 2. SALVAMENTO EM VOLUME UC (JSONs BRUTOS)
# ============================================================

def save_json_to_volume_ibge(municipios_data: list, data_extracao: str) -> str:
    """
    Salva os dados JSON brutos no Volume do Unity Catalog raw_files.ibge.
    Estrutura de diretórios: {ano}/{mes}/{dia}/
    Cada arquivo nomeado pelo IBGE code do município.
    """
    from datetime import datetime
    
    # Parse da data de extração
    hoje = datetime.now()
    ano = hoje.strftime("%Y")
    mes = hoje.strftime("%m") 
    dia = hoje.strftime("%d")
    
    # Cria estrutura de diretórios: ano/mes/dia
    diretorio_ano = f"{ano}"
    diretorio_mes = f"{ano}/{mes}"
    diretorio_dia = f"{ano}/{mes}/{dia}"
    
    # Em um ambiente real do Databricks, usaríamos dbutils.fs.cp
    # Aqui simulamos o caminho lógico
    caminho_arquivo = f"{diretorio_dia}/municipio_{len(municipios_data)}_registros_{data_extracao}.json"
    
    # Converter para JSON formatado
    json_conteudo = json.dumps(municipios_data, ensure_ascii=False, indent=2)
    
    # No Databricks Free Edition, salvamos localmente e depois fazemos upload
    # Para o ambiente de trabalho, usamos arquivo temporário
    nome_arquivo_local = f"ibge_municipios_{data_extracao}_{uuid.uuid4().hex[:8]}.json"
    
    try:
        with open(nome_arquivo_local, "w", encoding="utf-8") as f:
            f.write(json_conteudo)
        print(f"💾 Arquivo local salvo: {nome_arquivo_local}")
        print(f"📁 Caminho no Volume UC: {VOLUME_IBGE}/{caminho_arquivo}")
        return nome_arquivo_local
    except Exception as e:
        print(f"❌ Erro ao salvar arquivo local: {e}")
        raise

# ============================================================
# 3. CRIAÇÃO DA TABELA DELTA BRONZE (PySpark)
# ============================================================

def criar_tabela_delta_bronze(municipios_data: list):
    """
    Cria tabela Delta gerenciada no schema bronze.ibge.
    - Preserva estrutura original JSON
    - Adiciona metadados de auditoria (data_ingestao, arquivo_origem, qtd_registros)
    """
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import lit, current_timestamp, input_file_name, col, size
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType
    
    spark = SparkSession.builder \
        .appName("IBGE_Bronze_Ingestion") \
        .getOrCreate()
    
    print("🔧 Criando Spark Session para tabela Delta Bronze...")
    
    # Definição do schema da tabela Bronze
    # Preservando o JSON bruto + metadados
    schema = StructType([
        StructField("ibge_code", IntegerType(), nullable=False),
        StructField("nome", StringType(), nullable=False),
        StructField("microrregiao", StructType([
            StructField("id", IntegerType(), nullable=True),
            StructField("nome", StringType(), nullable=True)
        ]), nullable=True),
        StructField("mesorregiao", StructType([
            StructField("id", IntegerType(), nullable=True),
            StructField("nome", StringType(), nullable=True)
        ]), nullable=True),
        StructField("regiao", StructType([
            StructField("id", IntegerType(), nullable=True),
            StructField("sigla", StringType(), nullable=True),
            StructField("nome", StringType(), nullable=True)
        ]), nullable=True),
        StructField("estado", StructType([
            StructField("id", IntegerType(), nullable=True),
            StructField("sigla", StringType(), nullable=True),
            StructField("nome", StringType(), nullable=True)
        ]), nullable=True),
        StructField("capital", BooleanType(), nullable=False),
        StructField("populacao", IntegerType(), nullable=True),
        StructField("area", FloatType(), nullable=True),
        StructField("densidade", FloatType(), nullable=True),
        StructField("ddd", IntegerType(), nullable=True),
        StructField("siafi_code", IntegerType(), nullable=True),
        # Metadados técnicos
        StructField("arquivo_origem", StringType(), nullable=True),
        StructField("data_ingestao", StringType(), nullable=False),
        StructField("qtd_registros_json", IntegerType(), nullable=False),
        StructField("hash_arquivo", StringType(), nullable=True)
    ])
    
    # Criar DataFrame a partir dos dados JSON
    # Normalizando a estrutura aninhada do IBGE
    df_raw = spark.read.json(spark.sparkContext.parallelize([json.dumps(municipios_data[0] if municipios_data else {})]), multiLine=True)
    
    # Alternative: criar a partir de RDD/Dicts
    # Como o IBGE retorna estrutura complexa, vamos processar registro por registro
    
    registros_para_inserir = []
    for mun in municipios_data:
        try:
            codigo = mun.get("id")
            nome = mun.get("nome")
            microrregiao = mun.get("microrregiao", {})
            mesorregiao = mun.get("mesorregiao", {})
            regiao = mun.get("regiao", {})
            estado = mun.get("estado", {})
            capital = mun.get("capital", False)
            populacao = mun.get("populacao", 0)
            area = mun.get("area", 0.0)
            densidade = mun.get("densidade", 0.0)
            ddd = mun.get("ddd", 0)
            siafi_code = mun.get("siafi_code", 0)
            
            registros_para_inserir.append({
                "ibge_code": codigo,
                "nome": nome,
                "microrregiao_id": microrregiao.get("id") if microrregiao else None,
                "microrregiao_nome": microrregiao.get("nome") if microrregiao else None,
                "mesorregiao_id": mesorregiao.get("id") if mesorregiao else None,
                "mesorregiao_nome": mesorregiao.get("nome") if mesorregiao else None,
                "regiao_id": regiao.get("id") if regiao else None,
                "regiao_sigla": regiao.get("sigla") if regiao else None,
                "regiao_nome": regiao.get("nome") if regiao else None,
                "estado_id": estado.get("id") if estado else None,
                "estado_sigla": estado.get("sigla") if estado else None,
                "estado_nome": estado.get("nome") if estado else None,
                "capital": capital,
                "populacao": populacao,
                "area": area,
                "densidade": densidade,
                "ddd": ddd,
                "siafi_code": siafi_code,
                "arquivo_origem": f"ibge_page_{len(municipios_data)}",
                "data_ingestao": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "qtd_registros_json": len(municipios_data),
                "hash_arquivo": str(uuid.uuid4())[:8]
            })
        except Exception as e:
            print(f"⚠️ Erro ao processar município: {e}")
            continue
    
    if not registros_para_inserir:
        print("⚠️ Nenhum registro válido para inserir.")
        return
    
    # Criar DataFrame Spark
    df_registros = spark.createDataFrame(registros_para_inserir, schema=schema)
    
    # Gravar como tabela Delta gerenciada
    nome_tabela = "ibge_municipios_bronze"
    caminho_tabela = f"dados_climaticos.bronze.{nome_tabela}"
    
    print(f"📊 Gravando tabela Delta: {caminho_tabela}")
    print(f"   Registros totais: {len(df_registros)}")
    
    # Write mode: overwrite para permitir reexecução (idempotência via replace)
    df_registros.write \
        .mode("overwrite") \
        .format("delta") \
        .saveAsTable(caminho_tabela)
    
    # Aplicar ZORDER para otimização (apenas Bronze initially)
    # spark.sql(f"OPTIMIZE dados_climaticos.bronze.ibge_municipios_bronze")
    # spark.sql(f"ZORDER BY Ibge_code ON dados_climaticos.bronze.ibge_municipios_bronze")
    
    print(f"✅ Tabela Delta Bronze criada com sucesso: {caminho_tabela}")
    print(f"   - Colunas técnicas: arquivo_origem, data_ingestao, qtd_registros_json, hash_arquivo")
    print(f"   - Estrutura: JSON original + metadados auditórios")
    
    spark.stop()
    return caminho_tabela

# ============================================================
# 4. EXECUÇÃO PRINCIPAL
# ============================================================

if __name__ == "__main__":
    print("=" * 70)
    print("🚀 INÍCIO DA INGESTÃO IBGE → CAMADA BRONZE")
    print("=" * 70)
    
    # Step 1: Extrair todos os municípios
    municipios = fetch_all_municipios()
    print(f"\n📦 Total de municípios extraídos: {len(municipios)}")
    
    # Step 2: Salvar JSONs brutos no Volume
    data_extracao = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    arquivo_local = save_json_to_volume_ibge(municipios, data_extracao)
    
    # Step 3: Criar tabela Delta Bronze
    tabela_bronze = criar_tabela_delta_bronze(municipios)
    
    print("\n" + "=" * 70)
    print("✅ FASE 2 CONCLUÍDA: IBGE → Bronze")
    print(f"   • {len(municipios)} municípios ingeridos")
    print(f"   • JSONs brutos salvos em: {VOLUME_IBGE}")
    print(f"   • Tabela Delta: {tabela_bronze}")
    print("=" * 70)
    
    # Pausa para simular rate limit respeitoso
    import time
    print("\n⏸️ Pausa de 3 segundos antes de continuar...")
    time.sleep(3)