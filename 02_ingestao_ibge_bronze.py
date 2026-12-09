#!/usr/bin/env python
# Notebook: 02_ingestao_ibge_bronze.py
# Objetivo: Ingestão da API IBGE → Camada Bronze com Tratamento de Erros Granular
# Autor: Thiago / Tutor Sênior
# Padrão: Process with Resilience (processa um a um, mas grava em lote)

import requests
import json
import os
import uuid
from datetime import datetime

# ============================================================
# CONFIGURAÇÕES DO PIPELINE
# ============================================================

IBGE_BASE_URL = "https://servicodados.ibge.gov.br/api/v1"
PAGE_SIZE = 1000
MAX_MUNICIPIOS_ESTIMADO = 5571
VOLUME_IBGE = "dados_climaticos.raw_files.ibge"

# ============================================================
# 1. EXTRAÇÃO DA API IBGE
# ============================================================

def fetch_municipios_page(page: int = 1, limit: int = PAGE_SIZE) -> dict:
    url = f"{IBGE_BASE_URL}/localidades/municipios"
    params = {"limit": limit, "page": page}
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        print(f"❌ Erro página {page}: {e}")
        return []

def fetch_all_municipios() -> list:
    all_municipios = []
    page = 1
    print(f"🚀 Ingestão IBGE - Total estimado: {MAX_MUNICIPIOS_ESTIMADO}")
    
    while True:
        data = fetch_municipios_page(page)
        if not data or len(data) == 0:
            print(f"   ✅ Página {page} vazia. Finalizando.")
            break
        all_municipios.extend(data)
        print(f"   📥 Página {page}: {len(data)} municipios (total: {len(all_municipios)})")
        if len(data) < PAGE_SIZE:
            break
        page += 1
        if page > 10:
            print("   ⚠️ Proteção ativada.")
            break
    
    return all_municipios

# ============================================================
# 2. PROCESSAMENTO RESILIENTE POR REGISTRO
# ============================================================

def processar_registro(mun: dict, indice: int) -> dict | None:
    """
    Processa UM registro da API IBGE.
    Retorna dicionário pronto para DataFrame ou None se falhar.
    O TRY/EXCEPT garante que um erro não pare todo o pipeline.
    """
    try:
        # Extrair campos conhecidos com .get() seguro
        codigo = mun.get("id")
        nome = mun.get("nome")
        capital = mun.get("capital", False) or False
        populacao = mun.get("populacao", 0) or 0
        area = mun.get("area")  # Pode ser null - ok!
        ddd = mun.get("ddd", 0) or 0
        siafi_code = mun.get("siafi_code", 0) or 0
        
        # Hierarquia (todos opcionais)
        microrregiao = mun.get("microrregiao", {}) or {}
        mesorregiao = mun.get("mesorregiao", {}) or {}
        regiao = mun.get("regiao", {}) or {}
        estado = mun.get("estado", {}) or {}
        
        # Extrair sub-campos com segurança
        mic_id = microrregiao.get("id") if isinstance(microrregiao, dict) else None
        mic_nome = microrregiao.get("nome") if isinstance(microrregiao, dict) else None
        mes_id = mesorregiao.get("id") if isinstance(mesorregiao, dict) else None
        mes_nome = mesorregiao.get("nome") if isinstance(mesorregiao, dict) else None
        reg_id = regiao.get("id") if isinstance(regiao, dict) else None
        reg_sigla = regiao.get("sigla") if isinstance(regiao, dict) else None
        reg_nome = regiao.get("nome") if isinstance(regiao, dict) else None
        est_id = estado.get("id") if isinstance(estado, dict) else None
        est_sigla = estado.get("sigla") if isinstance(estado, dict) else None
        est_nome = estado.get("nome") if isinstance(estado, dict) else None
        
        # ✅ raw_json: captura TUDO o resto (resiliente a mudanças)
        raw_json = json.dumps(mun) if mun else None
        
        # Montar registro processado
        registro = {
            "ibge_code": codigo,
            "nome_municipio": nome,
            "capital": capital,
            "populacao": populacao,
            "area_km2": area,  # Pode ser null
            "ddd": ddd,
            "siafi_code": siafi_code,
            "microrregiao_id": mic_id,
            "microrregiao_nome": mic_nome,
            "mesorregiao_id": mes_id,
            "mesorregiao_nome": mes_nome,
            "regiao_id": reg_id,
            "regiao_sigla": reg_sigla,
            "regiao_nome": reg_nome,
            "estado_id": est_id,
            "estado_sigla": est_sigla,
            "estado_nome": est_nome,
            "raw_json": raw_json,
            "arquivo_origem": f"ibge_page_all",
            "data_ingestao": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "qtd_registros_json": len(all_municipios),
            "hash_arquivo": str(uuid.uuid4())[:8],
            "indice_origem": indice  # Para rastreamento de erro
        }
        
        return registro
    
    except Exception as e:
        # ⚠️ ERRO INDIVIDUAL CAPTURADO - NÃO PARA O PIPELINE
        print(f"   ⚠️ Erro ao processar registro índice {indice}: {type(e).__name__}")
        print(f"      ➜ Mensagem: {str(e)[:100]}")
        print(f"      ➜ Municode: {mun.get('id', 'desconhecido') if mun else 'N/A'}")
        
        # Retornar None para este registro, mas continua o loop
        return None

# ============================================================
# 3. SALVAMENTO EM VOLUME UC
# ============================================================

def save_json_to_volume_ibge(municipios_data: list, data_extracao: str) -> str:
    hoje = datetime.now()
    ano = hoje.strftime("%Y")
    mes = hoje.strftime("%m")
    dia = hoje.strftime("%d")
    
    caminho_relativo = f"{ano}/{mes}/{dia}/municipios_{len(municipios_data)}pag_{data_extracao}.json"
    json_conteudo = json.dumps(municipios_data, ensure_ascii=False, indent=2)
    
    nome_arquivo_local = f"ibge_municipios_{data_extracao}.json"
    
    try:
        with open(nome_arquivo_local, "w", encoding="utf-8") as f:
            f.write(json_conteudo)
        print(f"💾 Arquivo local salvo: {nome_arquivo_local}")
        print(f"📁 Caminho Volume UC: {VOLUME_IBGE}/{caminho_relativo}")
        return nome_arquivo_local
    except Exception as e:
        print(f"❌ Erro salvando arquivo: {e}")
        raise

# ============================================================
# 4. CRIAÇÃO TABELA DELTA BRONZE COM ERROS COLETADOS
# ============================================================

def criar_tabela_delta_bronze_com_resiliencia(municipios_data: list) -> tuple:
    """
    Cria tabela Delta Bronze coletando erros individualmente.
    Retorna (tabela_criada, quantos_errados, lista_indices_errados).
    """
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import lit, current_timestamp, col
    
    spark = SparkSession.builder \
        .appName("IBGE_Bronze_Resiliente") \
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true") \
        .getOrCreate()
    
    print("🔧 Spark Session criada para Bronze resiliente...")
    
    registros_validos = []
    registros_errados = []
    indices_errados = []
    
    print(f"🔄 Processando {len(municipios_data)} registros individualmente...")
    
    for i, mun in enumerate(municipios_data):
        reg = processar_registro(mun, i)
        if reg is not None:
            registros_validos.append(reg)
        else:
            registros_errados.append(mun)  # O JSON bruto do erro
            indices_errados.append(i)
            print(f"   ➜ Erro registrado índice {i} - seguirá para análise manual")
    
    print(f"📊 Resultado do processamento:")
    print(f"   ✅ Registros válidos: {len(registros_validos)}")
    print(f"   ❌ Registros com erro: {len(registros_errados)}")
    print(f"   📋 Índices com problema: {indices_errados[:10]}...")  # Mostra primeiros 10
    
    if not registros_validos:
        print("⚠️ Nenhum registro válido para inserir.")
        spark.stop()
        return None, 0, []
    
    # Criar DataFrame APENAS com registros válidos
    # O Spark inferirá schema destes registros "limpos"
    df_registros = spark.createDataFrame(registros_validos)
    
    print("📋 Schema detectado:")
    df_registros.printSchema()
    
    # Gravar com mergeSchema enabled
    nome_tabela = "ibge_municipios_bronze"
    caminho_tabela = f"dados_climaticos.bronze.{nome_tabela}"
    
    print(f"📊 Gravando tabela: {caminho_tabela}")
    
    df_registros.write \
        .mode("overwrite") \
        .format("delta") \
        .option("mergeSchema", "true") \
        .saveAsTable(caminho_tabela)
    
    # Estatísticas
    count = df_registros.count()
    print(f"✅ Tabela criada: {count} registros inseridos com sucesso")
    print(f"   • Coluna raw_json presente: {'raw_json' in df_registros.columns}")
    print(f"   • Schema evolution: ATIVADO")
    
    # Relatório de erros para o usuário
    if indices_errados:
        print(f"\n📝 RELATÓRIO DE ERROS:")
        print(f"   Total de registros com problema: {len(indices_errados)}")
        print(f"   Percentual: {len(indices_errados)/len(municipios_data)*100:.1f}%")
        print(f"   Sugestão: Revisar municípios nos índices {indices_errados[:5]} manualmente")
        # Salvar erros em arquivo para análise posterior
        relatorio_erro(registros_errados, indices_errados)
    
    spark.stop()
    return caminho_tabela, len(registros_errados), indices_errados


def relatorio_erro(registros_errados: list, indices_errados: list):
    """Salva relatório de erros em arquivo JSON para análise posterior"""
    try:
        relatorio = {
            "total_erros": len(indices_errados),
            "percentual": len(registros_errados) / len(registros_errados) * 100 if registros_errados else 0,
            "indices_problematicos": indices_errados,
            "data_analise": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "descricoes": []
        }
        
        for idx, mun in enumerate(registros_errados):
            desc = {
                "indice": idx,
                "id_ibge": mun.get("id", None),
                "tipo_erro": "Processamento falhou"  # Em produção, capturaríamos o erro real
            }
            relatorio["descricoes"].append(desc)
        
        nome_relatorio = f"erros_ingestao_ibge_{datetime.now().strftime('%Y%m%d')}.json"
        with open(nome_relatorio, "w", encoding="utf-8") as f:
            json.dump(relatorio, f, ensure_ascii=False, indent=2)
        print(f"📄 Relatório de erros salvo: {nome_relatorio}")
    except Exception as e:
        print(f"Aviso: Não conseguiu salvar relatório de erros: {e}")


# ============================================================
# 5. EXECUÇÃO PRINCIPAL
# ============================================================

if __name__ == "__main__":
    print("=" * 70)
    print("🚀 INÍCIO INGESTÃO IBGE → CAMADA BRONZE (Com Tratamento de Erros)")
    print("=" * 70)
    
    # Step 1: Extrair
    municipios = fetch_all_municipios()
    print(f"\n📦 Total extraídos: {len(municipios)}")
    
    if len(municipios) == 0:
        print("❌ Nenhum dado. Encerrando.")
        exit(1)
    
    # Step 2: Salvar JSONs brutos
    data_extracao = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    save_json_to_volume_ibge(municipios, data_extracao)
    
    # Step 3: Criar tabela com resiliência
    tabela, qtd_erros, indices_erros = criar_tabela_delta_bronze_com_resiliencia(municipios)
    
    print("\n" + "=" * 70)
    if tabela:
        print("✅ FASE 2 CONCLUÍDA COM SUCESSO")
        print(f"   • Tabela: {tabela}")
        if qtd_erros > 0:
            print(f"   • Aviso: {qtd_erros} registro(s) tiveram problema (veja relatório)")
        print(f"   • Pipeline continuou processando demais registros")
    else:
        print("⚠️ FASE 2 Finalizada - Nenhum registro gravado")
    print("=" * 70)
    
    import time
    print("\n⏸️ Pausa 5s...")
    time.sleep(5)