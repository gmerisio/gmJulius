"""
1_vetorizar_consultas.py
Implementa a etapa inicial da Seção 3.2.3 (Vetorização das consultas do gabarito)
e mensuração de latência individual para a Seção 3.2.5 (Eficiência e custo operacional).

Gera os embeddings para as 100 consultas da tabela 'golden_dataset' nos 4 modelos:
- Azure OpenAI text-embedding-3-small (1536 dimensões)
- BERTimbau-base-sts / bert-base-portuguese-cased (768 dimensões)
- BAAI/bge-m3 (1024 dimensões)
- intfloat/multilingual-e5-base (768 dimensões com prefixo obrigatório 'query: ')

Persiste os vetores em 'data/query_embeddings.pkl' e o log de latência em 'data/query_latencias.csv'.
"""

import os
import sys
import time
import pickle
import argparse
import duckdb
import numpy as np
import pandas as pd
from tqdm import tqdm
from dotenv import load_dotenv

from config_experimento import (
    CAMINHO_BANCO,
    DIR_DADOS,
    MODELOS,
    DIRETORIO_SCRIPT
)

# Garantir codificação UTF-8 no terminal Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def carregar_consultas_golden():
    """Carrega as 100 consultas da tabela golden_dataset no DuckDB."""
    print(f"[INFO] Conectando ao banco de dados: {CAMINHO_BANCO}")
    con = duckdb.connect(str(CAMINHO_BANCO), read_only=True)
    df = con.execute("""
        SELECT query_id, query_text, eixo_tematico, relevant_chunk_id, contrato_id
        FROM golden_dataset
        ORDER BY query_id;
    """).df()
    con.close()
    print(f"[INFO] {len(df)} consultas carregadas com sucesso do 'golden_dataset'.")
    return df


def carregar_modelo_local(modelo_info):
    """Carrega modelos locais via SentenceTransformers com fallback para offline e pooling explícito."""
    import torch
    from sentence_transformers import SentenceTransformer, models

    device = "cuda" if torch.cuda.is_available() else "cpu"
    nome_modelo = modelo_info["modelo_hf"]
    print(f"[INFO] Carregando modelo local '{nome_modelo}' no dispositivo '{device}'...")

    # 1. Tentar carregar normalmente via SentenceTransformer
    try:
        modelo = SentenceTransformer(nome_modelo, device=device)
        return modelo
    except Exception as e_norm:
        # Se falhar conexão (ex: sandbox sem rede), tentar usar arquivos locais do cache
        try:
            modelo = SentenceTransformer(nome_modelo, device=device, model_kwargs={"local_files_only": True})
            return modelo
        except Exception:
            pass

    # 2. Fallback para módulos explícitos de Transformer + Mean Pooling (ex: BERTimbau padrão)
    print(f"[AVISO] Tentando carregar via módulos explícitos de Transformer + Mean Pooling...")
    try:
        word_embedding_model = models.Transformer(nome_modelo)
    except Exception:
        word_embedding_model = models.Transformer(nome_modelo, model_args={"local_files_only": True})

    pooling_model = models.Pooling(
        word_embedding_dimension=word_embedding_model.get_word_embedding_dimension(),
        pooling_mode="mean"
    )
    modelo = SentenceTransformer(modules=[word_embedding_model, pooling_model], device=device)
    return modelo


def obter_cliente_azure_openai():
    """Inicializa o cliente AzureOpenAI com as credenciais do .env."""
    caminho_env = DIRETORIO_SCRIPT / ".env"
    load_dotenv(caminho_env)

    api_key = os.getenv("AZURE_OPENAI_KEY") or os.getenv("AZURE_OPENAI_API_KEY")
    endpoint = os.getenv("ENDPOINT_EMBEDDING_SMALL") or os.getenv("AZURE_OPENAI_ENDPOINT")
    api_version = os.getenv("OPENAI_API_VERSION", "2024-02-01")
    deployment = os.getenv("DEPLOYMENT_EMBEDDING", "text-embedding-3-small")

    if not api_key or not endpoint:
        raise ValueError(
            f"Credenciais do Azure OpenAI não encontradas no arquivo {caminho_env}. "
            f"Verifique se AZURE_OPENAI_KEY e ENDPOINT_EMBEDDING_SMALL estão definidos."
        )

    from openai import AzureOpenAI
    cliente = AzureOpenAI(api_key=api_key, api_version=api_version, azure_endpoint=endpoint)
    return cliente, deployment


def vetorizar_consultas(modelos_selecionados=None, forcar_recalculo=False):
    """
    Vetoriza as consultas para os modelos especificados e mede o tempo de inferência individual.
    """
    df_queries = carregar_consultas_golden()
    caminho_cache_embeddings = DIR_DADOS / "query_embeddings.pkl"
    caminho_log_latencias = DIR_DADOS / "query_latencias.csv"

    # Carregar cache existente caso não queira forçar
    embeddings_dict = {}
    if caminho_cache_embeddings.exists() and not forcar_recalculo:
        try:
            with open(caminho_cache_embeddings, "rb") as f:
                embeddings_dict = pickle.load(f)
            print(f"[INFO] Cache de embeddings existente carregado: modelos já presentes = {list(embeddings_dict.keys())}")
        except Exception as e:
            print(f"[AVISO] Não foi possível ler cache existente ({e}). Iniciando novo.")

    latencias_registradas = []
    if caminho_log_latencias.exists() and not forcar_recalculo:
        try:
            latencias_registradas = pd.read_csv(caminho_log_latencias).to_dict(orient="records")
        except Exception:
            pass

    if modelos_selecionados is None:
        modelos_selecionados = list(MODELOS.keys())

    for mod_key in modelos_selecionados:
        if mod_key not in MODELOS:
            print(f"[ERRO] Modelo desconhecido: '{mod_key}'. Opções: {list(MODELOS.keys())}")
            continue

        mod_info = MODELOS[mod_key]
        nome_mod = mod_info["nome_exibicao"]
        prefixo = mod_info.get("prefixo_query", "")

        # Se já existir e não forçamos, pula
        if mod_key in embeddings_dict and not forcar_recalculo:
            print(f"[SKIP] Embeddings de '{nome_mod}' já vetorizados e presentes no cache.")
            continue

        print(f"\n" + "=" * 65)
        print(f"[INICIANDO] Vetorização para: {nome_mod} ({mod_key})")
        if prefixo:
            print(f"[REGRA SEÇÃO 3.2.3] Aplicando prefixo obrigatório: '{prefixo}'")
        print("=" * 65)

        vetores_modelo = {}

        if mod_key == "openai":
            try:
                cliente, deployment = obter_cliente_azure_openai()
            except Exception as e:
                print(f"[ERRO AZURE OPENAI] {e}")
                print("[PULANDO] Certifique-se de ter rede e credenciais válidas para OpenAI.")
                continue

            for _, row in tqdm(df_queries.iterrows(), total=len(df_queries), desc=f"Inferência {nome_mod}"):
                qid = row["query_id"]
                texto = row["query_text"]

                t0 = time.perf_counter()
                try:
                    resp = cliente.embeddings.create(input=[texto], model=deployment)
                    vetor = np.array(resp.data[0].embedding, dtype=np.float32)
                    t_exec_ms = (time.perf_counter() - t0) * 1000.0

                    # Normalização L2 (Seção 3.2.3)
                    norm = np.linalg.norm(vetor)
                    if norm > 0:
                        vetor = vetor / norm

                    vetores_modelo[qid] = vetor
                    latencias_registradas.append({
                        "query_id": qid,
                        "modelo": mod_key,
                        "nome_modelo": nome_mod,
                        "latencia_ms": t_exec_ms,
                        "comprimento_texto": len(texto)
                    })
                except Exception as e:
                    print(f"\n[ERRO] Falha ao vetorizar query {qid}: {e}")
                    break

        else:
            # Modelos locais via SentenceTransformers
            try:
                modelo_st = carregar_modelo_local(mod_info)
            except Exception as e:
                print(f"[ERRO LOCAL MODEL] Falha ao carregar modelo '{nome_mod}': {e}")
                continue

            for _, row in tqdm(df_queries.iterrows(), total=len(df_queries), desc=f"Inferência {nome_mod}"):
                qid = row["query_id"]
                texto_original = row["query_text"]
                texto_processado = f"{prefixo}{texto_original}"

                t0 = time.perf_counter()
                vetor = modelo_st.encode(
                    texto_processado,
                    normalize_embeddings=True,
                    convert_to_numpy=True,
                    show_progress_bar=False
                ).astype(np.float32)
                t_exec_ms = (time.perf_counter() - t0) * 1000.0

                vetores_modelo[qid] = vetor
                latencias_registradas.append({
                    "query_id": qid,
                    "modelo": mod_key,
                    "nome_modelo": nome_mod,
                    "latencia_ms": t_exec_ms,
                    "comprimento_texto": len(texto_original)
                })

        if len(vetores_modelo) == len(df_queries):
            embeddings_dict[mod_key] = vetores_modelo
            print(f"[SUCESSO] 100 consultas vetorizadas com sucesso para '{nome_mod}'.")
        else:
            print(f"[AVISO] Apenas {len(vetores_modelo)} de {len(df_queries)} foram concluídas para '{nome_mod}'.")

    # Salvar cache atualizado
    with open(caminho_cache_embeddings, "wb") as f:
        pickle.dump(embeddings_dict, f)
    print(f"\n[PERSISTÊNCIA] Vetores salvos em: {caminho_cache_embeddings}")

    # Salvar log de latências atualizado
    if latencias_registradas:
        df_lat = pd.DataFrame(latencias_registradas)
        df_lat.to_csv(caminho_log_latencias, index=False, encoding="utf-8")
        print(f"[PERSISTÊNCIA] Latências individuais salvas em: {caminho_log_latencias}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Vetorizar consultas do gabarito (Ground Truth) para avaliação.")
    parser.add_argument(
        "--modelo",
        type=str,
        default="all",
        choices=["all", "openai", "bertimbau", "bge_m3", "e5"],
        help="Modelo específico para vetorizar ou 'all' para todos os 4."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Forçar recálculo dos embeddings, sobrescrevendo o cache local."
    )
    args = parser.parse_args()

    modelos = None if args.modelo == "all" else [args.modelo]
    vetorizar_consultas(modelos_selecionados=modelos, forcar_recalculo=args.force)
