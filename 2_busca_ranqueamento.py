"""
2_busca_ranqueamento.py
Implementa a Seção 3.2.3 do TCC (Procedimento de Indexação e Busca Vetorial).

Para cada modelo avaliado:
1. Carrega os vetores de consulta gerados na etapa 1 ('data/query_embeddings.pkl').
2. Carrega a matriz de embeddings dos 139.032 chunks do banco DuckDB ('chunks_contratos').
3. Computa a Similaridade por Cosseno exata entre cada uma das 100 consultas e a totalidade do acervo:
   Similaridade(u, v) = (u . v) / (||u|| * ||v||)
4. Ordena os documentos em ordem estritamente decrescente de similaridade.
5. Identifica a posição ordinal (rank exato) do chunk gabarito ('relevant_chunk_id') para cada consulta.
6. Extrai o Top-10 de fragmentos recuperados para cada consulta (com scores e flag booleana de relevância).

Saídas persistidas:
- 'data/resultados_ranqueamento.csv': Resumo com a posição de rank do gabarito para cada consulta.
- 'data/ranking_top10_detalhado.csv': Auditoria completa dos 10 primeiros fragmentos retornados por consulta e modelo.
"""

import sys
import time
import pickle
import argparse
import duckdb
import numpy as np
import pandas as pd
from tqdm import tqdm

from config_experimento import (
    CAMINHO_BANCO,
    DIR_DADOS,
    MODELOS,
    LIMIAR_JACCARD_CONTEXTUAL
)

# Configurar stdout para UTF-8 no Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def carregar_golden_truth(con):
    """Carrega o gabarito (Golden Dataset) diretamente do DuckDB."""
    query = """
        SELECT query_id, query_text, eixo_tematico, relevant_chunk_id, contrato_id, texto_chunk_denso
        FROM golden_dataset
        ORDER BY query_id;
    """
    df_golden = con.execute(query).df()
    return df_golden


def _tokenizar_lexico(texto):
    """Converte o texto lematizado/sem stopwords em conjunto de tokens."""
    if texto is None or (isinstance(texto, float) and np.isnan(texto)):
        return set()
    return set(str(texto).split())


def enriquecer_equivalencia_contextual(
    df_resumo,
    df_top10,
    con=None,
    limiar_jaccard=LIMIAR_JACCARD_CONTEXTUAL
):
    """
    Anota critérios de Equivalência Contextual no Top-10 sem alterar o ranking estrito:
    - exact_id: chunk_id idêntico ao gabarito anotado;
    - texto_identico: texto_chunk_denso exatamente igual ao do gabarito (duplicatas/cláusulas padrão);
    - mesmo_contrato: fragmento pertencente ao mesmo contrato_id do gabarito;
    - jaccard_lexico >= limiar_jaccard: alta sobreposição lexical em texto_chunk_lexico.
    Retorna (df_resumo_enriquecido, df_top10_enriquecido).
    """
    if df_top10 is None or df_top10.empty:
        return df_resumo, df_top10

    fechar_con = False
    if con is None:
        con = duckdb.connect(str(CAMINHO_BANCO), read_only=True)
        fechar_con = True

    try:
        df_gd = con.execute(
            "SELECT query_id, relevant_chunk_id, contrato_id, texto_chunk_denso FROM golden_dataset"
        ).df()

        chunk_ids_unicos = sorted(
            list(set(df_top10["chunk_id"].astype(str)).union(set(df_gd["relevant_chunk_id"].astype(str))))
        )
        df_cc = con.execute(
            """
            SELECT chunk_id, contrato_id, texto_chunk_denso, texto_chunk_lexico
            FROM chunks_contratos
            WHERE chunk_id IN (SELECT UNNEST(?))
            """,
            [chunk_ids_unicos]
        ).df()
    finally:
        if fechar_con:
            con.close()

    cc_map = {}
    for _, row in df_cc.iterrows():
        cid = str(row["chunk_id"])
        txt_denso = "" if pd.isna(row["texto_chunk_denso"]) else str(row["texto_chunk_denso"]).strip()
        cc_map[cid] = {
            "contrato_id": int(row["contrato_id"]),
            "texto_denso": txt_denso,
            "tokens_lexicos": _tokenizar_lexico(row["texto_chunk_lexico"]),
        }

    gd_map = {}
    for _, row in df_gd.iterrows():
        qid = str(row["query_id"])
        rel_cid = str(row["relevant_chunk_id"])
        rel_txt = "" if pd.isna(row["texto_chunk_denso"]) else str(row["texto_chunk_denso"]).strip()
        rel_tokens = cc_map[rel_cid]["tokens_lexicos"] if rel_cid in cc_map else set()
        gd_map[qid] = {
            "relevant_chunk_id": rel_cid,
            "contrato_id": int(row["contrato_id"]),
            "texto_denso": rel_txt,
            "tokens_lexicos": rel_tokens,
        }

    df_top10_out = df_top10.copy()
    texto_identico_list = []
    mesmo_contrato_list = []
    jaccard_list = []
    eh_ctx_list = []

    for _, row in df_top10_out.iterrows():
        qid = str(row["query_id"])
        cand_cid = str(row["chunk_id"])
        gd_info = gd_map.get(qid)
        cand_info = cc_map.get(cand_cid)

        if gd_info is None or cand_info is None:
            texto_identico_list.append(False)
            mesmo_contrato_list.append(False)
            jaccard_list.append(0.0)
            eh_ctx_list.append(bool(row.get("eh_relevante", False)))
            continue

        exact_id = (cand_cid == gd_info["relevant_chunk_id"])
        txt_eq = bool(cand_info["texto_denso"] != "" and cand_info["texto_denso"] == gd_info["texto_denso"])
        same_doc = (cand_info["contrato_id"] == gd_info["contrato_id"])

        toks_a = cand_info["tokens_lexicos"]
        toks_b = gd_info["tokens_lexicos"]
        uniao = len(toks_a | toks_b)
        jaccard = (len(toks_a & toks_b) / uniao) if uniao > 0 else 0.0

        eh_ctx = bool(exact_id or txt_eq or same_doc or (jaccard >= limiar_jaccard))

        texto_identico_list.append(txt_eq)
        mesmo_contrato_list.append(same_doc)
        jaccard_list.append(round(jaccard, 6))
        eh_ctx_list.append(eh_ctx)

    df_top10_out["texto_identico"] = texto_identico_list
    df_top10_out["mesmo_contrato"] = mesmo_contrato_list
    df_top10_out["jaccard_lexico"] = jaccard_list
    df_top10_out["eh_relevante_contextual"] = eh_ctx_list

    df_resumo_out = df_resumo.copy()
    acertos_ctx = df_top10_out[df_top10_out["eh_relevante_contextual"] == True]
    mapa_primeiro_rank = (
        acertos_ctx.groupby(["modelo", "query_id"])["rank"].min().to_dict()
        if not acertos_ctx.empty else {}
    )
    df_resumo_out["rank_posicao_contextual"] = [
        int(mapa_primeiro_rank.get((r["modelo"], r["query_id"]), -1))
        for _, r in df_resumo_out.iterrows()
    ]

    return df_resumo_out, df_top10_out


def carregar_embeddings_corpus(con, nome_coluna, dimensao_esperada):
    """
    Carrega todos os 139.032 vetores de chunks da coluna correspondente do DuckDB
    e retorna a lista de chunk_ids e a matriz NumPy float32 normalizada.
    """
    print(f"[INFO] Carregando matriz de vetores da coluna '{nome_coluna}' do DuckDB...")
    t0 = time.time()
    res = con.execute(f"SELECT chunk_id, {nome_coluna} FROM chunks_contratos ORDER BY chunk_id").fetchnumpy()
    chunk_ids = np.array(res["chunk_id"])
    
    # Montar matriz 2D
    matriz_vetores = np.vstack(res[nome_coluna]).astype(np.float32)
    tempo_carga = time.time() - t0
    print(f"[INFO] Matriz carregada: {matriz_vetores.shape} em {tempo_carga:.2f}s.")

    # Garantir normalização unitária para garantir que produto escalar == cosseno
    normas = np.linalg.norm(matriz_vetores, axis=1, keepdims=True)
    normas[normas == 0] = 1e-12
    matriz_vetores = matriz_vetores / normas

    return chunk_ids, matriz_vetores


def executar_busca_vetorial(modelos_selecionados=None):
    """
    Executa a busca por similaridade cosseno de todas as consultas contra o acervo completo.
    """
    caminho_cache_embeddings = DIR_DADOS / "query_embeddings.pkl"
    if not caminho_cache_embeddings.exists():
        raise FileNotFoundError(
            f"Arquivo de embeddings de consultas não encontrado em: {caminho_cache_embeddings}.\n"
            f"Execute primeiro o script '1_vetorizar_consultas.py'!"
        )

    with open(caminho_cache_embeddings, "rb") as f:
        query_embeddings = pickle.load(f)

    print(f"[INFO] Modelos com queries vetorizadas no cache: {list(query_embeddings.keys())}")

    print(f"[INFO] Conectando ao DuckDB: {CAMINHO_BANCO}")
    con = duckdb.connect(str(CAMINHO_BANCO), read_only=True)
    df_golden = carregar_golden_truth(con)

    if modelos_selecionados is None:
        modelos_selecionados = [m for m in MODELOS.keys() if m in query_embeddings]

    registros_resumo = []
    registros_top10 = []

    for mod_key in modelos_selecionados:
        if mod_key not in MODELOS:
            print(f"[AVISO] Modelo '{mod_key}' desconhecido. Pulando.")
            continue

        if mod_key not in query_embeddings:
            print(f"[AVISO] Embeddings de query para '{mod_key}' não foram encontrados. Execute 1_vetorizar_consultas.py!")
            continue

        mod_info = MODELOS[mod_key]
        nome_exibicao = mod_info["nome_exibicao"]
        coluna_vetor = mod_info["coluna_duckdb"]
        dimensao = mod_info["dimensao"]

        print("\n" + "=" * 65)
        print(f"[BUSCA VETORIAL] Iniciando para modelo: {nome_exibicao}")
        print(f"Coluna no DuckDB: {coluna_vetor} | Dimensão: {dimensao}")
        print("=" * 65)

        # Carregar chunks e vetores
        chunk_ids, matriz_corpus = carregar_embeddings_corpus(con, coluna_vetor, dimensao)
        mapa_chunk_para_indice = {cid: idx for idx, cid in enumerate(chunk_ids)}

        vetores_queries_dict = query_embeddings[mod_key]

        tempos_busca = []

        for _, row in tqdm(df_golden.iterrows(), total=len(df_golden), desc=f"Buscando ({mod_key})"):
            qid = row["query_id"]
            eixo = row["eixo_tematico"]
            gabarito_chunk_id = row["relevant_chunk_id"]

            if qid not in vetores_queries_dict:
                print(f"[AVISO] Consulta {qid} não encontrada nos vetores de {mod_key}.")
                continue

            vetor_q = vetores_queries_dict[qid].astype(np.float32)
            norm_q = np.linalg.norm(vetor_q)
            if norm_q > 0:
                vetor_q = vetor_q / norm_q

            # Cálculo da similaridade por cosseno exata (Produto Escalar entre vetores L2-normalizados)
            t_ini = time.perf_counter()
            scores = np.dot(matriz_corpus, vetor_q)
            t_busca_ms = (time.perf_counter() - t_ini) * 1000.0
            tempos_busca.append(t_busca_ms)

            # Localizar o chunk gabarito
            if gabarito_chunk_id not in mapa_chunk_para_indice:
                print(f"[ERRO CRÍTICO] Gabarito {gabarito_chunk_id} não encontrado no acervo!")
                rank_gabarito = -1
                score_gabarito = np.nan
            else:
                idx_gabarito = mapa_chunk_para_indice[gabarito_chunk_id]
                score_gabarito = float(scores[idx_gabarito])
                # Rank 1-based: quantidade de documentos com score estritamente maior + 1
                rank_gabarito = int((scores > score_gabarito).sum() + 1)

            # Extração dos Top-10 itens para análise qualitativa
            top10_indices = np.argpartition(-scores, 10)[:10]
            # Ordenar estritamente o top-10
            top10_indices = top10_indices[np.argsort(-scores[top10_indices])]

            score_top1 = float(scores[top10_indices[0]])

            registros_resumo.append({
                "query_id": qid,
                "modelo": mod_key,
                "nome_modelo": nome_exibicao,
                "eixo_tematico": eixo,
                "relevant_chunk_id": gabarito_chunk_id,
                "rank_posicao": rank_gabarito,
                "score_gabarito": score_gabarito,
                "score_top1": score_top1,
                "tempo_busca_ms": t_busca_ms
            })

            for rank_ordem, idx_cand in enumerate(top10_indices, start=1):
                cand_chunk_id = chunk_ids[idx_cand]
                cand_score = float(scores[idx_cand])
                registros_top10.append({
                    "query_id": qid,
                    "modelo": mod_key,
                    "rank": rank_ordem,
                    "chunk_id": cand_chunk_id,
                    "score_similaridade": cand_score,
                    "eh_relevante": bool(cand_chunk_id == gabarito_chunk_id)
                })

        print(f"[OK] Concluído para '{nome_exibicao}'. Tempo médio de busca: {np.mean(tempos_busca):.2f} ms por consulta.")

    df_resumo = pd.DataFrame(registros_resumo)
    df_top10 = pd.DataFrame(registros_top10)
    print("\n[EQUIVALÊNCIA CONTEXTUAL] Avaliando duplicatas textuais, mesmo contrato e similaridade lexical...")
    df_resumo, df_top10 = enriquecer_equivalencia_contextual(df_resumo, df_top10, con=con)

    con.close()

    # Salvar resultados
    caminho_resumo = DIR_DADOS / "resultados_ranqueamento.csv"
    df_resumo.to_csv(caminho_resumo, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Resumo de ranqueamento salvo em: {caminho_resumo}")

    caminho_top10 = DIR_DADOS / "ranking_top10_detalhado.csv"
    df_top10.to_csv(caminho_top10, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Detalhes do Top-10 salvos em: {caminho_top10}")

    return df_resumo, df_top10


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Executar busca vetorial e ranqueamento (Seção 3.2.3).")
    parser.add_argument(
        "--modelo",
        type=str,
        default="all",
        choices=["all", "openai", "bertimbau", "bge_m3", "e5"],
        help="Executar busca para modelo específico ou 'all' para todos os vetorizados."
    )
    args = parser.parse_args()

    modelos = None if args.modelo == "all" else [args.modelo]
    executar_busca_vetorial(modelos_selecionados=modelos)
