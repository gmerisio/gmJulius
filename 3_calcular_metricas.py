"""
3_calcular_metricas.py
Implementa a Seção 3.2.4 do TCC (Métricas de Avaliação da Recuperação) sob Dupla Avaliação:
1. Avaliação Estrita: correspondência exata 1-para-1 pelo 'relevant_chunk_id' do gabarito.
2. Avaliação por Equivalência Contextual: considera relevante qualquer fragmento no Top-10
   com mesmo chunk_id, texto idêntico (duplicata), mesmo contrato_id ou similaridade lexical
   de Jaccard >= LIMIAR_JACCARD_CONTEXTUAL sobre tokens sem stopwords.

Calcula rigorosamente as métricas para os limiares K in {1, 3, 5, 10}:
- Recall@K (e Recall_ctx@K como Taxa de Sucesso contextual até K)
- Precision@K (e Precision_ctx@K como proporção de equivalentes contextuais até K)
- MRR / MRR@10 (e MRR_ctx@10)
- NDCG@K (e NDCG_ctx@K)

Produz:
1. 'data/metricas_individuais_por_query.csv': Métricas estritas e contextuais por consulta e modelo.
2. 'resultados/tabela_metricas_global.csv' e 'resultados/tabela_metricas_contextual_global.csv'.
3. 'resultados/tabela_metricas_por_eixo.csv' e 'resultados/tabela_metricas_contextual_por_eixo.csv'.
4. 'resultados/tabela_metricas_latex.tex': Tabelas LaTeX (Estrita e Contextual) prontas para o TCC.
"""

import sys
import math
import importlib
import pandas as pd

from config_experimento import (
    DIR_DADOS,
    DIR_RESULTADOS,
    MODELOS,
    VALORES_K,
    LIMIAR_JACCARD_CONTEXTUAL
)

# Configurar stdout para UTF-8 no Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def _garantir_enriquecimento_contextual(df_resumo, df_top10):
    """
    Garante que 'df_resumo' e 'df_top10' contenham as colunas de equivalência contextual,
    computando-as via DuckDB apenas se ainda não estiverem presentes nos CSVs.
    """
    cols_resumo_ok = "rank_posicao_contextual" in df_resumo.columns
    cols_top10_ok = (
        df_top10 is not None
        and {"eh_relevante_contextual", "texto_identico", "mesmo_contrato", "jaccard_lexico"}.issubset(df_top10.columns)
    )
    if cols_resumo_ok and cols_top10_ok:
        return df_resumo, df_top10

    if df_top10 is None or df_top10.empty:
        raise FileNotFoundError(
            "Arquivo 'ranking_top10_detalhado.csv' necessário para o cálculo contextual. "
            "Execute '2_busca_ranqueamento.py'!"
        )

    print("[INFO] Enriquecendo ranking Top-10 com critérios de Equivalência Contextual via DuckDB...")
    mod_busca = importlib.import_module("2_busca_ranqueamento")
    df_resumo_enr, df_top10_enr = mod_busca.enriquecer_equivalencia_contextual(
        df_resumo, df_top10, limiar_jaccard=LIMIAR_JACCARD_CONTEXTUAL
    )
    df_resumo_enr.to_csv(DIR_DADOS / "resultados_ranqueamento.csv", index=False, encoding="utf-8")
    df_top10_enr.to_csv(DIR_DADOS / "ranking_top10_detalhado.csv", index=False, encoding="utf-8")
    print("[PERSISTÊNCIA] CSVs de ranqueamento atualizados com flags de equivalência contextual.")
    return df_resumo_enr, df_top10_enr


def _computar_bloco_metricas(rank, sufixo="", contagens_top_k=None):
    """Computa RR, Recall@K, Precision@K e NDCG@K para um determinado rank de primeiro acerto."""
    out = {}
    if sufixo == "":
        out["reciprocal_rank"] = (1.0 / rank) if rank > 0 else 0.0
        out["reciprocal_rank@10"] = (1.0 / rank) if (0 < rank <= 10) else 0.0
    else:
        out[f"reciprocal_rank{sufixo}@10"] = (1.0 / rank) if (0 < rank <= 10) else 0.0

    for k in VALORES_K:
        hit = 1.0 if (0 < rank <= k) else 0.0
        out[f"recall{sufixo}@{k}"] = hit
        if contagens_top_k is not None:
            out[f"precision{sufixo}@{k}"] = contagens_top_k[k] / float(k)
        else:
            out[f"precision{sufixo}@{k}"] = hit / float(k)
        out[f"ndcg{sufixo}@{k}"] = (1.0 / math.log2(rank + 1)) if hit == 1.0 else 0.0
    return out


def calcular_metricas_por_query():
    """
    Lê 'resultados_ranqueamento.csv' e 'ranking_top10_detalhado.csv' e computa
    métricas Estritas e de Equivalência Contextual para cada consulta e modelo.
    """
    caminho_resumo = DIR_DADOS / "resultados_ranqueamento.csv"
    caminho_top10 = DIR_DADOS / "ranking_top10_detalhado.csv"
    if not caminho_resumo.exists():
        raise FileNotFoundError(
            f"Arquivo {caminho_resumo} não encontrado. Execute primeiro '2_busca_ranqueamento.py'!"
        )

    df_resumo = pd.read_csv(caminho_resumo)
    df_top10 = pd.read_csv(caminho_top10) if caminho_top10.exists() else None
    df_resumo, df_top10 = _garantir_enriquecimento_contextual(df_resumo, df_top10)

    # Indexar ranks de acertos contextuais no Top-10 por (modelo, query_id)
    acertos_ctx = df_top10[df_top10["eh_relevante_contextual"] == True]
    mapa_ranks_ctx = (
        acertos_ctx.groupby(["modelo", "query_id"])["rank"].apply(list).to_dict()
        if not acertos_ctx.empty else {}
    )

    linhas_metricas = []

    for _, row in df_resumo.iterrows():
        qid = row["query_id"]
        modelo = row["modelo"]
        nome_mod = row.get("nome_modelo", MODELOS.get(modelo, {}).get("nome_exibicao", modelo))
        eixo = row["eixo_tematico"]
        rank = int(row["rank_posicao"])
        rank_ctx = int(row["rank_posicao_contextual"])

        linha = {
            "query_id": qid,
            "modelo": modelo,
            "nome_modelo": nome_mod,
            "eixo_tematico": eixo,
            "rank_posicao": rank,
            "rank_posicao_contextual": rank_ctx,
        }

        # Métricas Estritas
        linha.update(_computar_bloco_metricas(rank))

        # Métricas de Equivalência Contextual (Precision_ctx@K conta todos equivalentes no Top-K)
        ranks_validos = mapa_ranks_ctx.get((modelo, qid), [])
        contagens_ctx_k = {k: sum(1 for r in ranks_validos if r <= k) for k in VALORES_K}
        linha.update(_computar_bloco_metricas(rank_ctx, sufixo="_ctx", contagens_top_k=contagens_ctx_k))

        linhas_metricas.append(linha)

    df_metricas_query = pd.DataFrame(linhas_metricas)
    caminho_saida = DIR_DADOS / "metricas_individuais_por_query.csv"
    df_metricas_query.to_csv(caminho_saida, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Métricas por consulta (estritas e contextuais) salvas em: {caminho_saida}")

    return df_metricas_query


def _colunas_metricas(sufixo="", incluir_precision=True, incluir_rr_completo=True):
    """Lista ordenada de colunas de métricas para tabelas globais e por eixo."""
    cols = []
    if incluir_rr_completo:
        cols.append("reciprocal_rank")
    cols.append(f"reciprocal_rank{sufixo}@10")
    cols.extend([f"recall{sufixo}@{k}" for k in VALORES_K])
    if incluir_precision:
        cols.extend([f"precision{sufixo}@{k}" for k in VALORES_K])
    cols.extend([f"ndcg{sufixo}@{k}" for k in VALORES_K])
    return cols


def _agregar_tabela_metricas(df_metricas_query, chaves_grupo, sufixo, nome_arquivo, descricao_log, incluir_precision=True):
    """Agrupa métricas estritas ou contextuais e persiste em CSV."""
    colunas = _colunas_metricas(
        sufixo=sufixo,
        incluir_precision=incluir_precision,
        incluir_rr_completo=(sufixo == "")
    )
    colunas_existentes = [c for c in colunas if c in df_metricas_query.columns]
    df_tab = df_metricas_query.groupby(chaves_grupo)[colunas_existentes].mean().reset_index()

    caminho_csv = DIR_RESULTADOS / nome_arquivo
    df_tab.to_csv(caminho_csv, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] {descricao_log} salva em: {caminho_csv}")
    return df_tab


def gerar_tabela_global(df_metricas_query):
    """Agrupa as métricas estritas por modelo (100 consultas)."""
    return _agregar_tabela_metricas(
        df_metricas_query,
        ["modelo", "nome_modelo"],
        sufixo="",
        nome_arquivo="tabela_metricas_global.csv",
        descricao_log="Tabela global estrita de métricas",
        incluir_precision=True
    )


def gerar_tabela_contextual_global(df_metricas_query):
    """Agrupa as métricas de equivalência contextual por modelo (100 consultas)."""
    return _agregar_tabela_metricas(
        df_metricas_query,
        ["modelo", "nome_modelo"],
        sufixo="_ctx",
        nome_arquivo="tabela_metricas_contextual_global.csv",
        descricao_log="Tabela global contextual de métricas",
        incluir_precision=True
    )


def gerar_tabela_por_eixo(df_metricas_query):
    """Segmenta o desempenho estrito por eixo temático (Seção 3.2.2)."""
    return _agregar_tabela_metricas(
        df_metricas_query,
        ["eixo_tematico", "modelo", "nome_modelo"],
        sufixo="",
        nome_arquivo="tabela_metricas_por_eixo.csv",
        descricao_log="Tabela estrita por eixo temático",
        incluir_precision=False
    )


def gerar_tabela_contextual_por_eixo(df_metricas_query):
    """Segmenta o desempenho sob equivalência contextual por eixo temático."""
    return _agregar_tabela_metricas(
        df_metricas_query,
        ["eixo_tematico", "modelo", "nome_modelo"],
        sufixo="_ctx",
        nome_arquivo="tabela_metricas_contextual_por_eixo.csv",
        descricao_log="Tabela contextual por eixo temático",
        incluir_precision=False
    )


def _montar_bloco_latex_metricas(df_tab, metricas_chave, caption, label):
    """Formata um bloco \\begin{table}...\\end{table} destacando em negrito os maiores valores."""
    melhores_valores = {col: df_tab[col].max() for col, _ in metricas_chave}

    linhas_tabela = []
    for _, row in df_tab.iterrows():
        nome = row["nome_modelo"]
        valores_fmt = []
        for col, _ in metricas_chave:
            val = row[col]
            val_str = f"{val:.4f}"
            if math.isclose(val, melhores_valores[col], abs_tol=1e-5):
                val_str = f"\\textbf{{{val_str}}}"
            valores_fmt.append(val_str)
        linhas_tabela.append(f"    {nome} & " + " & ".join(valores_fmt) + " \\\\")

    corpo_tabela = "\n".join(linhas_tabela)
    col_rr_label = metricas_chave[0][1]

    return f"""\\begin{{table}}[htbp]
\\centering
\\caption{{{caption}}}
\\label{{{label}}}
\\resizebox{{\\textwidth}}{{!}}{{
\\begin{{tabular}}{{l|c|cccc|cccc}}
\\hline
\\textbf{{Modelo}} & \\textbf{{{col_rr_label}}} & \\multicolumn{{4}}{{c|}}{{\\textbf{{Recall@K}}}} & \\multicolumn{{4}}{{c}}{{\\textbf{{NDCG@K}}}} \\\\
 & & \\textbf{{K=1}} & \\textbf{{K=3}} & \\textbf{{K=5}} & \\textbf{{K=10}} & \\textbf{{K=1}} & \\textbf{{K=3}} & \\textbf{{K=5}} & \\textbf{{K=10}} \\\\
\\hline
{corpo_tabela}
\\hline
\\end{{tabular}}
}}
\\end{{table}}"""


def exportar_tabela_latex(df_global, df_eixo=None, df_ctx_global=None):
    """
    Gera fragmentos de código LaTeX (avaliação estrita e contextual) prontos para colar no TCC.
    Destaca em negrito os maiores valores de cada coluna.
    """
    caminho_latex = DIR_RESULTADOS / "tabela_metricas_latex.tex"

    metricas_estritas = [
        ("reciprocal_rank", "MRR"),
        ("recall@1", "R@1"),
        ("recall@3", "R@3"),
        ("recall@5", "R@5"),
        ("recall@10", "R@10"),
        ("ndcg@1", "NDCG@1"),
        ("ndcg@3", "NDCG@3"),
        ("ndcg@5", "NDCG@5"),
        ("ndcg@10", "NDCG@10")
    ]
    blocos = [
        "% Tabela gerada automaticamente para a Seção 3.2.4 do TCC (Dupla Avaliação)",
        _montar_bloco_latex_metricas(
            df_global,
            metricas_estritas,
            "Comparativo Global de Eficácia de Recuperação da Informação --- Avaliação Estrita (N=100 consultas).",
            "tab:resultado_global_metricas"
        )
    ]

    if df_ctx_global is not None and not df_ctx_global.empty:
        metricas_ctx = [
            ("reciprocal_rank_ctx@10", "MRR@10"),
            ("recall_ctx@1", "R@1"),
            ("recall_ctx@3", "R@3"),
            ("recall_ctx@5", "R@5"),
            ("recall_ctx@10", "R@10"),
            ("ndcg_ctx@1", "NDCG@1"),
            ("ndcg_ctx@3", "NDCG@3"),
            ("ndcg_ctx@5", "NDCG@5"),
            ("ndcg_ctx@10", "NDCG@10")
        ]
        blocos.append(
            _montar_bloco_latex_metricas(
                df_ctx_global,
                metricas_ctx,
                "Comparativo Global sob Equivalência Contextual no Top-10 (N=100 consultas).",
                "tab:resultado_contextual_global_metricas"
            )
        )

    latex_code = "\n\n".join(blocos) + "\n"
    with open(caminho_latex, "w", encoding="utf-8") as f:
        f.write(latex_code)

    print(f"[PERSISTÊNCIA] Código LaTeX gerado com sucesso em: {caminho_latex}")


def _imprimir_quadro_terminal(df_tab, titulo, sufixo=""):
    """Exibe um resumo formatado para métricas estritas ou contextuais."""
    col_rr = "reciprocal_rank" if sufixo == "" else "reciprocal_rank_ctx@10"
    nome_rr = "MRR" if sufixo == "" else "MRR_ctx@10"
    colunas_print = [
        "nome_modelo", col_rr,
        f"recall{sufixo}@1", f"recall{sufixo}@5", f"recall{sufixo}@10",
        f"ndcg{sufixo}@5", f"ndcg{sufixo}@10"
    ]
    nomes_exibicao = ["Modelo", nome_rr, "Recall@1", "Recall@5", "Recall@10", "NDCG@5", "NDCG@10"]

    print("\n" + "=" * 95)
    print(titulo.center(95))
    print("=" * 95)
    sub_df = df_tab[colunas_print].copy()
    sub_df.columns = nomes_exibicao
    for c in nomes_exibicao[1:]:
        sub_df[c] = sub_df[c].apply(lambda x: f"{x:.4f}")
    print(sub_df.to_string(index=False))
    print("=" * 95)


def exibir_resumo_terminal(df_global, df_ctx_global=None):
    """Exibe no terminal o resumo consolidado da Dupla Avaliação."""
    _imprimir_quadro_terminal(df_global, "RESULTADOS GLOBAIS ESTRITOS (SEÇÃO 3.2.4)", sufixo="")
    if df_ctx_global is not None and not df_ctx_global.empty:
        _imprimir_quadro_terminal(
            df_ctx_global,
            "RESULTADOS GLOBAIS SOB EQUIVALÊNCIA CONTEXTUAL (TOP-10)",
            sufixo="_ctx"
        )
    print()


if __name__ == "__main__":
    df_queries = calcular_metricas_por_query()
    df_global = gerar_tabela_global(df_queries)
    df_eixo = gerar_tabela_por_eixo(df_queries)
    df_ctx_global = gerar_tabela_contextual_global(df_queries)
    df_ctx_eixo = gerar_tabela_contextual_por_eixo(df_queries)
    exportar_tabela_latex(df_global, df_eixo, df_ctx_global)
    exibir_resumo_terminal(df_global, df_ctx_global)
