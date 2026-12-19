"""
4_testes_estatisticos_eficiencia.py
Implementa a Seção 3.2.5 do TCC com Rigor Estatístico Avançado (Demšar, 2006):

1. Teste Omnibus de Friedman (scipy.stats.friedmanchisquare):
   Verifica a hipótese nula global de que os 4 modelos possuem desempenhos equivalentes.
   Necessário antes da realização de testes pareados.

2. Teste de Postos Sinalizados de Wilcoxon Pareado com:
   - Correção de Comparações Múltiplas de Holm-Bonferroni (controlando FWER para as 6 comparações);
   - Tamanho do Efeito (Effect Size - r de Rosenthal: r = Z / sqrt(N));
   - Interpretação qualitativa da magnitude (Desprezível, Pequeno, Moderado, Grande).

3. Eficiência Operacional e Custo Computacional:
   - Latência média, mediana, desvio padrão e P95 de inferência (ms);
   - Latência média de busca vetorial contra 139.032 chunks (ms);
   - Pegada de memória e regime (On-Premise vs Nuvem).

4. Gráficos científicos de alta resolução (PNG 300 DPI e PDF vetorial) em 'resultados/graficos/'.
5. Exportação automática de tabelas acadêmicas em CSV e LaTeX para 'resultados/'.
"""

import sys
import itertools
import numpy as np
import pandas as pd
from scipy import stats

# Configurar diretório de cache do Matplotlib
import os
os.environ["MPLCONFIGDIR"] = os.path.expanduser("~/.matplotlib_tmp")

import matplotlib.pyplot as plt
import seaborn as sns

from config_experimento import (
    DIR_DADOS,
    DIR_RESULTADOS,
    DIR_GRAFICOS,
    MODELOS,
    VALORES_K,
    ALPHA_WILCOXON,
    EIXOS_TEMATICOS,
    NOMES_EIXOS
)

# Configurar stdout para UTF-8 no Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# Configurar estilo visual acadêmico
sns.set_theme(style="whitegrid", font="sans-serif")
plt.rcParams.update({
    "font.size": 11,
    "axes.labelsize": 12,
    "axes.titlesize": 13,
    "xtick.labelsize": 10,
    "ytick.labelsize": 10,
    "legend.fontsize": 10,
    "figure.titlesize": 14
})

PALETA_CORES = {
    "openai": "#1f77b4",     # Azul clássico
    "bge_m3": "#ff7f0e",     # Laranja
    "e5": "#2ca02c",         # Verde
    "bertimbau": "#d62728"   # Vermelho
}


def carregar_dados_experimento():
    """Carrega as tabelas geradas pelas etapas 2 e 3."""
    caminho_metricas = DIR_DADOS / "metricas_individuais_por_query.csv"
    caminho_resumo = DIR_DADOS / "resultados_ranqueamento.csv"
    caminho_latencias = DIR_DADOS / "query_latencias.csv"

    if not caminho_metricas.exists():
        raise FileNotFoundError(
            f"Arquivo {caminho_metricas} não encontrado. Execute primeiro '3_calcular_metricas.py'!"
        )

    df_metricas = pd.read_csv(caminho_metricas)
    df_resumo = pd.read_csv(caminho_resumo) if caminho_resumo.exists() else None
    df_latencias = pd.read_csv(caminho_latencias) if caminho_latencias.exists() else None

    return df_metricas, df_resumo, df_latencias


def executar_teste_friedman(df_metricas):
    """
    Executa o Teste Não Paramétrico Omnibus de Friedman (Demšar, 2006).
    Compara simultaneamente os 4 modelos para avaliar se há diferença estatística global.
    """
    modelos_presentes = [m for m in MODELOS.keys() if m in df_metricas["modelo"].unique()]
    candidatas = [
        "ndcg@10", "recall@10", "reciprocal_rank",
        "ndcg_ctx@10", "recall_ctx@10", "reciprocal_rank_ctx@10"
    ]
    metricas_avaliar = [m for m in candidatas if m in df_metricas.columns]

    linhas_friedman = []

    for metrica in metricas_avaliar:
        piv = df_metricas.pivot(index="query_id", columns="modelo", values=metrica)[modelos_presentes]
        arrays_modelos = [piv[m].values for m in modelos_presentes]

        stat_q, p_val = stats.friedmanchisquare(*arrays_modelos)
        df_graus = len(modelos_presentes) - 1
        sig = bool(p_val < ALPHA_WILCOXON)

        interpretacao = (
            f"Diferença global altamente significativa (p < 0.05). "
            f"Rejeita-se H0; autoriza-se a análise pareada post-hoc."
            if sig else
            f"Sem diferença global detectada (p >= 0.05)."
        )

        linhas_friedman.append({
            "metrica": metrica,
            "qui_quadrado_friedman": round(stat_q, 4),
            "graus_liberdade": df_graus,
            "p_valor": p_val,
            "significativo_alfa_005": sig,
            "interpretacao": interpretacao
        })

    df_friedman = pd.DataFrame(linhas_friedman)
    caminho_csv = DIR_RESULTADOS / "tabela_friedman.csv"
    df_friedman.to_csv(caminho_csv, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Teste de Friedman salvo em: {caminho_csv}")

    # Exportar LaTeX do Friedman
    exportar_tabela_friedman_latex(df_friedman)

    return df_friedman


def exportar_tabela_friedman_latex(df_friedman):
    """Gera tabela LaTeX para o teste Omnibus de Friedman."""
    caminho_latex = DIR_RESULTADOS / "tabela_friedman_latex.tex"

    linhas = []
    nomes_metricas = {
        "ndcg@10": "NDCG@10 (Estrito)",
        "recall@10": "Recall@10 (Estrito)",
        "reciprocal_rank": "MRR (Estrito)",
        "ndcg_ctx@10": "NDCG@10 (Contextual)",
        "recall_ctx@10": "Recall@10 (Contextual)",
        "reciprocal_rank_ctx@10": "MRR@10 (Contextual)"
    }

    for _, r in df_friedman.iterrows():
        p_str = "< 0,0001" if r["p_valor"] < 0.0001 else f"{r['p_valor']:.4f}"
        sig_str = "\\textbf{Sim ($p < 0,05$)}" if r["significativo_alfa_005"] else "Não"
        linha = (
            f"    {nomes_metricas.get(r['metrica'], r['metrica'])} & "
            f"{r['graus_liberdade']} & {r['qui_quadrado_friedman']:.2f} & "
            f"{p_str} & {sig_str} \\\\"
        )
        linhas.append(linha)

    corpo = "\n".join(linhas)
    latex_code = f"""% Teste Omnibus de Friedman (Demšar, 2006)
\\begin{{table}}[H]
\\centering
\\caption{{Teste Omnibus Não Paramétrico de Friedman para Comparação Global entre os Modelos ($N=100$ consultas, $k=4$ modelos).}}
\\label{{tab:teste_friedman_global}}
\\resizebox{{\\textwidth}}{{!}}{{
\\begin{{tabular}}{{l|c|c|c|c}}
\\hline
\\textbf{{Métrica Avaliada}} & \\textbf{{Graus de Liberdade ($df$)}} & \\textbf{{Estatística $\\chi_F^2$}} & \\textbf{{p-valor}} & \\textbf{{Rejeita $H_0$ ($\\alpha=0,05$)}} \\\\
\\hline
{corpo}
\\hline
\\end{{tabular}}
}}
\\end{{table}}
"""
    with open(caminho_latex, "w", encoding="utf-8") as f:
        f.write(latex_code)
    print(f"[PERSISTÊNCIA] Tabela LaTeX do Friedman salva em: {caminho_latex}")


def classificar_magnitude_r(r_abs):
    """Classifica o tamanho do efeito conforme Rosenthal (1991) e Cohen."""
    if r_abs < 0.1:
        return "Desprezível"
    elif r_abs < 0.3:
        return "Pequeno"
    elif r_abs < 0.5:
        return "Moderado"
    else:
        return "Grande"


def executar_testes_wilcoxon(df_metricas):
    """
    Executa testes de Wilcoxon pareados com correção de Holm-Bonferroni
    e cálculo do Tamanho do Efeito (r de Rosenthal).
    """
    modelos_presentes = [m for m in MODELOS.keys() if m in df_metricas["modelo"].unique()]
    candidatas = [
        "ndcg@10", "recall@10", "reciprocal_rank", "ndcg@5", "recall@5",
        "ndcg_ctx@10", "recall_ctx@10", "reciprocal_rank_ctx@10"
    ]
    metricas_avaliar = [m for m in candidatas if m in df_metricas.columns]

    resultados_wilcoxon = []
    pares = list(itertools.combinations(modelos_presentes, 2))

    for metrica in metricas_avaliar:
        resultados_metrica = []

        for mod_a, mod_b in pares:
            nome_a = MODELOS[mod_a]["nome_exibicao"]
            nome_b = MODELOS[mod_b]["nome_exibicao"]

            sub_a = df_metricas[df_metricas["modelo"] == mod_a].sort_values("query_id")
            sub_b = df_metricas[df_metricas["modelo"] == mod_b].sort_values("query_id")

            # Garantir alinhamento perfeito de consultas
            comuns = sorted(list(set(sub_a["query_id"]).intersection(set(sub_b["query_id"]))))
            sub_a = sub_a[sub_a["query_id"].isin(comuns)].sort_values("query_id")
            sub_b = sub_b[sub_b["query_id"].isin(comuns)].sort_values("query_id")

            val_a = sub_a[metrica].values
            val_b = sub_b[metrica].values

            media_a = float(np.mean(val_a))
            media_b = float(np.mean(val_b))
            diff = val_a - val_b
            n_pares = len(val_a)

            if np.all(diff == 0):
                w_stat = 0.0
                p_val = 1.0
                z_score = 0.0
                r_effect = 0.0
            else:
                try:
                    res_teste = stats.wilcoxon(val_a, val_b, zero_method="wilcox", alternative="two-sided")
                    w_stat = float(res_teste.statistic)
                    p_val = float(res_teste.pvalue)

                    # Z-score aproximado via distribuição normal inversa
                    if p_val > 0 and p_val < 1:
                        z_score = float(stats.norm.ppf(1.0 - p_val / 2.0))
                    else:
                        z_score = 0.0

                    # Tamanho do Efeito r de Rosenthal: r = Z / sqrt(N)
                    r_effect = z_score / np.sqrt(n_pares)

                except Exception:
                    w_stat = np.nan
                    p_val = 1.0
                    z_score = 0.0
                    r_effect = 0.0

            resultados_metrica.append({
                "modelo_a": mod_a,
                "nome_modelo_a": nome_a,
                "modelo_b": mod_b,
                "nome_modelo_b": nome_b,
                "metrica": metrica,
                "media_a": media_a,
                "media_b": media_b,
                "diferenca_medias": media_a - media_b,
                "estatistica_w": w_stat,
                "p_valor_original": p_val,
                "z_score": z_score,
                "tamanho_efeito_r": r_effect,
                "magnitude_efeito": classificar_magnitude_r(abs(r_effect))
            })

        # Aplicação da Correção de Holm-Bonferroni (para os m=6 pares da métrica)
        df_par_metrica = pd.DataFrame(resultados_metrica)
        df_par_metrica = df_par_metrica.sort_values("p_valor_original").reset_index(drop=True)
        num_testes = len(df_par_metrica)

        holm_alphas = [ALPHA_WILCOXON / (num_testes - i) for i in range(num_testes)]
        df_par_metrica["limiar_holm"] = holm_alphas

        # Determinar significância com interrupção passo-a-passo (Step-Down)
        sig_holm = []
        parou = False
        for i, row in df_par_metrica.iterrows():
            if not parou and row["p_valor_original"] < row["limiar_holm"]:
                sig_holm.append(True)
            else:
                parou = True
                sig_holm.append(False)

        df_par_metrica["significativo_holm"] = sig_holm

        # Conclusões textuais enriquecidas
        conclusoes = []
        for _, row in df_par_metrica.iterrows():
            if row["significativo_holm"]:
                vencedor = row["nome_modelo_a"] if row["media_a"] > row["media_b"] else row["nome_modelo_b"]
                conclusoes.append(
                    f"Diferença Significativa ({vencedor} superior, efeito {row['magnitude_efeito']}, p_ajustado < alpha)"
                )
            else:
                conclusoes.append("Diferença Não Significativa após correção de Holm")

        df_par_metrica["conclusao"] = conclusoes
        resultados_wilcoxon.extend(df_par_metrica.to_dict(orient="records"))

    df_wilcoxon = pd.DataFrame(resultados_wilcoxon)
    caminho_csv = DIR_RESULTADOS / "tabela_wilcoxon.csv"
    df_wilcoxon.to_csv(caminho_csv, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Testes de Wilcoxon (com Holm e Tamanho do Efeito) salvos em: {caminho_csv}")

    # Exportar tabela LaTeX de Wilcoxon com Holm e Tamanho do Efeito
    exportar_tabela_wilcoxon_latex(df_wilcoxon)

    return df_wilcoxon


def _montar_bloco_wilcoxon_latex(sub_df, caption, label):
    """Monta um bloco de tabela LaTeX de Wilcoxon com correção de Holm e tamanho do efeito r."""
    linhas = []
    for _, r in sub_df.iterrows():
        p_str = "< 0,0001" if r["p_valor_original"] < 0.0001 else f"{r['p_valor_original']:.4f}"
        sig_str = "\\textbf{Sim}" if r["significativo_holm"] else "Não"
        linha = (
            f"    {r['nome_modelo_a']} vs {r['nome_modelo_b']} & "
            f"{r['diferenca_medias']:+.4f} & {r['estatistica_w']:.1f} & "
            f"{p_str} & {r['limiar_holm']:.4f} & {sig_str} & "
            f"{r['tamanho_efeito_r']:.3f} ({r['magnitude_efeito']}) \\\\"
        )
        linhas.append(linha)

    corpo = "\n".join(linhas)
    return f"""\\begin{{table}}[htbp]
\\centering
\\caption{{{caption}}}
\\label{{{label}}}
\\resizebox{{\\textwidth}}{{!}}{{
\\begin{{tabular}}{{l|c|c|c|c|c|c}}
\\hline
\\textbf{{Comparação Pareada}} & \\textbf{{Diferença (A - B)}} & \\textbf{{Estatística $W$}} & \\textbf{{p-valor}} & \\textbf{{Limiar Holm ($\\alpha_i$)}} & \\textbf{{Signif. FWER}} & \\textbf{{Tamanho Efeito ($r$)}} \\\\
\\hline
{corpo}
\\hline
\\end{{tabular}}
}}
\\end{{table}}"""


def exportar_tabela_wilcoxon_latex(df_wilcoxon):
    """Gera tabelas LaTeX (NDCG@10 Estrito e Contextual) com Holm e Tamanho do Efeito r."""
    caminho_latex = DIR_RESULTADOS / "tabela_wilcoxon_latex.tex"
    blocos = ["% Teste de Wilcoxon Pareado com Correção de Holm e Tamanho do Efeito (Demšar, 2006)"]

    sub_ndcg = df_wilcoxon[df_wilcoxon["metrica"] == "ndcg@10"].copy()
    if not sub_ndcg.empty:
        blocos.append(
            _montar_bloco_wilcoxon_latex(
                sub_ndcg,
                "Teste de Postos Sinalizados de Wilcoxon Pareado para a métrica NDCG@10 (Avaliação Estrita) com Correção de Holm-Bonferroni e Tamanho do Efeito $r$ de Rosenthal ($N=100$).",
                "tab:teste_wilcoxon_ndcg10"
            )
        )

    sub_ctx = df_wilcoxon[df_wilcoxon["metrica"] == "ndcg_ctx@10"].copy()
    if not sub_ctx.empty:
        blocos.append(
            _montar_bloco_wilcoxon_latex(
                sub_ctx,
                "Teste de Postos Sinalizados de Wilcoxon Pareado para a métrica NDCG@10 sob Equivalência Contextual com Correção de Holm-Bonferroni e Tamanho do Efeito $r$ de Rosenthal ($N=100$).",
                "tab:teste_wilcoxon_ndcg10_contextual"
            )
        )

    with open(caminho_latex, "w", encoding="utf-8") as f:
        f.write("\n\n".join(blocos) + "\n")
    print(f"[PERSISTÊNCIA] Tabela LaTeX do Wilcoxon com Holm salva em: {caminho_latex}")


def consolidar_eficiencia(df_resumo, df_latencias):
    """
    Consolida métricas de latência e consumo computacional conforme Seção 3.2.5.
    """
    linhas_eficiencia = []
    num_chunks = 139032

    for mod_key, mod_info in MODELOS.items():
        dim = mod_info["dimensao"]
        tipo = mod_info["tipo"]
        nome_exib = mod_info["nome_exibicao"]

        tamanho_mb = (num_chunks * dim * 4) / (1024 * 1024)

        if df_latencias is not None and not df_latencias.empty:
            sub_lat = df_latencias[df_latencias["modelo"] == mod_key]["latencia_ms"]
            if not sub_lat.empty:
                lat_inf_media = float(sub_lat.mean())
                lat_inf_mediana = float(sub_lat.median())
                lat_inf_std = float(sub_lat.std())
                lat_inf_p95 = float(np.percentile(sub_lat, 95))
            else:
                lat_inf_media = lat_inf_mediana = lat_inf_std = lat_inf_p95 = np.nan
        else:
            lat_inf_media = lat_inf_mediana = lat_inf_std = lat_inf_p95 = np.nan

        if df_resumo is not None and not df_resumo.empty:
            sub_busca = df_resumo[df_resumo["modelo"] == mod_key]["tempo_busca_ms"]
            if not sub_busca.empty:
                lat_busca_media = float(sub_busca.mean())
                lat_busca_mediana = float(sub_busca.median())
            else:
                lat_busca_media = lat_busca_mediana = np.nan
        else:
            lat_busca_media = lat_busca_mediana = np.nan

        linhas_eficiencia.append({
            "modelo": mod_key,
            "nome_modelo": nome_exib,
            "tipo_arquitetura": tipo,
            "dimensao_vetorial": dim,
            "memoria_chunks_mb": round(tamanho_mb, 2),
            "latencia_inferencia_media_ms": round(lat_inf_media, 2),
            "latencia_inferencia_std_ms": round(lat_inf_std, 2),
            "latencia_inferencia_mediana_ms": round(lat_inf_mediana, 2),
            "latencia_inferencia_p95_ms": round(lat_inf_p95, 2),
            "latencia_busca_media_ms": round(lat_busca_media, 2)
        })

    df_eficiencia = pd.DataFrame(linhas_eficiencia)
    caminho_csv = DIR_RESULTADOS / "tabela_eficiencia.csv"
    df_eficiencia.to_csv(caminho_csv, index=False, encoding="utf-8")
    print(f"[PERSISTÊNCIA] Métricas de eficiência salvas em: {caminho_csv}")

    exportar_tabela_eficiencia_latex(df_eficiencia)
    return df_eficiencia


def exportar_tabela_eficiencia_latex(df_eficiencia):
    """Exporta a tabela de eficiência e custo para formato LaTeX."""
    caminho_latex = DIR_RESULTADOS / "tabela_eficiencia_latex.tex"

    linhas = []
    for _, r in df_eficiencia.iterrows():
        inf_str = f"{r['latencia_inferencia_media_ms']:.1f} $\\pm$ {r['latencia_inferencia_std_ms']:.1f}" if not np.isnan(r['latencia_inferencia_media_ms']) else "--"
        busca_str = f"{r['latencia_busca_media_ms']:.1f}" if not np.isnan(r['latencia_busca_media_ms']) else "--"
        linha = (
            f"    {r['nome_modelo']} & {r['tipo_arquitetura']} & {r['dimensao_vetorial']} & "
            f"{r['memoria_chunks_mb']:.1f} MB & {inf_str} & {busca_str} \\\\"
        )
        linhas.append(linha)

    corpo = "\n".join(linhas)
    latex_code = f"""% Perfil de Eficiência Computacional (Seção 3.2.5 do TCC)
\\begin{{table}}[htbp]
\\centering
\\caption{{Perfil de Eficiência Computacional e Recursos Operacionais (Corpus N = 139.032 chunks).}}
\\label{{tab:eficiencia_operacional}}
\\resizebox{{\\textwidth}}{{!}}{{
\\begin{{tabular}}{{l|l|c|c|c|c}}
\\hline
\\textbf{{Modelo}} & \\textbf{{Tipo de Regime}} & \\textbf{{Dimensão}} & \\textbf{{Memória Acervo}} & \\textbf{{Latência Inferência (ms)}} & \\textbf{{Latência Busca (ms)}} \\\\
\\hline
{corpo}
\\hline
\\end{{tabular}}
}}
\\end{{table}}
"""
    with open(caminho_latex, "w", encoding="utf-8") as f:
        f.write(latex_code)
    print(f"[PERSISTÊNCIA] Tabela LaTeX de eficiência salva em: {caminho_latex}")


def gerar_graficos_publicacao(df_metricas, df_latencias):
    """Gera figuras em alta definição (300 DPI e PDF)."""
    print("[INFO] Gerando gráficos científicos de alta definição...")

    # 1. Curva de Recall@K
    plt.figure(figsize=(8, 5))
    for mod_key, mod_info in MODELOS.items():
        if mod_key not in df_metricas["modelo"].unique():
            continue
        sub = df_metricas[df_metricas["modelo"] == mod_key]
        recalls = [sub[f"recall@{k}"].mean() for k in VALORES_K]
        cor = PALETA_CORES.get(mod_key, "#333333")
        plt.plot(
            VALORES_K, recalls,
            marker="o", linewidth=2.2, markersize=7,
            label=mod_info["nome_exibicao"], color=cor
        )

    plt.title("Evolução do Recall@K em função do tamanho da janela de corte K")
    plt.xlabel("Limiar de Corte (K)")
    plt.ylabel("Recall@K")
    plt.xticks(VALORES_K)
    plt.ylim(0.0, 1.05)
    plt.legend(title="Modelos de Embedding", loc="upper right", frameon=True)
    plt.tight_layout()
    plt.savefig(DIR_GRAFICOS / "curva_recall_k.png", dpi=300)
    plt.savefig(DIR_GRAFICOS / "curva_recall_k.pdf")
    plt.close()

    # 2. Curva de NDCG@K
    plt.figure(figsize=(8, 5))
    for mod_key, mod_info in MODELOS.items():
        if mod_key not in df_metricas["modelo"].unique():
            continue
        sub = df_metricas[df_metricas["modelo"] == mod_key]
        ndcgs = [sub[f"ndcg@{k}"].mean() for k in VALORES_K]
        cor = PALETA_CORES.get(mod_key, "#333333")
        plt.plot(
            VALORES_K, ndcgs,
            marker="s", linewidth=2.2, markersize=7,
            label=mod_info["nome_exibicao"], color=cor
        )

    plt.title("Qualidade de Ordenamento (NDCG@K) nos diferentes cortes K")
    plt.xlabel("Limiar de Corte (K)")
    plt.ylabel("NDCG@K")
    plt.xticks(VALORES_K)
    plt.ylim(0.0, 1.05)
    plt.legend(title="Modelos de Embedding", loc="upper right", frameon=True)
    plt.tight_layout()
    plt.savefig(DIR_GRAFICOS / "curva_ndcg_k.png", dpi=300)
    plt.savefig(DIR_GRAFICOS / "curva_ndcg_k.pdf")
    plt.close()

    # 3. Comparativo de MRR Global e por Eixo Temático
    plt.figure(figsize=(10, 5.5))
    df_mrr = df_metricas.groupby(["eixo_tematico", "nome_modelo"])["reciprocal_rank"].mean().reset_index()
    df_mrr_global = df_metricas.groupby("nome_modelo")["reciprocal_rank"].mean().reset_index()
    df_mrr_global["eixo_tematico"] = "Global (Todas)"
    df_mrr_comb = pd.concat([df_mrr, df_mrr_global], ignore_index=True)

    df_mrr_comb["eixo_rotulo"] = df_mrr_comb["eixo_tematico"].map(
        lambda x: NOMES_EIXOS.get(x, x)
    )

    sns.barplot(
        data=df_mrr_comb,
        x="eixo_rotulo",
        y="reciprocal_rank",
        hue="nome_modelo",
        palette="Blues_d"
    )
    plt.title("Desempenho de Ordenamento Médio (MRR) Global e por Eixo Temático")
    plt.xlabel("Eixo Temático")
    plt.ylabel("Mean Reciprocal Rank (MRR)")
    plt.ylim(0.0, 1.05)
    plt.xticks(rotation=15, ha="right")
    plt.legend(title="Modelos", loc="upper right", frameon=True)
    plt.tight_layout()
    plt.savefig(DIR_GRAFICOS / "comparativo_mrr_eixos.png", dpi=300)
    plt.savefig(DIR_GRAFICOS / "comparativo_mrr_eixos.pdf")
    plt.close()

    # 4. Boxplot de Latência de Inferência
    if df_latencias is not None and not df_latencias.empty:
        plt.figure(figsize=(8, 5))
        sns.boxplot(
            data=df_latencias,
            x="nome_modelo",
            y="latencia_ms",
            hue="nome_modelo",
            palette="Set2",
            legend=False
        )
        plt.title("Distribuição da Latência de Inferência Temporal por Consulta")
        plt.xlabel("Modelo Avaliado")
        plt.ylabel("Tempo de Inferência (ms)")
        plt.xticks(rotation=15, ha="right")
        plt.tight_layout()
        plt.savefig(DIR_GRAFICOS / "distribuicao_latencia.png", dpi=300)
        plt.savefig(DIR_GRAFICOS / "distribuicao_latencia.pdf")
        plt.close()

    # 5. Comparativo Dupla Avaliação: Avaliação Estrita vs. Equivalência Contextual
    if {"recall_ctx@10", "ndcg_ctx@10"}.issubset(df_metricas.columns):
        ordem_preferida = ["bge_m3", "openai", "e5", "bertimbau"]
        modelos_ord = [m for m in ordem_preferida if m in df_metricas["modelo"].unique()]
        nomes_ord = [MODELOS[m]["nome_exibicao"] for m in modelos_ord]
        x = np.arange(len(modelos_ord))
        largura = 0.36

        fig, axes = plt.subplots(1, 2, figsize=(12.5, 5.2), sharey=True)
        paineis = [
            (axes[0], "recall@10", "recall_ctx@10", "Recall@10: Estrito vs. Equivalência Contextual"),
            (axes[1], "ndcg@10", "ndcg_ctx@10", "NDCG@10: Estrito vs. Equivalência Contextual"),
        ]

        for ax, col_est, col_ctx, titulo_ax in paineis:
            vals_est = [df_metricas[df_metricas["modelo"] == m][col_est].mean() for m in modelos_ord]
            vals_ctx = [df_metricas[df_metricas["modelo"] == m][col_ctx].mean() for m in modelos_ord]

            barras_est = ax.bar(x - largura / 2, vals_est, width=largura, label="Avaliação Estrita (ID exato)", color="#4c72b0")
            barras_ctx = ax.bar(x + largura / 2, vals_ctx, width=largura, label="Equivalência Contextual (Top-10)", color="#dd8452")

            for barras in (barras_est, barras_ctx):
                for b in barras:
                    h = b.get_height()
                    ax.annotate(
                        f"{h:.3f}",
                        xy=(b.get_x() + b.get_width() / 2, h),
                        xytext=(0, 3),
                        textcoords="offset points",
                        ha="center", va="bottom", fontsize=9
                    )

            ax.set_title(titulo_ax)
            ax.set_xticks(x)
            ax.set_xticklabels(nomes_ord, rotation=15, ha="right")
            ax.set_ylim(0.0, 0.72)
            ax.set_ylabel("Pontuação Média (0 a 1)")
            ax.legend(loc="upper right", frameon=True)

        plt.tight_layout()
        plt.savefig(DIR_GRAFICOS / "comparativo_estrito_vs_contextual.png", dpi=300)
        plt.savefig(DIR_GRAFICOS / "comparativo_estrito_vs_contextual.pdf")
        plt.close()

    print(f"[SUCESSO] Gráficos acadêmicos salvos em: {DIR_GRAFICOS}")


def _formatar_e_imprimir_wilcoxon(df_wilcoxon, metrica, titulo):
    """Imprime tabela resumida do teste de Wilcoxon para uma métrica específica."""
    sub = df_wilcoxon[df_wilcoxon["metrica"] == metrica]
    if sub.empty:
        return

    print("=" * 105)
    print(titulo.center(105))
    print("=" * 105)
    cols = [
        "nome_modelo_a", "nome_modelo_b", "diferenca_medias", "estatistica_w",
        "p_valor_original", "limiar_holm", "significativo_holm", "tamanho_efeito_r", "magnitude_efeito"
    ]
    sub_fmt = sub[cols].copy()
    for c in ["diferenca_medias", "tamanho_efeito_r"]:
        sub_fmt[c] = sub_fmt[c].apply(lambda x: f"{x:.4f}")
    sub_fmt["p_valor_original"] = sub_fmt["p_valor_original"].apply(lambda x: f"{x:.4f}" if x >= 0.0001 else "< 0.0001")
    sub_fmt["limiar_holm"] = sub_fmt["limiar_holm"].apply(lambda x: f"{x:.4f}")

    print(sub_fmt.to_string(index=False))
    print("=" * 105 + "\n")


def exibir_resumo_terminal(df_friedman, df_wilcoxon):
    """Exibe no terminal os resultados com as interpretações detalhadas."""
    print("\n" + "=" * 105)
    print("        1. TESTE OMNIBUS NÃO PARAMÉTRICO DE FRIEDMAN (COMPARAÇÃO GLOBAL - DEMŠAR, 2006)")
    print("=" * 105)
    for _, r in df_friedman.iterrows():
        p_txt = "< 0.0001" if r["p_valor"] < 0.0001 else f"{r['p_valor']:.4f}"
        print(f"Métrica: {r['metrica']:<22} | Chi2: {r['qui_quadrado_friedman']:>7.2f} | df: {r['graus_liberdade']} | p-valor: {p_txt} | Rejeita H0: {r['significativo_alfa_005']}")
        print(f" -> Interpretação: {r['interpretacao']}\n")

    _formatar_e_imprimir_wilcoxon(
        df_wilcoxon, "ndcg@10",
        "2A. WILCOXON + HOLM-BONFERRONI E TAMANHO DO EFEITO (NDCG@10 ESTRITO)"
    )
    _formatar_e_imprimir_wilcoxon(
        df_wilcoxon, "ndcg_ctx@10",
        "2B. WILCOXON + HOLM-BONFERRONI E TAMANHO DO EFEITO (NDCG@10 CONTEXTUAL)"
    )


if __name__ == "__main__":
    df_metricas, df_resumo, df_latencias = carregar_dados_experimento()
    df_friedman = executar_teste_friedman(df_metricas)
    df_wilcoxon = executar_testes_wilcoxon(df_metricas)
    df_eficiencia = consolidar_eficiencia(df_resumo, df_latencias)
    gerar_graficos_publicacao(df_metricas, df_latencias)
    exibir_resumo_terminal(df_friedman, df_wilcoxon)
