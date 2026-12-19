"""
executar_experimento_completo.py
Orquestrador Geral do Pipeline Experimental do TCC (Seções 3.2.3, 3.2.4 e 3.2.5).

Executa sequencialmente todas as etapas da metodologia:
1. Vetorização das 100 consultas do 'golden_dataset' e cronometragem de latência.
2. Execução da busca vetorial exata contra os 139.032 chunks no DuckDB.
3. Cálculo das métricas de Information Retrieval (Recall@K, Precision@K, MRR, NDCG@K).
4. Aplicação do Teste de Wilcoxon (alfa = 0.05), cálculo de eficiência e geração de gráficos e tabelas LaTeX.

Uso:
    python executar_experimento_completo.py
    python executar_experimento_completo.py --skip-vetorizacao
    python executar_experimento_completo.py --modelos e5 bertimbau bge_m3
"""

import sys
import time
import argparse
from pathlib import Path

# Configurar stdout para UTF-8 no Windows
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from config_experimento import (
    CAMINHO_BANCO,
    DIR_DADOS,
    DIR_RESULTADOS,
    DIR_GRAFICOS,
    MODELOS
)

# Importar as etapas modulares
import importlib


def main():
    parser = argparse.ArgumentParser(description="Orquestrador do Experimento de RAG / Embeddings do TCC.")
    parser.add_argument(
        "--skip-vetorizacao",
        action="store_true",
        help="Pula a etapa de inferência dos embeddings de consulta caso já existam em cache."
    )
    parser.add_argument(
        "--skip-busca",
        action="store_true",
        help="Pula a etapa de busca vetorial caso 'resultados_ranqueamento.csv' já exista."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Força o recálculo completo de todas as etapas, sobrescrevendo caches."
    )
    parser.add_argument(
        "--modelos",
        nargs="+",
        choices=["openai", "bertimbau", "bge_m3", "e5"],
        default=None,
        help="Lista de modelos para rodar (padrão: todos os 4)."
    )
    args = parser.parse_args()

    modelos_alvo = args.modelos if args.modelos else list(MODELOS.keys())

    print("\n" + "=" * 80)
    print(" INICIANDO BATERIA EXPERIMENTAL DE RECUPERAÇÃO SEMÂNTICA (TCC - JULIUS)")
    print("=" * 80)
    print(f"Banco de Dados Alvo: {CAMINHO_BANCO}")
    print(f"Modelos Selecionados: {[MODELOS[m]['nome_exibicao'] for m in modelos_alvo]}")
    print(f"Diretório de Resultados: {DIR_RESULTADOS}")
    print("=" * 80 + "\n")

    t_inicio_total = time.time()

    # -------------------------------------------------------------
    # ETAPA 1: VETORIZAÇÃO DAS CONSULTAS (SEÇÃO 3.2.3 & 3.2.5)
    # -------------------------------------------------------------
    cache_embeddings = DIR_DADOS / "query_embeddings.pkl"
    if args.skip_vetorizacao and cache_embeddings.exists():
        print("[ETAPA 1/4] Pulando vetorização conforme solicitado (--skip-vetorizacao).")
    else:
        print("\n" + "-" * 70)
        print(">>> ETAPA 1/4: Vetorização das 100 Consultas do Golden Dataset")
        print("-" * 70)
        mod_vetorizar = importlib.import_module("1_vetorizar_consultas")
        mod_vetorizar.vetorizar_consultas(
            modelos_selecionados=modelos_alvo,
            forcar_recalculo=args.force
        )

    # -------------------------------------------------------------
    # ETAPA 2: BUSCA VETORIAL E RANQUEAMENTO (SEÇÃO 3.2.3)
    # -------------------------------------------------------------
    cache_ranking = DIR_DADOS / "resultados_ranqueamento.csv"
    if args.skip_busca and cache_ranking.exists():
        print("[ETAPA 2/4] Pulando busca vetorial conforme solicitado (--skip-busca).")
    else:
        print("\n" + "-" * 70)
        print(">>> ETAPA 2/4: Busca Vetorial e Ranqueamento contra 139.032 Documentos")
        print("-" * 70)
        mod_busca = importlib.import_module("2_busca_ranqueamento")
        mod_busca.executar_busca_vetorial(modelos_selecionados=modelos_alvo)

    # -------------------------------------------------------------
    # ETAPA 3: CÁLCULO DAS MÉTRICAS DE RECUPERAÇÃO (SEÇÃO 3.2.4)
    # -------------------------------------------------------------
    print("\n" + "-" * 70)
    print(">>> ETAPA 3/4: Cálculo das Métricas de IR (Dupla Avaliação: Estrita e Contextual)")
    print("-" * 70)
    mod_metricas = importlib.import_module("3_calcular_metricas")
    df_metricas_query = mod_metricas.calcular_metricas_por_query()
    df_global = mod_metricas.gerar_tabela_global(df_metricas_query)
    df_eixo = mod_metricas.gerar_tabela_por_eixo(df_metricas_query)
    df_ctx_global = mod_metricas.gerar_tabela_contextual_global(df_metricas_query)
    mod_metricas.gerar_tabela_contextual_por_eixo(df_metricas_query)
    mod_metricas.exportar_tabela_latex(df_global, df_eixo, df_ctx_global)
    mod_metricas.exibir_resumo_terminal(df_global, df_ctx_global)

    # -------------------------------------------------------------
    # ETAPA 4: TESTES ESTATÍSTICOS E EFICIÊNCIA (SEÇÃO 3.2.5)
    # -------------------------------------------------------------
    print("\n" + "-" * 70)
    print(">>> ETAPA 4/4: Testes de Friedman/Wilcoxon, Eficiência e Gráficos")
    print("-" * 70)
    mod_stats = importlib.import_module("4_testes_estatisticos_eficiencia")
    df_metricas, df_resumo_carregado, df_latencias = mod_stats.carregar_dados_experimento()
    df_friedman = mod_stats.executar_teste_friedman(df_metricas)
    df_wilcoxon = mod_stats.executar_testes_wilcoxon(df_metricas)
    mod_stats.consolidar_eficiencia(df_resumo_carregado, df_latencias)
    mod_stats.gerar_graficos_publicacao(df_metricas, df_latencias)
    mod_stats.exibir_resumo_terminal(df_friedman, df_wilcoxon)

    tempo_total = time.time() - t_inicio_total
    print("\n" + "=" * 80)
    print(f" PIPELINE CONCLUÍDO COM SUCESSO EM {tempo_total:.1f} SEGUNDOS!")
    print("=" * 80)
    print("Arquivos gerados para o seu TCC:")
    print(f"  - Tabelas Estritas:    {DIR_RESULTADOS / 'tabela_metricas_global.csv'}")
    print(f"  - Tabelas Contextuais: {DIR_RESULTADOS / 'tabela_metricas_contextual_global.csv'}")
    print(f"  - Friedman e Wilcoxon: {DIR_RESULTADOS / 'tabela_wilcoxon.csv'}")
    print(f"  - Custo e Eficiência:  {DIR_RESULTADOS / 'tabela_eficiencia.csv'}")
    print(f"  - Tabelas LaTeX:       {DIR_RESULTADOS}/*.tex")
    print(f"  - Gráficos (PNG/PDF):  {DIR_GRAFICOS}/*")
    print("=" * 80 + "\n")


if __name__ == "__main__":
    main()
