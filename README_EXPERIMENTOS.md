# Guia de Execução dos Experimentos de Recuperação Semântica (TCC)
**Projeto JULIUS - Avaliação Empírica de Modelos de Embeddings para Contratos Municipais**  
*Autor: Julius Merisio | Seções 3.2.3, 3.2.4 e 3.2.5*

---

## 1. Contexto dos Dados (`bds/TCC.duckdb`)

O banco de dados DuckDB consolidado contém 3 tabelas principais:

1. **`chunks_contratos` (139.032 registros)**:
   - **Identificadores**: `chunk_id` (ex: `754_c5`), `contrato_id`, `chunk_index`, `total_chunks`.
   - **Textos**: `texto_chunk_denso` (texto limpo usado na vetorização), `texto_chunk_lexico`, `qtd_tokens`.
   - **Colunas Vetoriais (100% preenchidas)**:
     - `vetor_embedding`: Azure OpenAI `text-embedding-3-small` (1.536 dimensões)
     - `vetor_embedding_bertimbau`: `neuralmind/bert-base-portuguese-cased` (768 dimensões)
     - `vetor_embedding_bge_m3`: `BAAI/bge-m3` (1.024 dimensões)
     - `vetor_embedding_multilingual_e5_base`: `intfloat/multilingual-e5-base` (768 dimensões)

2. **`golden_dataset` (100 consultas anotadas - Ground Truth)**:
   - `query_id`: Identificador unívoco (`Q001` a `Q100`).
   - `query_text`: Pergunta em linguagem natural formulada para simular cidadãos/servidores.
   - `eixo_tematico`: Distribuição balanceada:
     - **Factual** (35 consultas): valores contratuais, vigência, dotações.
     - **Descritivo** (35 consultas): objeto da contratação e escopos detalhados.
     - **Disposições Contratuais** (30 consultas): reajuste, multas e penalidades.
   - `relevant_chunk_id`: ID do chunk gabarito em `chunks_contratos` que responde à dúvida com precisão jurídica.

3. **`contratos_token`**: Metadados brutos e textos íntegros dos documentos extraídos dos portais municipais.

---

## 2. Estrutura dos Scripts Desenvolvidos

Os scripts foram desenvolvidos respeitando estritamente o rigor metodológico das Seções 3.2.3 a 3.2.5:

| Arquivo | Seção do TCC | Função Principal |
| :--- | :--- | :--- |
| [`config_experimento.py`](config_experimento.py) | 3.2.1 | Central de configurações (banco, caminhos, modelos, $K \in \{1, 3, 5, 10\}$, $\alpha = 0,05$, `LIMIAR_JACCARD_CONTEXTUAL = 0,50`). |
| [`1_vetorizar_consultas.py`](1_vetorizar_consultas.py) | 3.2.3 & 3.2.5 | Vetoriza as 100 perguntas do `golden_dataset` nos 4 modelos (com prefixo `'query: '` no E5) e cronometra a latência individual por requisição ($ms$). |
| [`2_busca_ranqueamento.py`](2_busca_ranqueamento.py) | 3.2.3 | Executa a similaridade por cosseno exata ($u \cdot v$) contra os 139.032 chunks, encontra o rank estrito e anota os critérios de equivalência contextual no Top-10 (texto idêntico, mesmo contrato ou Jaccard léxico $\ge 0,50$). |
| [`3_calcular_metricas.py`](3_calcular_metricas.py) | 3.2.4 | Computa a **Dupla Avaliação** ($Recall@K$, $Precision@K$, $NDCG@K$ e $MRR$ em modo Estrito e sob Equivalência Contextual), globalmente e por eixo temático. Gera CSVs e tabelas em LaTeX. |
| [`4_testes_estatisticos_eficiencia.py`](4_testes_estatisticos_eficiencia.py) | 3.2.5 | Aplica os Testes Não Paramétricos de Friedman e Wilcoxon Pareado com correção de Holm-Bonferroni e efeito $r$ de Rosenthal (estrito e contextual), consolida a eficiência operacional e produz 5 figuras científicas em alta resolução (300 DPI e PDF). |
| [`executar_experimento_completo.py`](executar_experimento_completo.py) | 3.2.3 - 3.2.5 | Orquestrador mestre que roda o pipeline completo de ponta a ponta com um único comando. |

---

## 3. Como Executar

Você pode rodar todo o experimento de duas maneiras:

### Opção A: Execução Completa Automatizada (Recomendada)

Abra o terminal na raiz do projeto e execute:

```bash
python executar_experimento_completo.py
```

*Flags úteis:*
- Se já vetorizou as perguntas e quer apenas rodar buscas/métricas:
  ```bash
  python executar_experimento_completo.py --skip-vetorizacao
  ```
- Se já possui o ranking em `data/` e quer apenas recalcular métricas, estatísticas e gráficos:
  ```bash
  python executar_experimento_completo.py --skip-vetorizacao --skip-busca
  ```
- Para rodar apenas modelos específicos (ex: modelos locais):
  ```bash
  python executar_experimento_completo.py --modelos e5 bertimbau bge_m3
  ```

---

### Opção B: Execução Modular Passo a Passo

Caso prefira inspecionar cada etapa separadamente:

#### Passo 1: Vetorização das Perguntas
```bash
python 1_vetorizar_consultas.py --modelo all
```
*Saídas:* `data/query_embeddings.pkl` e `data/query_latencias.csv`

#### Passo 2: Busca Vetorial e Ranqueamento
```bash
python 2_busca_ranqueamento.py
```
*Saídas:* `data/resultados_ranqueamento.csv` e `data/ranking_top10_detalhado.csv`

#### Passo 3: Cálculo das Métricas de IR (Dupla Avaliação)
```bash
python 3_calcular_metricas.py
```
*Saídas:* 
- `resultados/tabela_metricas_global.csv` e `resultados/tabela_metricas_contextual_global.csv`
- `resultados/tabela_metricas_por_eixo.csv` e `resultados/tabela_metricas_contextual_por_eixo.csv`
- `resultados/tabela_metricas_latex.tex`

#### Passo 4: Friedman, Wilcoxon, Eficiência e Gráficos
```bash
python 4_testes_estatisticos_eficiencia.py
```
*Saídas:*
- `resultados/tabela_friedman.csv` e `resultados/tabela_friedman_latex.tex`
- `resultados/tabela_wilcoxon.csv` e `resultados/tabela_wilcoxon_latex.tex`
- `resultados/tabela_eficiencia.csv` e `resultados/tabela_eficiencia_latex.tex`
- `resultados/graficos/curva_recall_k.png` e `.pdf`
- `resultados/graficos/curva_ndcg_k.png` e `.pdf`
- `resultados/graficos/comparativo_mrr_eixos.png` e `.pdf`
- `resultados/graficos/distribuicao_latencia.png` e `.pdf`
- `resultados/graficos/comparativo_estrito_vs_contextual.png` e `.pdf`

---

## 4. Inclusão Direta no LaTeX da Monografia

As tabelas geradas em `resultados/*.tex` já utilizam a tipografia exigida pela SBC/ABNT, prontas para serem coladas ou importadas com `\input{resultados/tabela_metricas_latex.tex}`:

- **Tabela de Métricas Globais**: Destaca em negrito os modelos vencedores para cada corte $K$.
- **Tabela de Wilcoxon**: Demonstra o valor de $W$, p-valor e se a superioridade de um modelo sobre outro é estatisticamente significante ($p < 0,05$).
- **Tabela de Eficiência**: Apresenta a latência em regime $\text{média} \pm \text{desvio padrão}$, memória do acervo e dimensões vetoriais.
