# JULIUS — Recuperação semântica de contratos municipais

Projeto de TCC para avaliar empiricamente modelos de embeddings na recuperação de fragmentos de documentos municipais em português. O experimento compara quatro modelos sobre um mesmo acervo e um conjunto de consultas anotadas, com métricas de recuperação, testes estatísticos e medidas de eficiência.

## Visão geral

O acervo é armazenado no DuckDB. Os documentos são limpos e divididos em fragmentos (chunks). Cada modelo representa os fragmentos e as consultas como vetores. A busca ordena os fragmentos pela similaridade de cosseno com a consulta. O ranking é avaliado por correspondência estrita e por equivalência contextual.

O projeto inclui scripts de coleta e preparação, geração de embeddings, avaliação e um protótipo de chatbot. O fluxo automatizado de avaliação começa com o banco e o gabarito já preparados.

## Estrutura do projeto

| Caminho | Finalidade |
| --- | --- |
| `src/` | Scripts de coleta de dados de portais municipais, incluindo PortalTP e Tectrilha. |
| `src_IA/` | Scripts auxiliares de extração de texto, tratamento de convênios, integração com Azure OpenAI e protótipo de chatbot. |
| `Pipelines/` | Rotinas auxiliares de conversão e integração de bancos, tratamento de colunas e geração de dados. |
| `bds/` | Local dos bancos DuckDB e SQLite usados pelos scripts. |
| `Limpeza.py` e `Chunking.py` | Limpeza de texto e divisão dos documentos em fragmentos. |
| `Gerar_embedding_bertimbau.py`, `Gerar_embedding_bge_m3.py` e `Gerar_embedding_multilingual_e5_base.py` | Geração dos vetores do acervo para os três modelos locais. |
| `Gerar_embedding.py` | Geração de embeddings do acervo via Azure OpenAI. |
| `GroundTruth.py` e `Gravar_perguntas.py` | Seleção de candidatos à anotação e gravação das perguntas e do gabarito. |
| `config_experimento.py` | Caminhos, modelos, dimensões e parâmetros de avaliação. |
| `1_vetorizar_consultas.py` a `4_testes_estatisticos_eficiencia.py` | Etapas de vetorização, busca, métricas e análise estatística. |
| `executar_experimento_completo.py` | Orquestração das quatro etapas de avaliação. |
| `data/`, `resultados/` e `Figuras/` | Dados intermediários, saídas da avaliação e diretório de figuras. |
| `logs/` | Registros de execução de rotinas de coleta. |
| `README_EXPERIMENTOS.md` | Guia complementar das etapas experimentais. |

## Ambiente

Use Python 3 e um ambiente virtual. Os modelos locais podem usar CPU ou GPU compatível com o PyTorch. A primeira execução pode baixar os modelos do Hugging Face. A busca exata carrega vetores do acervo em memória, portanto reserve RAM suficiente para o modelo em uso.

No PowerShell, a partir da raiz do projeto

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

O arquivo `requirements.txt` cobre as dependências básicas de embeddings. Para executar a avaliação completa, instale também as bibliotecas importadas pelas etapas de consultas e análise

```powershell
python -m pip install numpy python-dotenv openai scipy matplotlib seaborn
```

Para as rotinas de preparação, podem ser necessárias `ftfy`, `nltk` e `tiktoken`. Os módulos de coleta e do chatbot têm dependências próprias, como `requests`, `beautifulsoup4`, `selenium`, `pymupdf`, `gradio`, `langchain-community` e `langchain-openai`. Instale as que correspondem aos scripts utilizados. Algumas rotinas também usam MongoDB.

Para verificar o dispositivo disponível

```powershell
python -c "import torch; print('CUDA disponível:', torch.cuda.is_available()); print(torch.cuda.get_device_name(0) if torch.cuda.is_available() else 'CPU')"
```

## Banco e dados

Os bancos DuckDB não são versionados pelo Git. O banco consolidado deve estar disponível em `bds/TCC.duckdb` ou `bds/TCCa.duckdb`. A configuração da avaliação prefere o primeiro e usa o segundo se o primeiro não existir. Os scripts de geração de embeddings e de anotação apontam diretamente para `bds/TCCa.duckdb`. Confirme que estão usando o mesmo banco antes de gerar dados.

O banco usado na avaliação precisa conter

- `chunks_contratos` com `chunk_id`, `contrato_id`, `texto_chunk_denso`, `texto_chunk_lexico` e as colunas de vetores dos modelos selecionados.
- `golden_dataset` com `query_id`, `query_text`, `eixo_tematico`, `relevant_chunk_id`, `contrato_id` e `texto_chunk_denso`.
- `contratos_token` para a preparação do acervo, quando essa etapa for necessária.

O acervo descrito no experimento contém 139.032 fragmentos e o gabarito contém 100 consultas distribuídas pelos eixos factual, descritivo e disposições contratuais. A contagem efetiva depende do banco utilizado.

Os arquivos `*.duckdb` e `*.csv` estão ignorados pelo Git. Se não estiverem disponíveis na cópia local, obtenha o banco e os dados necessários com o responsável pelo projeto. Os scripts que escrevem no banco podem alterar ou substituir tabelas. Faça uma cópia de segurança antes de executá-los sobre um acervo existente e evite execuções simultâneas com escrita no mesmo arquivo.

### Preparação do acervo

Para reconstruir os dados, examine os scripts de `src/` e `Pipelines/` e ajuste os caminhos de entrada e saída ao ambiente. Algumas rotinas auxiliares contêm caminhos locais específicos e foram usadas em etapas distintas da preparação.

1. `Limpeza.py` processa os registros elegíveis de `contratos_token` no banco `bds/convenios.duckdb`.
2. `Chunking.py` divide o texto limpo em janelas de até 500 tokens, com sobreposição de 60 tokens, e recria `chunks_contratos` nesse banco.
3. `criarbd.py` copia `contratos_token` e `chunks_contratos` de `convenios.duckdb` para `TCCa.duckdb`. O destino não pode conter tabelas com os mesmos nomes para essa operação.
4. Os scripts de embeddings adicionam os vetores ao acervo. Execute-os sequencialmente conforme necessário. Os três scripts locais processam registros pendentes por lotes.
5. `GroundTruth.py` gera a amostra para anotação. `Gravar_perguntas.py` associa as perguntas predefinidas à amostra e grava `golden_dataset` no banco. Revise a correspondência entre as perguntas e os fragmentos antes de reutilizar essa rotina com uma nova amostra.

Os scripts de preparação escrevem nos arquivos de dados. Para avaliar um banco já preparado, siga diretamente para a execução do experimento.

Para gerar os vetores locais em `bds/TCCa.duckdb`, execute um comando por vez

```powershell
python Gerar_embedding_bertimbau.py
python Gerar_embedding_bge_m3.py
python Gerar_embedding_multilingual_e5_base.py
```

Se o acervo ainda não tiver os vetores do modelo Azure, o script `Gerar_embedding.py` faz essa geração com as variáveis descritas abaixo. Confira o custo e o destino dos dados antes de executá-lo.

## Modelos avaliados

| Identificador | Modelo | Dimensões | Coluna em `chunks_contratos` |
| --- | --- | ---: | --- |
| `openai` | Azure OpenAI text-embedding-3-small | 1.536 | `vetor_embedding` |
| `bertimbau` | `neuralmind/bert-base-portuguese-cased` | 768 | `vetor_embedding_bertimbau` |
| `bge_m3` | `BAAI/bge-m3` | 1.024 | `vetor_embedding_bge_m3` |
| `e5` | `intfloat/multilingual-e5-base` | 768 | `vetor_embedding_multilingual_e5_base` |

O E5 usa o prefixo `passage: ` na geração dos vetores do acervo e `query: ` nas consultas. Os demais parâmetros estão em `config_experimento.py`.

### Azure OpenAI

Para gerar embeddings de consultas com `openai`, configure as variáveis de ambiente ou um arquivo `.env` na raiz. O código aceita

- `AZURE_OPENAI_KEY` ou `AZURE_OPENAI_API_KEY` para a chave.
- `ENDPOINT_EMBEDDING_SMALL` ou `AZURE_OPENAI_ENDPOINT` para o endpoint.
- `DEPLOYMENT_EMBEDDING` para o nome da implantação, com padrão `text-embedding-3-small`.
- `OPENAI_API_VERSION` para a versão da API, com padrão `2024-02-01`.

Use o nome da implantação configurada no seu recurso Azure. A geração via serviço pode incorrer em custos e envia o texto das consultas ao serviço. Mantenha credenciais fora do controle de versão.

## Executar o experimento

Com o banco preparado e as dependências instaladas, execute na raiz

```powershell
python executar_experimento_completo.py
```

O comando executa as quatro etapas para os modelos configurados. Para selecionar modelos

```powershell
python executar_experimento_completo.py --modelos bertimbau bge_m3 e5
```

Para reutilizar arquivos intermediários existentes

```powershell
python executar_experimento_completo.py --skip-vetorizacao
python executar_experimento_completo.py --skip-vetorizacao --skip-busca
```

As opções de salto dependem da existência de `data/query_embeddings.pkl` e `data/resultados_ranqueamento.csv`, respectivamente. Se o arquivo correspondente não existir, o orquestrador executará a etapa. Para forçar a vetorização das consultas, use `--force` sem `--skip-vetorizacao`. Confira se os caches e rankings correspondem ao banco e aos modelos desejados.

### Execução por etapa

```powershell
python 1_vetorizar_consultas.py --modelo all
python 2_busca_ranqueamento.py --modelo all
python 3_calcular_metricas.py
python 4_testes_estatisticos_eficiencia.py
```

Os dois primeiros scripts aceitam `--modelo` com `all`, `openai`, `bertimbau`, `bge_m3` ou `e5`. O primeiro também aceita `--force` para recalcular os vetores.

1. **Vetorização** gera os vetores das perguntas e registra latências individuais.
2. **Busca** compara cada consulta com os vetores do acervo, registra a posição do fragmento anotado e detalha os dez primeiros resultados.
3. **Métricas** calcula Recall@K, Precision@K, NDCG@K e MRR, globalmente e por eixo temático. Os valores de K são 1, 3, 5 e 10.
4. **Análise** aplica Friedman e Wilcoxon pareado com correção de Holm-Bonferroni, calcula o tamanho de efeito r de Rosenthal e consolida medidas de eficiência e gráficos.

### Critérios de relevância

Na avaliação estrita, apenas o `relevant_chunk_id` anotado conta como acerto. Na contextual, o código considera relevante um resultado do Top-10 que tenha o mesmo ID, texto denso idêntico, o mesmo contrato ou similaridade de Jaccard lexical de pelo menos 0,50 com o gabarito. Esses critérios são heurísticos e podem incluir fragmentos que não respondem diretamente à pergunta. A avaliação contextual usa os resultados disponíveis no Top-10.

## Saídas

| Arquivo ou diretório | Conteúdo |
| --- | --- |
| `data/query_embeddings.pkl` | Cache de vetores das consultas. |
| `data/query_latencias.csv` | Latências individuais da vetorização. |
| `data/resultados_ranqueamento.csv` | Resumo dos rankings por consulta e modelo. |
| `data/ranking_top10_detalhado.csv` | Resultados Top-10 e indicadores de relevância contextual. |
| `data/metricas_individuais_por_query.csv` | Métricas por consulta e modelo. |
| `resultados/tabela_metricas_*.csv` | Métricas globais e por eixo, nos modos estrito e contextual. |
| `resultados/tabela_friedman.csv` e `tabela_wilcoxon.csv` | Resultados dos testes estatísticos. |
| `resultados/tabela_eficiencia.csv` | Resumo de eficiência operacional. |
| `resultados/*.tex` | Tabelas para inclusão na monografia em LaTeX. |
| `resultados/graficos/` | Gráficos de recall, NDCG, MRR por eixo, latência e comparação entre avaliações, em PNG e PDF. |

## Verificação e problemas comuns

Para conferir o preenchimento dos vetores em um banco preparado com os quatro modelos, execute a partir da raiz

```powershell
python -c "import duckdb; c=duckdb.connect('bds/TCCa.duckdb', read_only=True); print(c.execute('SELECT count(*) AS total, count(vetor_embedding) AS openai, count(vetor_embedding_bertimbau) AS bertimbau, count(vetor_embedding_bge_m3) AS bge_m3, count(vetor_embedding_multilingual_e5_base) AS e5 FROM chunks_contratos').df()); c.close()"
```

Ajuste o nome do banco se a avaliação estiver usando `TCC.duckdb`. Para um modelo completo, sua contagem deve coincidir com o total de fragmentos.

- **Banco ou tabela ausente** — confira o caminho em `config_experimento.py` e se o banco contém as tabelas exigidas.
- **Coluna de vetor ausente ou incompleta** — confira o banco de destino dos scripts de embeddings e conclua a geração para os modelos selecionados.
- **Falha na conexão com Azure** — confira a configuração do serviço, o nome da implantação e as variáveis de ambiente.
- **Memória insuficiente na busca** — execute menos modelos por vez e verifique a RAM disponível. A matriz vetorial é carregada em memória.
- **Resultados inesperados após trocar o banco** — verifique a origem dos arquivos em `data/` antes de reutilizar caches.

Os scripts podem sobrescrever saídas anteriores. Preserve os resultados de cada rodada em uma cópia separada quando precisar compará-las.

