"""
Central de Configurações do Experimento (Seções 3.2.1 a 3.2.5 do TCC)
Define caminhos, parâmetros dos modelos de embeddings, cortes K e limiares estatísticos.
"""

import os
from pathlib import Path

# Diretórios base
DIRETORIO_SCRIPT = Path(__file__).resolve().parent
CAMINHO_BANCO = DIRETORIO_SCRIPT / "bds" / "TCC.duckdb"

# Fallback caso o banco principal não seja encontrado
if not CAMINHO_BANCO.exists():
    caminho_alternativo = DIRETORIO_SCRIPT / "bds" / "TCCa.duckdb"
    if caminho_alternativo.exists():
        CAMINHO_BANCO = caminho_alternativo

DIR_DADOS = DIRETORIO_SCRIPT / "data"
DIR_RESULTADOS = DIRETORIO_SCRIPT / "resultados"
DIR_GRAFICOS = DIR_RESULTADOS / "graficos"

# Garantir existência dos diretórios
DIR_DADOS.mkdir(parents=True, exist_ok=True)
DIR_RESULTADOS.mkdir(parents=True, exist_ok=True)
DIR_GRAFICOS.mkdir(parents=True, exist_ok=True)

# Definição dos 4 modelos avaliados no TCC (Seção 3.2.1)
MODELOS = {
    "openai": {
        "id": "openai",
        "nome_exibicao": "text-embedding-3-small",
        "nome_latex": "text-embedding-3-small",
        "tipo": "Proprietário (SaaS / Azure)",
        "coluna_duckdb": "vetor_embedding",
        "dimensao": 1536,
        "prefixo_query": "",
        "modelo_hf": None
    },
    "bertimbau": {
        "id": "bertimbau",
        "nome_exibicao": "BERTimbau-base-sts",
        "nome_latex": "BERTimbau-base-sts",
        "tipo": "Aberto (Monolíngue PT-BR)",
        "coluna_duckdb": "vetor_embedding_bertimbau",
        "dimensao": 768,
        "prefixo_query": "",
        "modelo_hf": "neuralmind/bert-base-portuguese-cased"
    },
    "bge_m3": {
        "id": "bge_m3",
        "nome_exibicao": "BAAI/bge-m3",
        "nome_latex": "bge-m3",
        "tipo": "Aberto (Multilíngue)",
        "coluna_duckdb": "vetor_embedding_bge_m3",
        "dimensao": 1024,
        "prefixo_query": "",
        "modelo_hf": "BAAI/bge-m3"
    },
    "e5": {
        "id": "e5",
        "nome_exibicao": "multilingual-e5-base",
        "nome_latex": "multilingual-e5-base",
        "tipo": "Aberto (Multilíngue Assimétrico)",
        "coluna_duckdb": "vetor_embedding_multilingual_e5_base",
        "dimensao": 768,
        "prefixo_query": "query: ",  # Obrigatório conforme Seção 3.2.3 do TCC
        "modelo_hf": "intfloat/multilingual-e5-base"
    }
}

# Parâmetros de Avaliação de Recuperação (Seção 3.2.4)
# Limiares de 1, 3, 5 e 10 documentos retornados
VALORES_K = [1, 3, 5, 10]

# Parâmetro de Equivalência Contextual (Dupla Avaliação)
LIMIAR_JACCARD_CONTEXTUAL = 0.50

# Parâmetros Estatísticos (Seção 3.2.5)
ALPHA_WILCOXON = 0.05

# Eixos temáticos do gabarito (Seção 3.2.2)
EIXOS_TEMATICOS = [
    "factual",
    "descritivo",
    "disposicoes_contratuais"
]

# Nomes para exibição dos eixos em tabelas e gráficos
NOMES_EIXOS = {
    "factual": "Factual (Valores / Datas)",
    "descritivo": "Descritivo (Objeto / Escopo)",
    "disposicoes_contratuais": "Disposições Contratuais (Cláusulas / Multas)"
}
