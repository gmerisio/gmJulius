import os
import duckdb
import pandas as pd

# CONFIGURAÇÃO DE DIRETÓRIO
DIRETORIO_SCRIPT = os.path.dirname(os.path.abspath(__file__))
CAMINHO_BANCO = os.path.join(DIRETORIO_SCRIPT, "bds", "TCCa.duckdb")

# Conectar ao DuckDB da pesquisa
con = duckdb.connect(CAMINHO_BANCO)

# Fixar semente aleatória para reprodutibilidade no DuckDB (valor entre -1.0 e 1.0)
con.execute("SELECT setseed(0.42);")

# 1. Candidatos para o Eixo Factual (valores, vigência, dotação)
query_factual = """
WITH candidatos AS (
    SELECT 
        chunk_id, 
        contrato_id, 
        texto_chunk_denso, 
        'factual' AS eixo_sugerido,
        ROW_NUMBER() OVER (PARTITION BY contrato_id ORDER BY random()) AS r
    FROM chunks_contratos
    WHERE (texto_chunk_denso ILIKE '%valor global%' 
       OR texto_chunk_denso ILIKE '%vigência%' 
       OR texto_chunk_denso ILIKE '%dotação orçamentária%'
       OR texto_chunk_denso ILIKE '%R$%')
)
SELECT chunk_id, contrato_id, texto_chunk_denso, eixo_sugerido
FROM candidatos
WHERE r = 1
ORDER BY random()
LIMIT 35;
"""

# 2. Candidatos para o Eixo Descritivo (objeto, escopo do edital)
query_descritivo = """
WITH candidatos AS (
    SELECT 
        chunk_id, 
        contrato_id, 
        texto_chunk_denso, 
        'descritivo' AS eixo_sugerido,
        ROW_NUMBER() OVER (PARTITION BY contrato_id ORDER BY random()) AS r
    FROM chunks_contratos
    WHERE (texto_chunk_denso ILIKE '%objeto da presente licitação%'
       OR texto_chunk_denso ILIKE '%tem por objeto%'
       OR texto_chunk_denso ILIKE '%constitui objeto%')
)
SELECT chunk_id, contrato_id, texto_chunk_denso, eixo_sugerido
FROM candidatos
WHERE r = 1
ORDER BY random()
LIMIT 35;
"""

# 3. Candidatos para o Eixo Disposições Contratuais (reajuste, penalidades, multas)
query_disposicoes = """
WITH candidatos AS (
    SELECT 
        chunk_id, 
        contrato_id, 
        texto_chunk_denso, 
        'disposicoes_contratuais' AS eixo_sugerido,
        ROW_NUMBER() OVER (PARTITION BY contrato_id ORDER BY random()) AS r
    FROM chunks_contratos
    WHERE (texto_chunk_denso ILIKE '%reajuste%'
       OR texto_chunk_denso ILIKE '%penalidade%'
       OR texto_chunk_denso ILIKE '%inadimplemento%'
       OR texto_chunk_denso ILIKE '%multa%')
)
SELECT chunk_id, contrato_id, texto_chunk_denso, eixo_sugerido
FROM candidatos
WHERE r = 1
ORDER BY random()
LIMIT 30;
"""

# Execução das consultas
df_factual = con.execute(query_factual).fetchdf()
df_descritivo = con.execute(query_descritivo).fetchdf()
df_disposicoes = con.execute(query_disposicoes).fetchdf()

# Concatenação e embaralhamento final das linhas (intercalando os eixos)
df_candidatos = pd.concat([df_factual, df_descritivo, df_disposicoes], ignore_index=True)
df_candidatos = df_candidatos.sample(frac=1, random_state=42).reset_index(drop=True)

# Adiciona colunas prontas para preenchimento manual do gabarito (Ground Truth)
df_candidatos.insert(0, "query_id", [f"Q{i+1:03d}" for i in range(len(df_candidatos))])
df_candidatos.insert(1, "query_text", "")
df_candidatos["relevant_chunk_id"] = df_candidatos["chunk_id"]

# Reordenação lógica das colunas para facilitar a anotação visual no Excel/Sheets
df_candidatos = df_candidatos[[
    "query_id", 
    "query_text", 
    "eixo_sugerido", 
    "relevant_chunk_id", 
    "contrato_id", 
    "texto_chunk_denso"
]]

# Salvar planilha estruturada
caminho_saida = os.path.join(DIRETORIO_SCRIPT, "amostra_para_anotacao.csv")
df_candidatos.to_csv(caminho_saida, index=False, encoding="utf-8")

print(f"Total de chunks candidatos extraídos e distribuídos: {len(df_candidatos)}")
print(f"Distribuição por eixo:\n{df_candidatos['eixo_sugerido'].value_counts()}")