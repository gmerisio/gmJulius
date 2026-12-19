import os
import duckdb
import pandas as pd

DIRETORIO_SCRIPT = os.path.dirname(os.path.abspath(__file__))
CAMINHO_BANCO = os.path.join(DIRETORIO_SCRIPT, "bds", "TCCa.duckdb")
CAMINHO_AMOSTRA = os.path.join(DIRETORIO_SCRIPT, "amostra_para_anotacao.csv")
CAMINHO_GOLDEN = os.path.join(DIRETORIO_SCRIPT, "golden_dataset.csv")

# 1. Carregar a amostra gerada no seu ambiente
df = pd.read_csv(CAMINHO_AMOSTRA)

# 2. As 100 perguntas mapeadas diretamente
perguntas = {
    "Q001": "Quais são as condições e documentos exigidos para que a empresa contratada comprove o desequilíbrio e solicite a revisão de preços?",
    "Q002": "Qual era o objeto inicial previsto na Ata de Registro de Preços nº 073/2020 antes da sua rescisão amigável com a empresa LS Materiais?",
    "Q003": "Quais irregularidades e situações operacionais constituem motivos formais para a rescisão do contrato por iniciativa da Prefeitura?",
    "Q004": "Qual é o objeto e o prazo total de validade estabelecido para a ata de registro de preços de materiais médico-hospitalares da Secretaria de Saúde?",
    "Q005": "Para quais equipamentos específicos do Laboratório Público Municipal foram adquiridos reagentes na ata de registro de preços da saúde?",
    "Q006": "Qual é a finalidade administrativa descrita para a contratação e fornecimento de aparelhos de ar-condicionado na ata de registro de preços?",
    "Q007": "Qual foi o montante financeiro da conta de Restos a Pagar cuja ausência de registo na DVP foi apontada como irregularidade no Relatório Técnico Contábil?",
    "Q008": "A que sanções e penalidades legais fica sujeito o município consorciado na eventualidade de inadimplemento das obrigações financeiras de rateio do CIM Noroeste?",
    "Q009": "Qual é o valor total e o cronograma de desembolso acordado para a prestação dos serviços relativos à festa de emancipação política do município?",
    "Q010": "Quais documentos e atestados são exigidos no Anexo II para a posse e nomeação de candidatos aprovados em concurso público municipal?",
    "Q011": "Qual é o valor fixado por consulta médica especializada de coloproctologia e qual a data limite de vigência prorrogada para a CASP-SGP?",
    "Q012": "Qual o percentual fixado para a multa cominatória sobre o valor global do contrato no caso de infração das cláusulas avençadas?",
    "Q013": "Qual o valor arrecadado com IPTU e respetivas multas e encargos demonstrado no relatório da execução orçamentária do ensino?",
    "Q014": "Qual é o valor global pactuado no contrato e o que ficou estabelecido a respeito da possibilidade de subcontratação do seu objeto?",
    "Q015": "Quais diplomas legais e sanções fundamentam a atuação fiscalizatória e a aplicação de penalidades contratuais pela Secretaria de Saúde?",
    "Q016": "Como devem ser rateadas e custeadas as despesas com energia elétrica, água e internet no âmbito das parcerias celebradas com entidades da sociedade civil?",
    "Q017": "O que ocorre com a ata e o fornecedor caso os preços de mercado se tornem inferiores ao registrado e a empresa recuse negociar a redução?",
    "Q018": "Qual é o prazo mínimo de antecedência exigido para que as partes notifiquem a descontinuidade ou rescisão amigável da locação do imóvel?",
    "Q019": "Qual é o valor mensal repassado pela Prefeitura ao CEREIAS para o resgate de fauna e qual índice oficial de preços regula o seu reajuste?",
    "Q020": "Qual é o custo unitário por visita e o valor global para a manutenção preventiva e corretiva nos dez consultórios odontológicos municipais?",
    "Q021": "Qual o âmbito e quais veículos da frota municipal estão contemplados no fornecimento de pneus e câmaras de ar do Pregão Eletrónico nº 056/2025?",
    "Q022": "Em caso de recusa no ato de recebimento por defeito ou divergência do material, qual é o prazo limite para a empresa contratada realizar a substituição?",
    "Q023": "Para que montante final passou o valor total da obra de reforma da Unidade Básica de Saúde do Bairro Progresso após o termo aditivo?",
    "Q024": "A que convênio e programa da Secretaria de Saúde se vincula o registro de preços para fornecimento de equipamentos hospitalares?",
    "Q025": "Que tipos de materiais e salas didáticas foram contemplados na ata de registro de preços destinada à rede de ensino municipal?",
    "Q026": "Qual é o valor global registrado no Pregão Eletrónico nº 043/2025 para aquisição de materiais de construção destinados a doação social?",
    "Q027": "Quais unidades básicas e postos da rede municipal de saúde receberão os instrumentais odontológicos registrados na ata?",
    "Q028": "Qual a alíquota da multa de mora diária e com quantos dias de atraso injustificado a administração pública pode rescindir o contrato sob a Nova Lei de Licitações?",
    "Q029": "Qual o valor exato suplementado pelo Decreto nº 0005390/2025 para a manutenção do programa de controlo populacional e proteção animal?",
    "Q030": "Durante quantos dias é autorizada a exploração do espaço na concessão para venda de bebidas e qual a penalidade imposta em caso de infração?",
    "Q031": "Qual é o novo prazo de vigência estabelecido no termo aditivo para os serviços médicos de oftalmologia prestados à CASP-SGP?",
    "Q032": "Qual o imóvel e a finalidade administrativa descrita para a prorrogação do contrato de locação do Departamento de Trânsito?",
    "Q033": "Qual o prazo concedido para o recolhimento das multas aplicadas por descumprimento de prazos ou inexecução do objeto contratado?",
    "Q034": "Qual o valor total contratado junto à Secretaria Municipal de Obras e o que ocorre se houver imperícia técnica na execução?",
    "Q035": "Qual é o valor global do contrato e qual a consequência do atraso na entrega sobre o empenho financeiro da contratação?",
    "Q036": "Qual o valor total pactuado no contrato de obras de engenharia e quais certidões de regularidade são exigidas para a liberação de cada medição?",
    "Q037": "Qual o pregão eletrónico de origem e o objeto estipulado na ata para atendimento aos laboratórios de ciências das escolas municipais?",
    "Q038": "Qual é o objeto e o período de vigência previsto para a ata de registro de preços voltada ao fornecimento de cestas básicas?",
    "Q039": "Qual o objeto da contratação e a empresa vencedora do certame para a veiculação de spots e campanhas publicitárias da prefeitura?",
    "Q040": "Qual o limite de dias de mora admitido para a entrega do objeto antes que o atraso seja formalizado como inexecução total passível de rescisão?",
    "Q041": "Qual o valor global registrado no Pregão Eletrónico nº 007/2024 para aquisição de equipamentos de escritório para a Saúde?",
    "Q042": "Em quantos dias úteis o fornecedor deve realizar a substituição de equipamentos defeituosos ou danificados durante o transporte?",
    "Q043": "Qual o prazo para pagamento da nota fiscal após o protocolo e quais certidões fiscais e previdenciárias são indispensáveis à liquidação?",
    "Q044": "Qual o percentual de penalidade cobrado por mês nos casos em que o atraso no cumprimento contratual superar 60 dias?",
    "Q045": "Qual é o valor total e o termo final de vigência do contrato firmado para atendimento ao Festival São Gabriel Gourmet?",
    "Q046": "Qual o valor total acordado para a elaboração do projeto básico de agência de publicidade mediante dispensa de licitação?",
    "Q047": "Quais são as atribuições do fiscal do contrato e que tipo de documentação a contratada é obrigada a exibir durante as inspeções?",
    "Q048": "Qual o valor limite e o prazo de execução estipulado para o fornecimento de passagens terrestres gerenciado pela Assistência Social?",
    "Q049": "Qual foi o motivo e o objeto da rescisão contratual formalizada entre a Secretaria Municipal de Saúde e o CIM Noroeste?",
    "Q050": "Qual o valor pago por tonelada e o montante financeiro global estimado para o transporte de resíduos no período de 180 dias?",
    "Q051": "Qual é o valor total acordado e a quem a empresa deve encaminhar a nota fiscal após a realização do aniversário de emancipação do município?",
    "Q052": "Qual é o percentual diário de multa moratória aplicado em caso de atraso injustificado na entrega do objeto licitado sob a Lei 8.666/93?",
    "Q053": "Qual o valor global da ata registrada para a compra de materiais médicos hospitalares descartáveis para as Unidades Básicas de Saúde?",
    "Q054": "Qual é o objeto e o prazo de vigência estabelecido no contrato de dispensa de licitação para os serviços na sede da Assistência Social e Abrigo Luz?",
    "Q055": "Qual é a penalidade e a percentagem de multa cobrada da contratada pelo não cumprimento do objeto após a assinatura do ajuste?",
    "Q056": "Em que hipóteses e com que antecedência mínima a Prefeitura pode rescindir unilateralmente o contrato de locação de imóvel?",
    "Q057": "Qual foi o percentual da Despesa Total com Pessoal atingido em relação à Receita Corrente Líquida no 2º quadrimestre de 2016?",
    "Q058": "A que finalidades e tipos de aquisições de materiais se destinam os recursos descentralizados pelo Programa Escola Democrática?",
    "Q059": "Qual é o objeto e a validade temporal da ata de registro de preços de medicamentos padronizados para a farmácia básica municipal?",
    "Q060": "Em caso de rescisão contratual, quais informações devem constar no relatório prévio e quais fichas orçamentárias suportam a despesa da Secretaria de Obras?",
    "Q061": "Qual é o valor total registrado no certame para a aquisição de repelentes de insetos destinados às gestantes atendidas pela Casa da Mulher?",
    "Q062": "Em quantos dias úteis a empresa deve recolher a multa aplicada pelo Município e como esse valor pode ser compensado financeiramente?",
    "Q063": "A que propostas do Ministério da Saúde se vincula a ata de registro de preços para fornecimento de equipamentos permanentes?",
    "Q064": "Qual o valor total da ata e qual secretaria municipal é o órgão participante no registro de preços do Pregão Eletrónico nº 063/2024?",
    "Q065": "Qual é o valor individual do subsídio cultural concedido via edital da Lei Aldir Blanc para apoio ao teatro e à cultura popular?",
    "Q066": "Qual é o objeto da Tomada de Preços nº 001/2023 e o que a Prefeitura pode exigir caso sejam identificadas falhas técnicas na obra?",
    "Q067": "Qual é o objeto do contrato de fornecimento de energia elétrica celebrado com a concessionária Luz e Força Santa Maria?",
    "Q068": "Qual o convênio federal que ampara a aquisição de retroescavadeiras para apoio aos produtores rurais de São Gabriel da Palha?",
    "Q069": "Quais etapas e produtos compõem o escopo da contratação para elaboração do diagnóstico situacional da Secretaria Municipal de Saúde?",
    "Q070": "Quais proibições e restrições de pessoal passam a vigorar quando a despesa total com pessoal ultrapassa 95% do limite legal da LRF?",
    "Q071": "Em quais hipóteses o órgão gerenciador pode determinar o cancelamento do registro de preços de um fornecedor na ata?",
    "Q072": "Qual o valor total previsto e a finalidade do credenciamento para aquisição de medicamentos não padronizados demandados por ordens judiciais?",
    "Q073": "Qual o objeto da ata de registro de preços destinada a suprir as necessidades do Departamento de Informática da Prefeitura?",
    "Q074": "Qual o período de prorrogação e as novas datas de vigência estipuladas no termo aditivo da ata referente ao Pregão nº 028/2024?",
    "Q075": "Em que local da Secretaria de Saúde e em quais horários devem ser entregues os equipamentos e instrumentos médico-odontológicos?",
    "Q076": "Qual o número do processo administrativo e o objeto da inexigibilidade para locação de imóvel urbano para a Secretaria de Saúde?",
    "Q077": "Qual o percentual máximo que a empresa é obrigada a aceitar em termos de acréscimos ou supressões sobre o valor inicial atualizado do contrato?",
    "Q078": "Para quanto passou o valor total do contrato de rastreamento veicular da Educação após o reajuste de 5,13% pelo IPCA?",
    "Q079": "Como é calculada a retenção de tributos e qual o critério para aplicação de multa financeira sobre a nota fiscal após o prazo?",
    "Q080": "Qual o valor do subsídio pago em cota única pelo Fundo Municipal de Cultura referente ao Edital de Chamamento Cultural nº 02/2020?",
    "Q081": "Qual o objeto registrado na ata com a empresa distribuidora para suprimento do Laboratório Público Municipal de Saúde?",
    "Q082": "Qual exigência específica de prazo de validade é feita para a entrega de géneros alimentícios destinados à merenda municipal?",
    "Q083": "Qual é a vigência fixada para a ata de registro de preços celebrada com a empresa fornecedora de medicamentos padronizados?",
    "Q084": "Qual o valor financeiro suplementado pelo Decreto nº 0005455/2025 para obras de reforma e construção de quadras poliesportivas?",
    "Q085": "Qual é o valor total contratado para a prestação dos serviços no evento de comemoração do 60º Aniversário de Emancipação Política?",
    "Q086": "Qual é o pregão eletrónico vinculado e qual o objeto a ser fornecido na ata para atender as unidades escolares do município?",
    "Q087": "Quais obrigações competem à contratante quanto ao acompanhamento dos bens e aplicação de penalidades na contratação de fornecimento?",
    "Q088": "Qual foi a despesa bruta com pessoal ativo da Prefeitura apurada no relatório fiscal do sexto bimestre de 2014?",
    "Q089": "Qual o valor percentual da multa cominatória prevista pelo artigo 156 da Nova Lei de Licitações (Lei 14.133/2021) em caso de infração?",
    "Q090": "Qual é o procedimento amigável adotado antes de recorrer ao Poder Judiciário para resolver controvérsias no contrato de consórcio?",
    "Q091": "De que forma deve ser formalizado o reajuste contratual e quais cotas legais de contratação a empresa deve manter durante a execução?",
    "Q092": "Em que condições a fusão, cisão ou incorporação da empresa contratada com outra pessoa jurídica é admitida pela administração municipal?",
    "Q093": "A quem cabe o pagamento dos direitos autorais do ECAD e qual a sanção de impedimento de licitar imposta à contratada?",
    "Q094": "Qual foi o montante arrecadado relativo a multas e juros de mora provenientes da dívida ativa tributária do município?",
    "Q095": "Qual documento fiscal demonstra o cálculo da receita corrente líquida ajustada para a despesa com pessoal no segundo bimestre de 2020?",
    "Q096": "Qual é a finalidade da câmara setorial apoiada pelo contrato de rateio de despesas do consórcio intermunicipal CIM Noroeste?",
    "Q097": "Qual o prazo limite em dias para substituição de mercadorias recusadas na entrega e quais condições fiscais devem acompanhar a nota fiscal?",
    "Q098": "Por conta de qual dotação orçamentária e fundo municipal correm as despesas de locação de imóvel para famílias em risco habitacional?",
    "Q099": "Qual o prazo máximo para a licitante vencedora assinar o contrato após convocação e qual a sanção para quem apresentar declaração falsa?",
    "Q100": "Em qual equipamento automatizado laboratorial a empresa contratada tem a obrigação técnica de cadastrar os reagentes bioquímicos?"
}

df["query_text"] = df["query_id"].map(perguntas)
df.to_csv(CAMINHO_GOLDEN, index=False, encoding="utf-8")
print(f"Salvo com 100 perguntas preenchidas em: {CAMINHO_GOLDEN}")

# 3. Persistir a tabela permanente no DuckDB da pesquisa
con = duckdb.connect(CAMINHO_BANCO)
con.execute(f"""
CREATE OR REPLACE TABLE golden_dataset AS 
SELECT 
    query_id,
    query_text,
    eixo_sugerido AS eixo_tematico,
    relevant_chunk_id,
    contrato_id,
    texto_chunk_denso
FROM read_csv_auto('{CAMINHO_GOLDEN}');
""")

print("Tabela 'golden_dataset' criada no DuckDB:")
con.execute("SELECT eixo_tematico, COUNT(*) as total FROM golden_dataset GROUP BY eixo_tematico;").show()