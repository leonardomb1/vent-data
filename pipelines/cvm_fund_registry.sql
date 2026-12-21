-- CVM fund registry under CVM 175 (registro_fundo_classe.zip): funds, their
-- classes and subclasses, as CVM republishes it whole each day. Each run
-- replaces the five tables, and Delta keeps the earlier versions, so the
-- registry's history builds up by itself. CVM lists a fund once per manager and
-- a class once per custodian and controller: the managers and the providers are
-- tables of their own. Personal data stays out: a fund's director is left out,
-- and a manager who is a natural person (PF) is kept as such without CPF or
-- name. Data from CVM's open-data portal (ODbL).
-- The files are read as text (all_varchar, basalt 0.19.1):
-- a net worth can have more digits than a float keeps.

LET zip = 'https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip';

LOAD INTO 's3://vent-data/lake/cvm_funds/' WITH (format = 'delta') REPLACE AS
SELECT CAST(ID_Registro_Fundo AS BIGINT) AS fund_id,
       CNPJ_Fundo AS cnpj,
       CAST(Codigo_CVM AS INT) AS cvm_code,
       CAST(Data_Registro AS DATE) AS registered_on,
       CAST(Data_Constituicao AS DATE) AS constituted_on,
       Tipo_Fundo AS fund_type,
       Denominacao_Social AS name,
       CAST(Data_Cancelamento AS DATE) AS cancelled_on,
       Situacao AS status,
       CAST(Data_Inicio_Situacao AS DATE) AS status_since,
       CAST(Data_Adaptacao_RCVM175 AS DATE) AS adapted_rcvm175_on,
       CAST(Data_Inicio_Exercicio_Social AS DATE) AS fiscal_year_start,
       CAST(Data_Fim_Exercicio_Social AS DATE) AS fiscal_year_end,
       CAST(Patrimonio_Liquido AS DECIMAL(20, 2)) AS net_assets,
       CAST(Data_Patrimonio_Liquido AS DATE) AS net_assets_on,
       CNPJ_Administrador AS administrator_cnpj,
       Administrador AS administrator,
       now() AS fetched_at
FROM IDENTIFIER($zip || ' :: registro_fundo.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
QUALIFY row_number() OVER (PARTITION BY ID_Registro_Fundo ORDER BY Data_Patrimonio_Liquido DESC, CPF_CNPJ_Gestor) = 1;

LOAD INTO 's3://vent-data/lake/cvm_fund_managers/' WITH (format = 'delta') REPLACE AS
SELECT DISTINCT CAST(ID_Registro_Fundo AS BIGINT) AS fund_id,
       CNPJ_Fundo AS fund_cnpj,
       Tipo_Pessoa_Gestor AS manager_kind,
       CASE WHEN Tipo_Pessoa_Gestor = 'PJ' THEN CPF_CNPJ_Gestor END AS manager_cnpj,
       CASE WHEN Tipo_Pessoa_Gestor = 'PJ' THEN Gestor END AS manager,
       now() AS fetched_at
FROM IDENTIFIER($zip || ' :: registro_fundo.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
WHERE Tipo_Pessoa_Gestor IS NOT NULL;

LOAD INTO 's3://vent-data/lake/cvm_fund_classes/' WITH (format = 'delta') REPLACE AS
SELECT CAST(ID_Registro_Classe AS BIGINT) AS class_id,
       CAST(ID_Registro_Fundo AS BIGINT) AS fund_id,
       CNPJ_Classe AS cnpj,
       CAST(Codigo_CVM AS INT) AS cvm_code,
       CAST(Data_Registro AS DATE) AS registered_on,
       CAST(Data_Constituicao AS DATE) AS constituted_on,
       CAST(Data_Inicio AS DATE) AS started_on,
       Tipo_Classe AS class_type,
       Denominacao_Social AS name,
       Situacao AS status,
       CAST(Data_Inicio_Situacao AS DATE) AS status_since,
       Classificacao AS classification,
       Indicador_Desempenho AS benchmark,
       Classe_Cotas AS fund_of_funds,
       Classificacao_Anbima AS anbima_classification,
       Tributacao_Longo_Prazo AS long_term_taxation,
       Entidade_Investimento AS investment_entity,
       Permitido_Aplicacao_CemPorCento_Exterior AS full_foreign_allowed,
       Classe_ESG AS esg,
       Forma_Condominio AS structure,
       Exclusivo AS exclusive,
       Publico_Alvo AS target_investors,
       CAST(Patrimonio_Liquido AS DECIMAL(20, 2)) AS net_assets,
       CAST(Data_Patrimonio_Liquido AS DATE) AS net_assets_on,
       CNPJ_Auditor AS auditor_cnpj,
       Auditor AS auditor,
       now() AS fetched_at
FROM IDENTIFIER($zip || ' :: registro_classe.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
QUALIFY row_number() OVER (PARTITION BY ID_Registro_Classe ORDER BY Data_Patrimonio_Liquido DESC, CNPJ_Custodiante, CNPJ_Controlador) = 1;

LOAD INTO 's3://vent-data/lake/cvm_fund_class_providers/' WITH (format = 'delta') REPLACE AS
SELECT DISTINCT CAST(ID_Registro_Classe AS BIGINT) AS class_id, CNPJ_Classe AS class_cnpj, 'custodian' AS role, CNPJ_Custodiante AS provider_cnpj, Custodiante AS provider, now() AS fetched_at
FROM IDENTIFIER($zip || ' :: registro_classe.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
WHERE CNPJ_Custodiante IS NOT NULL
UNION ALL
SELECT DISTINCT CAST(ID_Registro_Classe AS BIGINT), CNPJ_Classe, 'controller', CNPJ_Controlador, Controlador, now()
FROM IDENTIFIER($zip || ' :: registro_classe.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
WHERE CNPJ_Controlador IS NOT NULL;

LOAD INTO 's3://vent-data/lake/cvm_fund_subclasses/' WITH (format = 'delta') REPLACE AS
SELECT CAST(ID_Registro_Classe AS BIGINT) AS class_id,
       ID_Subclasse AS subclass,
       CAST(Codigo_CVM AS INT) AS cvm_code,
       CAST(Data_Constituicao AS DATE) AS constituted_on,
       CAST(Data_Inicio AS DATE) AS started_on,
       Denominacao_Social AS name,
       Situacao AS status,
       CAST(Data_Inicio_Situacao AS DATE) AS status_since,
       Forma_Condominio AS structure,
       Exclusivo AS exclusive,
       Publico_Alvo AS target_investors,
       Previdenciario AS pension,
       Exclusivo_INR AS non_resident_only,
       Exclusivo_Previdencia_Complementar AS pension_fund_only,
       now() AS fetched_at
FROM IDENTIFIER($zip || ' :: registro_subclasse.csv') WITH (encoding = 'latin1', delimiter = ';', all_varchar = true);

-- The serving snapshots vent reads: one Parquet file a table.
LOAD INTO 's3://vent-data/serve/cvm_funds.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_funds/';
LOAD INTO 's3://vent-data/serve/cvm_fund_managers.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_managers/';
LOAD INTO 's3://vent-data/serve/cvm_fund_classes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_classes/';
LOAD INTO 's3://vent-data/serve/cvm_fund_class_providers.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_class_providers/';
LOAD INTO 's3://vent-data/serve/cvm_fund_subclasses.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_subclasses/';
