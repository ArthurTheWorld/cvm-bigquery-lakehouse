-- Histórico (tipo 2) do resumo mensal de cada fundo.
--
-- Por que existe: o dbt reconstrói agg_fundo_mensal a cada execução, então quando um fundo REAPRESENTA o
-- informe e o patrimônio do mês muda, o valor antigo desaparece. Esta tabela guarda cada versão com a
-- janela em que ela valeu (valid_from/valid_to), para responder "o que sabíamos em tal data?".
--
-- O esquema nasce de um SELECT ... WHERE FALSE sobre o próprio mart: as colunas herdam EXATAMENTE os
-- tipos do dbt (BIGNUMERIC da cota, NUMERIC do patrimônio), sem digitar tipo à mão.
CREATE TABLE IF NOT EXISTS `{{project}}.marts.fundo_mes_historico`
PARTITION BY mes
CLUSTER BY fundo_cnpj
OPTIONS (description = "Versões do resumo mensal por fundo (SCD tipo 2). Carregada por sp_historico_fundo_mes.")
AS
SELECT
  fundo_cnpj,
  id_subclasse,
  mes,
  pl_final,
  quota_final,
  cotistas_final,
  captacao_liquida_mes,
  CAST(NULL AS TIMESTAMP) AS valid_from,
  CAST(NULL AS TIMESTAMP) AS valid_to,
  CAST(NULL AS BOOL)      AS is_current
FROM `{{project}}.marts.agg_fundo_mensal`
WHERE FALSE;
