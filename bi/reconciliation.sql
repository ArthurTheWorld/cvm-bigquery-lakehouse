-- Conferência das medidas DAX: o mesmo número calculado direto no BigQuery (SQL portátil).
-- Troque o literal de @mes por um mês do seu dado (primeiro dia do mês). Total = soma de todos os fundos.

-- PL Final (total) no mês: estoque, soma entre fundos no último dia do mês de cada fundo
-- (agg_fundo_mensal já traz o PL do último dia do mês)
-- name: pl_final_total
SELECT SUM(pl_final) AS valor
FROM marts.agg_fundo_mensal
WHERE mes = DATE '2026-10-01';

-- Captação Líquida 12M: fluxo, soma dos 12 meses que terminam em @mes
-- name: captacao_liquida_12m
SELECT SUM(captacao_liquida_mes) AS valor
FROM marts.agg_fundo_mensal
WHERE mes >= DATE '2025-11-01' AND mes <= DATE '2026-10-01';

-- Rentabilidade Ponderada no mês: média da rentabilidade ponderada pelo PL final, só linhas com retorno
-- name: rentabilidade_ponderada
SELECT SUM(rentabilidade_mes * pl_final) / NULLIF(SUM(pl_final), 0) AS valor
FROM marts.agg_fundo_mensal
WHERE mes = DATE '2026-10-01' AND rentabilidade_mes IS NOT NULL;

-- Participação da maior gestora no PL do mês (fundos sem cadastro ficam no denominador)
-- name: participacao_top_gestora
WITH por_gestora AS (
  SELECT d.gestor_chave, SUM(m.pl_final) AS pl
  FROM marts.agg_fundo_mensal AS m
  LEFT JOIN marts.dim_fundos AS d ON d.fundo_cnpj = m.fundo_cnpj
  WHERE m.mes = DATE '2026-10-01'
  GROUP BY d.gestor_chave
)
SELECT MAX(CASE WHEN gestor_chave IS NOT NULL THEN pl END) / NULLIF(SUM(pl), 0) AS valor
FROM por_gestora;
