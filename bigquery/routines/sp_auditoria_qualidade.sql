-- sp_auditoria_qualidade(p_mes, p_falhar): grava em marts.dq_audit_log métricas de qualidade do mês.
--
--   CALL `projeto.marts.sp_auditoria_qualidade`(DATE '2026-10-01', FALSE);
--
-- Complementa os testes do dbt: o dbt diz se o BUILD passou; este log guarda a HISTÓRIA das métricas
-- (dá para ver o número de cotas inválidas subir ao longo das semanas). Cada métrica é uma consulta
-- executada com EXECUTE IMMEDIATE e o mês entra como PARÂMETRO (@mes), nunca concatenado.
-- Com p_falhar = TRUE a procedure levanta erro se qualquer métrica estiver fora do esperado.
CREATE OR REPLACE PROCEDURE `{{project}}.marts.sp_auditoria_qualidade`(p_mes DATE, p_falhar BOOL)
OPTIONS (description = "Registra métricas de qualidade do mês em dq_audit_log; opcionalmente falha se houver defeito.")
BEGIN
  DECLARE v_run_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_valor INT64;
  DECLARE v_status STRING;
  DECLARE v_alertas INT64 DEFAULT 0;
  -- esperado: 'zero' = qualquer valor > 0 é defeito; 'positivo' = zero linhas é defeito
  DECLARE v_checks ARRAY<STRUCT<metrica STRING, consulta STRING, esperado STRING>> DEFAULT [
    STRUCT('linhas_fct_fundo_dia',
           """SELECT COUNT(*) FROM `{{project}}.marts.fct_fundo_dia`
              WHERE dt_comptc >= @mes AND dt_comptc < DATE_ADD(@mes, INTERVAL 1 MONTH)""",
           'positivo'),
    STRUCT('cota_nao_positiva',
           """SELECT COUNT(*) FROM `{{project}}.marts.fct_fundo_dia`
              WHERE dt_comptc >= @mes AND dt_comptc < DATE_ADD(@mes, INTERVAL 1 MONTH) AND vl_quota <= 0""",
           'zero'),
    STRUCT('patrimonio_negativo',
           """SELECT COUNT(*) FROM `{{project}}.marts.fct_fundo_dia`
              WHERE dt_comptc >= @mes AND dt_comptc < DATE_ADD(@mes, INTERVAL 1 MONTH) AND vl_patrim_liq < 0""",
           'zero'),
    STRUCT('fundos_sem_cadastro',
           """SELECT COUNT(DISTINCT f.fundo_cnpj) FROM `{{project}}.marts.fct_fundo_dia` AS f
              LEFT JOIN `{{project}}.marts.dim_fundos` AS d ON d.fundo_cnpj = f.fundo_cnpj
              WHERE f.dt_comptc >= @mes AND f.dt_comptc < DATE_ADD(@mes, INTERVAL 1 MONTH) AND d.fundo_cnpj IS NULL""",
           'zero'),
    STRUCT('chaves_duplicadas_agg_mensal',
           """SELECT COUNT(*) FROM (
                SELECT fundo_cnpj, id_subclasse FROM `{{project}}.marts.agg_fundo_mensal`
                WHERE mes = @mes GROUP BY fundo_cnpj, id_subclasse HAVING COUNT(*) > 1)""",
           'zero')
  ];

  IF p_mes IS NULL OR EXTRACT(DAY FROM p_mes) != 1 THEN
    RAISE USING MESSAGE = 'p_mes deve ser o primeiro dia do mês (ex.: 2026-10-01)';
  END IF;

  FOR item IN (SELECT * FROM UNNEST(v_checks)) DO
    EXECUTE IMMEDIATE item.consulta INTO v_valor USING p_mes AS mes;
    SET v_status = CASE
      WHEN item.esperado = 'zero'     AND v_valor = 0 THEN 'OK'
      WHEN item.esperado = 'positivo' AND v_valor > 0 THEN 'OK'
      ELSE 'ALERTA'
    END;
    IF v_status = 'ALERTA' THEN
      SET v_alertas = v_alertas + 1;
    END IF;
    INSERT INTO `{{project}}.marts.dq_audit_log` (run_ts, mes, metrica, valor, esperado, status)
    VALUES (v_run_ts, p_mes, item.metrica, v_valor, item.esperado, v_status);
  END FOR;

  IF p_falhar AND v_alertas > 0 THEN
    RAISE USING MESSAGE = FORMAT('%d métrica(s) de qualidade em ALERTA para %t; veja marts.dq_audit_log', v_alertas, p_mes);
  END IF;
END;
