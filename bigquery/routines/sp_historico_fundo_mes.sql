-- sp_historico_fundo_mes(p_mes): mantém marts.fundo_mes_historico (SCD tipo 2) para UM mês.
--
--   CALL `projeto.marts.sp_historico_fundo_mes`(DATE '2026-10-01', fechadas, inseridas);
--
-- Idempotente: rodar duas vezes sem mudança no mart não fecha nem insere nada. Tudo numa transação:
-- se o INSERT falhar, o UPDATE que fechou as versões antigas é desfeito (nunca fica um fundo sem versão
-- vigente). Os blocos marcados com @dml são os que o teste executa em DuckDB para provar a lógica.
CREATE OR REPLACE PROCEDURE `{{project}}.marts.sp_historico_fundo_mes`(
  p_mes DATE,
  OUT p_fechadas INT64,
  OUT p_inseridas INT64
)
OPTIONS (description = "Atualiza o histórico tipo 2 do resumo mensal de um mês (idempotente, transacional).")
BEGIN
  DECLARE v_agora TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

  IF p_mes IS NULL OR EXTRACT(DAY FROM p_mes) != 1 THEN
    RAISE USING MESSAGE = 'p_mes deve ser o primeiro dia do mês (ex.: 2026-10-01)';
  END IF;

  BEGIN
    BEGIN TRANSACTION;

    -- @dml close
    UPDATE `{{project}}.marts.fundo_mes_historico` AS h
    SET valid_to = v_agora, is_current = FALSE
    WHERE h.mes = p_mes
      AND h.is_current
      AND EXISTS (
        SELECT 1
        FROM `{{project}}.marts.agg_fundo_mensal` AS s
        WHERE s.mes = p_mes
          AND s.fundo_cnpj = h.fundo_cnpj
          AND s.id_subclasse = h.id_subclasse
          AND (
            s.pl_final             IS DISTINCT FROM h.pl_final
            OR s.quota_final       IS DISTINCT FROM h.quota_final
            OR s.cotistas_final    IS DISTINCT FROM h.cotistas_final
            OR s.captacao_liquida_mes IS DISTINCT FROM h.captacao_liquida_mes
          )
      );
    -- @end

    SET p_fechadas = @@row_count;

    -- @dml insert
    INSERT INTO `{{project}}.marts.fundo_mes_historico`
      (fundo_cnpj, id_subclasse, mes, pl_final, quota_final, cotistas_final, captacao_liquida_mes,
       valid_from, valid_to, is_current)
    SELECT
      s.fundo_cnpj, s.id_subclasse, s.mes, s.pl_final, s.quota_final, s.cotistas_final, s.captacao_liquida_mes,
      v_agora, CAST(NULL AS TIMESTAMP), TRUE
    FROM `{{project}}.marts.agg_fundo_mensal` AS s
    WHERE s.mes = p_mes
      AND NOT EXISTS (
        SELECT 1
        FROM `{{project}}.marts.fundo_mes_historico` AS h
        WHERE h.mes = p_mes
          AND h.is_current
          AND h.fundo_cnpj = s.fundo_cnpj
          AND h.id_subclasse = s.id_subclasse
      );
    -- @end

    SET p_inseridas = @@row_count;

    COMMIT TRANSACTION;
  EXCEPTION WHEN ERROR THEN
    ROLLBACK TRANSACTION;
    RAISE;
  END;
END;
