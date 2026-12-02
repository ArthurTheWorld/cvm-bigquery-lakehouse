-- Uma linha por métrica de qualidade por execução. Só cresce (append); consulte a última execução com
--   SELECT * FROM marts.dq_audit_log WHERE run_ts = (SELECT MAX(run_ts) FROM marts.dq_audit_log)
CREATE TABLE IF NOT EXISTS `{{project}}.marts.dq_audit_log` (
  run_ts   TIMESTAMP NOT NULL,
  mes      DATE      NOT NULL,
  metrica  STRING    NOT NULL,
  valor    INT64,
  esperado STRING,
  status   STRING    NOT NULL
)
PARTITION BY DATE(run_ts)
OPTIONS (description = "Resultados de sp_auditoria_qualidade.");
