# Relatório de custo: marts.fct_fundo_dia

**Ainda não foi gerado.** Os números dependem do seu projeto e dos seus dados, e o ambiente onde este código
foi escrito não tem acesso ao BigQuery. Para gerar (substitua este arquivo):

```bash
python ci/cost_report.py --project <seu-projeto> --month 2026-10-01             # dry-run, não cobra
python ci/cost_report.py --project <seu-projeto> --month 2026-10-01 --execute   # cobrado real, com teto de 5 GiB
```

Depois de rodar, cole o resultado no README e use na entrevista: "uma consulta por fundo e mês lê X% da
varredura total".
