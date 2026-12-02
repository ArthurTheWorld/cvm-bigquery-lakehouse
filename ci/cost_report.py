"""Mede quanto o BigQuery lê em consultas típicas sobre marts.fct_fundo_dia (partição por dia, cluster
por fundo) e gera uma tabela em Markdown. É a PROVA de que a partição e o cluster reduzem custo.

    python ci/cost_report.py --project meu-projeto --month 2026-10-01              # dry-run: não cobra nada
    python ci/cost_report.py --project meu-projeto --month 2026-10-01 --execute    # executa (com teto de bytes)

Dois modos, porque medem coisas diferentes:
  dry-run   estimativa do BigQuery antes de executar. Mostra bem o efeito da PARTIÇÃO. Para tabelas
            clusterizadas a estimativa é um LIMITE SUPERIOR: não enxerga o efeito do cluster.
  --execute roda de verdade e lê total_bytes_billed, o que o BigQuery cobraria. Mostra o efeito do
            CLUSTER. Roda com maximum_bytes_billed (falha em vez de cobrar acima do teto) e sem cache.

Os números vêm do SEU projeto e dos SEUS dados: nada aqui é medido de antemão.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional

CNPJ = re.compile(r"^\d{14}$")
PROJECT_ID = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
GIB = 1024 ** 3


def month_bounds(month: str) -> tuple[date, date]:
    start = date.fromisoformat(month)
    if start.day != 1:
        raise ValueError(f"--month deve ser o primeiro dia do mês, recebi {month}")
    end = date(start.year + (start.month == 12), start.month % 12 + 1, 1)
    return start, end


def build_cases(project: str, month: str, cnpj: str) -> List[Dict[str, str]]:
    """As quatro consultas, cada uma com uma pergunta de negócio real. Valores validados antes de
    entrarem no SQL (projeto, mês e CNPJ não vêm de fonte confiável)."""
    if not PROJECT_ID.match(project or ""):
        raise ValueError(f"ID de projeto inválido: {project!r}")
    if not CNPJ.match(cnpj or ""):
        raise ValueError(f"CNPJ deve ter 14 dígitos, recebi {cnpj!r}")
    start, end = month_bounds(month)
    table = f"`{project}.marts.fct_fundo_dia`"
    period = f"dt_comptc >= DATE '{start}' AND dt_comptc < DATE '{end}'"
    return [
        {"nome": "Todo o histórico, todos os fundos", "efeito": "nenhum (varredura total)",
         "sql": f"SELECT SUM(vl_patrim_liq) FROM {table}"},
        {"nome": "Um mês, todos os fundos", "efeito": "partição",
         "sql": f"SELECT SUM(vl_patrim_liq) FROM {table} WHERE {period}"},
        {"nome": "Um fundo, todo o histórico", "efeito": "cluster",
         "sql": f"SELECT SUM(vl_patrim_liq) FROM {table} WHERE fundo_cnpj = '{cnpj}'"},
        {"nome": "Um fundo, um mês", "efeito": "partição + cluster",
         "sql": f"SELECT SUM(vl_patrim_liq) FROM {table} WHERE {period} AND fundo_cnpj = '{cnpj}'"},
    ]


def humanize(n: Optional[int]) -> str:
    if n is None:
        return "-"
    for unit, size in (("GiB", GIB), ("MiB", 1024 ** 2), ("KiB", 1024)):
        if n >= size:
            return f"{n / size:.2f} {unit}"
    return f"{n} B"


def measure(client, sql: str, execute: bool, max_bytes: int, config_factory: Callable) -> Dict[str, Optional[int]]:
    """Dry-run devolve total_bytes_processed. Execução devolve também total_bytes_billed."""
    config = config_factory(dry_run=not execute, use_query_cache=False,
                            **({"maximum_bytes_billed": max_bytes} if execute else {}))
    job = client.query(sql, job_config=config)
    if execute:
        job.result()
    processed = getattr(job, "total_bytes_processed", None)
    if processed is None:
        raise RuntimeError("o BigQuery não informou total_bytes_processed; confira a consulta e as permissões")
    return {"processed": int(processed), "billed": int(job.total_bytes_billed) if execute and job.total_bytes_billed is not None else None}


def build_report(cases: List[Dict[str, str]], results: List[Dict[str, Optional[int]]], execute: bool,
                 project: str, month: str, cnpj: str, price_per_tib: Optional[float], now: Optional[datetime] = None) -> str:
    now = now or datetime.now(timezone.utc)
    base_key = "billed" if execute else "processed"
    base = results[0][base_key] or 0
    head = ["Consulta", "Efeito esperado", "Bytes estimados (dry-run)"]
    if execute:
        head.append("Bytes cobrados")
    head.append("% da varredura total")
    if price_per_tib is not None:
        head.append(f"US$ (a {price_per_tib}/TiB)")
    lines = ["| " + " | ".join(head) + " |", "|" + "|".join(["---"] * len(head)) + "|"]
    for case, res in zip(cases, results, strict=True):
        value = res[base_key]
        pct = f"{100 * value / base:.2f}%" if base and value is not None else "-"
        row = [case["nome"], case["efeito"], humanize(res["processed"])]
        if execute:
            row.append(humanize(res["billed"]))
        row.append(pct)
        if price_per_tib is not None:
            row.append("-" if value is None else f"{value / 1024 ** 4 * price_per_tib:.6f}")
        lines.append("| " + " | ".join(row) + " |")
    mode = "execução real (total_bytes_billed)" if execute else "dry-run (estimativa; limite superior para o cluster)"
    return (
        f"# Relatório de custo: marts.fct_fundo_dia\n\n"
        f"- Gerado em: {now:%Y-%m-%d %H:%M} UTC\n- Projeto: `{project}`\n- Mês: {month}\n- Fundo: `{cnpj}`\n- Modo: {mode}\n\n"
        + "\n".join(lines)
        + "\n\nComo ler: a coluna `% da varredura total` compara cada consulta com a primeira. "
          "Partição reduz o que é lido quando o filtro é sobre `dt_comptc`; cluster reduz quando o filtro é sobre "
          "`fundo_cnpj`, e só aparece nos bytes **cobrados** (modo `--execute`).\n"
    )


def default_cnpj(client, project: str, month: str, config_factory: Callable) -> str:
    start, end = month_bounds(month)
    sql = (f"SELECT fundo_cnpj FROM `{project}.marts.fct_fundo_dia` "
           f"WHERE dt_comptc >= DATE '{start}' AND dt_comptc < DATE '{end}' GROUP BY fundo_cnpj ORDER BY COUNT(*) DESC LIMIT 1")
    rows = list(client.query(sql, job_config=config_factory(use_query_cache=False)).result())
    if not rows:
        raise RuntimeError(f"nenhum fundo em marts.fct_fundo_dia para {month}; rode o pipeline antes")
    return str(rows[0]["fundo_cnpj"])


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", default=os.getenv("GCP_PROJECT"))
    parser.add_argument("--month", required=True, help="primeiro dia do mês, AAAA-MM-01")
    parser.add_argument("--cnpj", help="14 dígitos; se omitido, usa o fundo com mais linhas no mês")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--max-gib", type=float, default=5.0, help="teto de bytes cobrados por consulta em --execute")
    parser.add_argument("--price-per-tib", type=float, help="preço on-demand por TiB (confira na página de preços do BigQuery)")
    parser.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "docs" / "COST_REPORT.md"))
    args = parser.parse_args(argv)
    if not args.project:
        parser.error("informe --project ou defina GCP_PROJECT")
    from google.cloud import bigquery

    client = bigquery.Client(project=args.project, location=os.getenv("BQ_LOCATION", "southamerica-east1"))
    factory = bigquery.QueryJobConfig
    cnpj = args.cnpj or default_cnpj(client, args.project, args.month, factory)
    cases = build_cases(args.project, args.month, cnpj)
    results = [measure(client, c["sql"], args.execute, int(args.max_gib * GIB), factory) for c in cases]
    report = build_report(cases, results, args.execute, args.project, args.month, cnpj, args.price_per_tib)
    Path(args.out).write_text(report, encoding="utf-8")
    print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
