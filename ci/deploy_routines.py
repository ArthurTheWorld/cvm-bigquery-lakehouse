"""Cria (ou atualiza) as tabelas de apoio e as stored procedures do BigQuery.

    bigquery/ddl/*.sql       tabelas (CREATE TABLE IF NOT EXISTS): rodam primeiro, em ordem de nome
    bigquery/routines/*.sql  procedures (CREATE OR REPLACE PROCEDURE): rodam depois

Rode DEPOIS do primeiro `dbt build`, porque a tabela de histórico herda os tipos de
marts.agg_fundo_mensal. É idempotente: pode rodar a cada deploy.

    python ci/deploy_routines.py --project meu-projeto            # cria no BigQuery
    python ci/deploy_routines.py --project meu-projeto --print    # só mostra o SQL renderizado
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path
from typing import List, Tuple

ROOT = Path(__file__).resolve().parent.parent / "bigquery"
PROJECT_ID = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")  # regra de ID de projeto do GCP
PLACEHOLDER = "{{project}}"


def render(sql: str, project: str) -> str:
    """Troca o placeholder pelo projeto. O ID é validado: vai para dentro de identificadores com crase."""
    if not PROJECT_ID.match(project or ""):
        raise ValueError(f"ID de projeto inválido: {project!r}")
    return sql.replace(PLACEHOLDER, project)


def ordered_files(root: Path = ROOT) -> List[Path]:
    return sorted((root / "ddl").glob("*.sql")) + sorted((root / "routines").glob("*.sql"))


def rendered_statements(project: str, root: Path = ROOT) -> List[Tuple[str, str]]:
    out = []
    for path in ordered_files(root):
        sql = render(path.read_text(encoding="utf-8"), project)
        if "{{" in sql:
            raise ValueError(f"{path.name}: placeholder não resolvido")
        out.append((path.name, sql))
    return out


def deploy(client, project: str, root: Path = ROOT) -> List[str]:
    done = []
    for name, sql in rendered_statements(project, root):
        client.query(sql).result()
        done.append(name)
    return done


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", default=os.getenv("GCP_PROJECT"))
    parser.add_argument("--print", action="store_true", dest="only_print")
    args = parser.parse_args(argv)
    if not args.project:
        parser.error("informe --project ou defina GCP_PROJECT")
    if args.only_print:
        for name, sql in rendered_statements(args.project):
            print(f"-- {name}\n{sql}\n")
        return 0
    from google.cloud import bigquery  # import tardio: os testes não precisam da biblioteca

    client = bigquery.Client(project=args.project, location=os.getenv("BQ_LOCATION", "southamerica-east1"))
    for name in deploy(client, args.project):
        print(f"> {name}: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
