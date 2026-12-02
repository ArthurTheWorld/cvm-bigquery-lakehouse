"""Camada de BI: medidas DAX e consultas de conferência.

O DAX NÃO é executado aqui (não há Power BI). O que se prova: as medidas só citam tabelas e colunas que
existem nos modelos dbt/DDL, os parênteses fecham, e as consultas de conferência calculam o número certo
em DuckDB com dados de resultado conhecido, que é o que a medida DAX deve reproduzir no Power BI.
"""
import re
from datetime import date
from pathlib import Path

import duckdb
import pytest
import sqlglot

ROOT = Path(__file__).parent.parent
DAX = (ROOT / "bi" / "powerbi" / "measures.dax").read_text(encoding="utf-8")
RECON = (ROOT / "bi" / "reconciliation.sql").read_text(encoding="utf-8")
MARTS = ROOT / "dbt_project" / "models" / "marts"
DDL = ROOT / "bigquery" / "ddl"

# onde procurar a definição de cada tabela citada no DAX (None = tabela calculada do próprio DAX)
SOURCES = {
    "agg_fundo_mensal": [MARTS / "agg_fundo_mensal.sql"],
    "fct_fundo_dia": [MARTS / "fct_fundo_dia.sql"],
    "dim_gestoras": [MARTS / "dim_gestoras.sql"],
    "dim_fundos": [MARTS / "dim_fundos.sql"],
    "fundo_mes_historico": [DDL / "001_fundo_mes_historico.sql"],
    "dq_audit_log": [DDL / "002_dq_audit_log.sql"],
    "Mes": None,
    "Calendario": None,
}
CALENDAR_COLUMNS = {"Date"}                                   # coluna que CALENDAR() cria
MES_COLUMNS = {"Mes", "Ano", "Mês nº", "Ano-Mês"}             # colunas definidas em ADDCOLUMNS


def dax_code():
    return re.sub(r"//[^\n]*", "", DAX)                        # sem comentários


def references():
    return re.findall(r"'([A-Za-z_]+)'\[([^\]]+)\]", dax_code())


def test_dax_cites_only_known_tables():
    assert {t for t, _ in references()} <= set(SOURCES)


def test_dax_columns_exist_in_the_models():
    missing = []
    for table, column in set(references()):
        if table == "Calendario":
            ok = column in CALENDAR_COLUMNS
        elif table == "Mes":
            ok = column in MES_COLUMNS
        else:
            ok = any(re.search(rf"\b{re.escape(column)}\b", f.read_text(encoding="utf-8")) for f in SOURCES[table])
        if not ok:
            missing.append(f"{table}[{column}]")
    assert not missing, missing


def test_dax_parentheses_and_quotes_are_balanced():
    code = re.sub(r'"[^"]*"', '""', dax_code())
    assert code.count("(") == code.count(")")
    assert code.count("'") % 2 == 0


def test_every_measure_in_the_spec_exists():
    names = set(re.findall(r"^([A-ZÀ-Úa-zà-ú][^=\n]*?) =", dax_code(), re.M))
    for expected in ["Captação Líquida", "Captação Líquida 12M", "PL Final", "PL Mês Anterior", "Rentabilidade Ponderada",
                     "Participação da Gestora", "Reapresentações", "Alertas na Última Auditoria", "Cota (último dia)"]:
        assert expected in names, expected


def test_semi_additive_measures_use_lastnonblank_not_sum_over_months():
    blocks = re.split(r"\n\s*\n", dax_code())
    for name in ("PL Final =", "Cotistas Final ="):
        block = next(b for b in blocks if b.strip().startswith(name))
        assert "LASTNONBLANK" in block, name


# ---------------------------------------------------------------- consultas de conferência
def queries():
    return {m.group(1): m.group(2).strip() for m in re.finditer(r"-- name: (\w+)\n(.*?;)", RECON, re.S)}


def test_reconciliation_queries_parse_as_bigquery():
    assert set(queries()) == {"pl_final_total", "captacao_liquida_12m", "rentabilidade_ponderada", "participacao_top_gestora"}
    for sql in queries().values():
        sqlglot.parse_one(sql, dialect="bigquery")


@pytest.fixture()
def con():
    c = duckdb.connect()
    c.execute("create schema marts")
    c.execute("""create table marts.agg_fundo_mensal (fundo_cnpj varchar, id_subclasse varchar, mes date, pl_final decimal(18,2),
                 captacao_liquida_mes decimal(18,2), rentabilidade_mes double)""")
    c.execute("create table marts.dim_fundos (fundo_cnpj varchar, gestor_chave varchar)")
    rows = [  # fundo, sub, mês, PL, captação líq., rentabilidade
        ("A", "", date(2026, 10, 1), 100, 10, 0.02), ("B", "", date(2026, 10, 1), 300, -5, 0.04),
        ("C", "", date(2026, 10, 1), 600, 1, None),                      # sem retorno: fora da ponderação
        ("A", "", date(2026, 9, 1), 90, 7, 0.01),
        ("A", "", date(2025, 11, 1), 50, 100, None),                     # primeiro mês da janela de 12M
        ("A", "", date(2025, 10, 1), 50, 1000, None)]                    # 13º mês atrás: fora da janela
    for r in rows:
        c.execute("insert into marts.agg_fundo_mensal values (?,?,?,?,?,?)", r)
    for f, g in [("A", "G1"), ("B", "G1"), ("C", "G2")]:
        c.execute("insert into marts.dim_fundos values (?,?)", [f, g])
    return c


def value(con, name):
    return con.execute(queries()[name]).fetchone()[0]


def test_reconciliation_numbers_match_hand_calculation(con):
    assert value(con, "pl_final_total") == 1000                          # 100 + 300 + 600 (só outubro, não soma meses)
    assert value(con, "captacao_liquida_12m") == 10 - 5 + 1 + 7 + 100    # 113: exclui out/2025
    # (0.02*100 + 0.04*300) / (100 + 300) = 14/400 = 0.035; C não tem retorno e não entra nem no peso
    assert value(con, "rentabilidade_ponderada") == pytest.approx(0.035)
    assert value(con, "participacao_top_gestora") == pytest.approx(0.6)  # G2 = 600 de 1000
