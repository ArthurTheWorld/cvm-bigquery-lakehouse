"""Stored procedures do BigQuery.

O que ESTES testes provam e o que não provam:
  - a LÓGICA do histórico tipo 2 (blocos `@dml`) roda em DuckDB, com dados construídos à mão;
  - a lógica das métricas de auditoria roda em DuckDB com defeitos de quantidade conhecida;
  - o SQL de cada bloco é aceito pelo parser no dialeto BigQuery;
  - o esqueleto de scripting (BEGIN/END, IF, FOR, CASE) está balanceado e o deploy é ordenado.
NÃO provam: a semântica do BigQuery (transação em script, @@row_count, EXECUTE IMMEDIATE ... INTO).
Isso só se confirma ao implantar numa conta real (ci/deploy_routines.py).
"""
import re
import sys
from datetime import date
from pathlib import Path

import duckdb
import pytest
import sqlglot

sys.path.insert(0, str(Path(__file__).parent.parent / "ci"))
import deploy_routines as dr  # noqa: E402

BQ = Path(__file__).parent.parent / "bigquery"
HIST = (BQ / "routines" / "sp_historico_fundo_mes.sql").read_text(encoding="utf-8")
AUDIT = (BQ / "routines" / "sp_auditoria_qualidade.sql").read_text(encoding="utf-8")
MES = date(2026, 10, 1)


# ---------------------------------------------------------------- deploy
def test_render_rejects_project_ids_that_could_break_identifiers():
    for bad in ["", None, "A", "meu projeto", "p`; drop table x; --", "UPPER-case-id", "x" * 40, "ab"]:
        with pytest.raises(ValueError):
            dr.render("select 1 from `{{project}}.marts.t`", bad)
    assert dr.render("`{{project}}.marts.t`", "meu-projeto-gcp") == "`meu-projeto-gcp.marts.t`"


def test_every_file_renders_without_leftover_placeholders():
    statements = dr.rendered_statements("meu-projeto-gcp")
    assert [n for n, _ in statements] == [
        "001_fundo_mes_historico.sql", "002_dq_audit_log.sql", "sp_auditoria_qualidade.sql", "sp_historico_fundo_mes.sql"]
    assert all("{{" not in sql and "meu-projeto-gcp" in sql for _, sql in statements)


def test_deploy_runs_tables_before_procedures():
    class Job:
        def result(self):
            return None

    class Client:
        def __init__(self):
            self.sqls = []

        def query(self, sql):
            self.sqls.append(sql)
            return Job()

    client = Client()
    done = dr.deploy(client, "meu-projeto-gcp")
    assert done[:2] == ["001_fundo_mes_historico.sql", "002_dq_audit_log.sql"]
    assert all(s.lstrip().upper().startswith("-- ") or "CREATE" in s.upper() for s in client.sqls)
    first_proc = next(i for i, s in enumerate(client.sqls) if "CREATE OR REPLACE PROCEDURE" in s)
    assert all("CREATE TABLE" in s for s in client.sqls[:first_proc])


# ---------------------------------------------------------------- sintaxe
def dml_blocks(sql):
    return {m.group(1): m.group(2) for m in re.finditer(r"-- @dml (\w+)\n(.*?)-- @end", sql, re.S)}


@pytest.mark.parametrize("name", ["close", "insert"])
def test_dml_blocks_parse_as_bigquery(name):
    block = dml_blocks(HIST)[name].replace("{{project}}", "proj")
    parsed = sqlglot.parse_one(block, dialect="bigquery")
    assert type(parsed).__name__ in {"Update", "Insert"}


def test_check_queries_parse_as_bigquery():
    checks = audit_checks()
    assert len(checks) == 5
    for query, _ in checks.values():
        sqlglot.parse_one(query.replace("{{project}}", "proj"), dialect="bigquery")


def strip(sql):
    sql = re.sub(r'""".*?"""', "''", sql, flags=re.S)       # strings longas
    sql = re.sub(r"'[^'\n]*'", "''", sql)                    # strings curtas
    return re.sub(r"--[^\n]*", "", sql)                      # comentários


@pytest.mark.parametrize("sql", [HIST, AUDIT], ids=["historico", "auditoria"])
def test_script_blocks_are_balanced(sql):
    body = strip(sql).upper()
    openers = (len(re.findall(r"\bBEGIN\b(?!\s+TRANSACTION)", body)) + len(re.findall(r"\bIF\b[^;]*?\bTHEN\b", body))
               + len(re.findall(r"\bFOR\b[^;]*?\bDO\b", body)) + len(re.findall(r"\bCASE\b", body)))
    closers = len(re.findall(r"\bEND\b", body))
    assert openers == closers, f"abre {openers}, fecha {closers}"
    assert body.count("BEGIN TRANSACTION") == 1 and body.count("COMMIT TRANSACTION") == 1 or "BEGIN TRANSACTION" not in body
    assert body.count("ROLLBACK TRANSACTION") == body.count("BEGIN TRANSACTION")


def test_history_procedure_is_transactional_and_validates_its_input():
    assert "ROLLBACK TRANSACTION" in HIST and "RAISE;" in HIST
    assert "EXTRACT(DAY FROM p_mes) != 1" in HIST


def test_audit_never_concatenates_the_month_into_sql():
    assert AUDIT.count("USING p_mes AS mes") == 1
    assert "@mes" in AUDIT and "CONCAT" not in strip(AUDIT).upper()   # ignora os comentários


# ---------------------------------------------------------------- lógica do histórico (DuckDB)
def duck(sql):
    """Adapta o SQL do BigQuery ao DuckDB: nomes `proj.marts.x` -> marts.x."""
    return re.sub(r"`\{\{project\}\}\.marts\.(\w+)`", r"marts.\1", sql)


class HistoryDb:
    def __init__(self):
        self.con = duckdb.connect()
        self.con.execute("create schema marts")
        self.con.execute("""create table marts.agg_fundo_mensal (
            fundo_cnpj varchar, id_subclasse varchar, mes date,
            pl_final decimal(18,2), quota_final decimal(38,12), cotistas_final bigint, captacao_liquida_mes decimal(18,2))""")
        self.con.execute("""create table marts.fundo_mes_historico as
            select fundo_cnpj, id_subclasse, mes, pl_final, quota_final, cotistas_final, captacao_liquida_mes,
                   cast(null as timestamp) valid_from, cast(null as timestamp) valid_to, cast(null as boolean) is_current
            from marts.agg_fundo_mensal where false""")
        self.tick = 0

    def set_source(self, rows):
        self.con.execute("delete from marts.agg_fundo_mensal")
        for r in rows:
            self.con.execute("insert into marts.agg_fundo_mensal values (?,?,?,?,?,?,?)", r)

    def run(self, mes=MES, steps=("close", "insert")):
        self.tick += 1
        now = f"TIMESTAMP '2026-11-{self.tick:02d} 08:00:00'"
        counts = {}
        for step in steps:
            sql = duck(dml_blocks(HIST)[step]).replace("p_mes", f"DATE '{mes}'").replace("v_agora", now)
            counts[step] = self.con.execute(sql).fetchone()[0]
        return counts

    def history(self):
        return self.con.execute("""select fundo_cnpj, mes, pl_final, is_current, valid_from, valid_to
                                   from marts.fundo_mes_historico order by fundo_cnpj, valid_from""").fetchall()

    def current_per_key(self):
        return self.con.execute("""select fundo_cnpj, count(*) from marts.fundo_mes_historico
                                   where is_current group by 1, mes""").fetchall()


def src(cnpj, pl, mes=MES, sub="", quota="1.5", cot=10, cap="0"):
    return (cnpj, sub, mes, pl, quota, cot, cap)


def test_first_load_inserts_every_fund_as_current():
    db = HistoryDb()
    db.set_source([src("A", "100.00"), src("B", "200.00"), src("C", "300.00")])
    assert db.run() == {"close": 0, "insert": 3}
    assert all(row[3] for row in db.history()) and len(db.history()) == 3


def test_rerun_without_changes_is_a_no_op():
    db = HistoryDb()
    db.set_source([src("A", "100.00"), src("B", "200.00")])
    db.run()
    before = db.history()
    assert db.run() == {"close": 0, "insert": 0}
    assert db.history() == before


def test_restatement_closes_the_old_version_and_opens_a_new_one():
    db = HistoryDb()
    db.set_source([src("A", "100.00"), src("B", "200.00")])
    db.run()
    db.set_source([src("A", "150.00"), src("B", "200.00")])          # A reapresentou o patrimônio
    assert db.run() == {"close": 1, "insert": 1}
    a = [r for r in db.history() if r[0] == "A"]
    assert [(str(r[2]), r[3]) for r in a] == [("100.00", False), ("150.00", True)]
    assert a[0][5] == a[1][4]                                        # valid_to antigo == valid_from novo: sem buraco
    assert len([r for r in db.history() if r[0] == "B"]) == 1       # B intacto
    assert all(n == 1 for _, n in db.current_per_key())             # nunca duas versões vigentes


def test_a_change_to_every_tracked_column_is_detected_including_null_transitions():
    for column, value in [("quota", "1.6"), ("cot", 11), ("cap", "5")]:
        db = HistoryDb()
        db.set_source([src("A", "100.00")])
        db.run()
        db.set_source([src("A", "100.00", **{column: value})])
        assert db.run() == {"close": 1, "insert": 1}, column
    db = HistoryDb()
    db.set_source([src("A", "100.00", quota=None)])                  # cota nula (defeito de dado)
    db.run()
    assert db.run() == {"close": 0, "insert": 0}                     # NULL = NULL não é "mudança"
    db.set_source([src("A", "100.00", quota="1.5")])                 # NULL -> valor É mudança
    assert db.run() == {"close": 1, "insert": 1}


def test_new_fund_and_other_months_are_handled_independently():
    db = HistoryDb()
    db.set_source([src("A", "100.00"), src("A", "90.00", mes=date(2026, 9, 1))])
    db.run(mes=MES)
    assert len(db.history()) == 1                                     # setembro não foi tocado
    db.set_source([src("A", "100.00"), src("N", "50.00"), src("A", "999.00", mes=date(2026, 9, 1))])
    assert db.run(mes=MES) == {"close": 0, "insert": 1}               # N entra; mudança em setembro é ignorada
    assert {r[0] for r in db.history()} == {"A", "N"}


def test_subclasses_are_independent_versions():
    db = HistoryDb()
    db.set_source([src("A", "100.00", sub="S1"), src("A", "10.00", sub="S2")])
    db.run()
    db.set_source([src("A", "101.00", sub="S1"), src("A", "10.00", sub="S2")])
    assert db.run() == {"close": 1, "insert": 1}


def test_negative_control_skipping_the_close_step_loses_the_restatement():
    """Prova que o UPDATE é necessário: só com o INSERT, a versão nova nunca entra (o NOT EXISTS
    enxerga a versão antiga como vigente). Se alguém 'simplificar' removendo o UPDATE, o teste acima falha."""
    db = HistoryDb()
    db.set_source([src("A", "100.00")])
    db.run()
    db.set_source([src("A", "150.00")])
    assert db.run(steps=("insert",)) == {"insert": 0}
    assert [str(r[2]) for r in db.history()] == ["100.00"]


# ---------------------------------------------------------------- lógica das métricas de auditoria (DuckDB)
def audit_checks():
    pattern = r"STRUCT\('(\w+)',\s*\"\"\"(.*?)\"\"\",\s*'(\w+)'\)"
    return {m.group(1): (m.group(2), m.group(3)) for m in re.finditer(pattern, AUDIT, re.S)}


def run_check(con, name, mes=MES):
    query = duck(audit_checks()[name][0]).replace("@mes", f"DATE '{mes}'")
    return con.execute(query).fetchone()[0]


@pytest.fixture()
def marts():
    con = duckdb.connect()
    con.execute("create schema marts")
    con.execute("""create table marts.fct_fundo_dia (fundo_cnpj varchar, dt_comptc date, vl_quota decimal(38,12), vl_patrim_liq decimal(18,2))""")
    con.execute("create table marts.dim_fundos (fundo_cnpj varchar)")
    con.execute("create table marts.agg_fundo_mensal (fundo_cnpj varchar, id_subclasse varchar, mes date)")
    rows = [("A", date(2026, 10, 1), "1.5", "100"), ("A", date(2026, 10, 2), "1.6", "100"),
            ("B", date(2026, 10, 5), "0", "50"),         # cota zero
            ("C", date(2026, 10, 6), "-1", "-10"),       # cota negativa E patrimônio negativo
            ("D", date(2026, 10, 7), "2.0", "-5"),       # só patrimônio negativo
            ("E", date(2026, 10, 7), "2.0", "10"),       # sem cadastro
            ("F", date(2026, 10, 31), "2.0", "10"),      # último dia do mês: ainda é outubro
            ("A", date(2026, 9, 30), "-9", "-9"),        # setembro: fora da janela
            ("A", date(2026, 11, 1), "-9", "-9")]        # novembro: fora da janela
    for r in rows:
        con.execute("insert into marts.fct_fundo_dia values (?,?,?,?)", r)
    for f in "ABCDF":
        con.execute("insert into marts.dim_fundos values (?)", [f])
    for r in [("A", "", MES), ("A", "", MES), ("B", "", MES), ("B", "S1", MES), ("B", "S1", date(2026, 9, 1))]:
        con.execute("insert into marts.agg_fundo_mensal values (?,?,?)", r)
    return con


def test_audit_metrics_count_exactly_the_injected_defects_inside_the_month(marts):
    assert run_check(marts, "linhas_fct_fundo_dia") == 7             # inclui 31/10, exclui 30/09 e 01/11
    assert run_check(marts, "cota_nao_positiva") == 2                # B (zero) e C (negativa)
    assert run_check(marts, "patrimonio_negativo") == 2              # C e D
    assert run_check(marts, "fundos_sem_cadastro") == 1              # só E
    assert run_check(marts, "chaves_duplicadas_agg_mensal") == 1     # (A, '') duplicada; (B,'S1') de setembro não conta


def test_audit_metrics_on_an_empty_month_report_zero_rows(marts):
    assert run_check(marts, "linhas_fct_fundo_dia", mes=date(2027, 1, 1)) == 0   # esperado 'positivo' -> ALERTA
    assert audit_checks()["linhas_fct_fundo_dia"][1] == "positivo"
    assert all(v[1] == "zero" for k, v in audit_checks().items() if k != "linhas_fct_fundo_dia")
