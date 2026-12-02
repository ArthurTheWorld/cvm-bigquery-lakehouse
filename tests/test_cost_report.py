import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "ci"))
import cost_report as cr  # noqa: E402

CNPJ = "12345678000199"
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)


def cfg(**kw):
    return kw


class Job:
    def __init__(self, processed, billed):
        self.total_bytes_processed, self.total_bytes_billed = processed, billed

    def result(self):
        return []


class Client:
    """Devolve bytes diferentes por forma de consulta e guarda as configurações recebidas."""

    def __init__(self, none=False):
        self.calls, self.none = [], none

    def query(self, sql, job_config=None):
        self.calls.append((sql, job_config))
        if self.none:
            return Job(None, None)
        if "fundo_cnpj = " in sql and "dt_comptc >=" in sql:
            return Job(1000, 1_000)
        if "fundo_cnpj = " in sql:
            return Job(50_000_000, 2_000_000)
        if "dt_comptc >=" in sql:
            return Job(100_000_000, 100_000_000)
        return Job(3 * cr.GIB, 3 * cr.GIB)


def test_month_bounds_handle_december_and_reject_mid_month():
    assert cr.month_bounds("2026-12-01") == (cr.date(2026, 12, 1), cr.date(2027, 1, 1))
    with pytest.raises(ValueError):
        cr.month_bounds("2026-12-15")


def test_cases_cover_partition_cluster_and_both_and_filter_on_the_right_columns():
    cases = cr.build_cases("meu-projeto-gcp", "2026-10-01", CNPJ)
    assert [c["efeito"] for c in cases] == ["nenhum (varredura total)", "partição", "cluster", "partição + cluster"]
    assert "WHERE" not in cases[0]["sql"]
    assert "dt_comptc >= DATE '2026-10-01' AND dt_comptc < DATE '2026-11-01'" in cases[1]["sql"]
    assert f"fundo_cnpj = '{CNPJ}'" in cases[2]["sql"] and "dt_comptc" not in cases[2]["sql"]
    assert "dt_comptc >=" in cases[3]["sql"] and "fundo_cnpj" in cases[3]["sql"]


@pytest.mark.parametrize("project,cnpj", [("meu projeto", CNPJ), ("meu-projeto-gcp", "1'; drop"), ("meu-projeto-gcp", "123"), ("`x`", CNPJ)])
def test_inputs_that_go_into_sql_are_validated(project, cnpj):
    with pytest.raises(ValueError):
        cr.build_cases(project, "2026-10-01", cnpj)


def test_dry_run_sends_dry_run_without_cache_and_without_a_billing_cap():
    client = Client()
    cr.measure(client, "select 1", execute=False, max_bytes=5, config_factory=cfg)
    assert client.calls[0][1] == {"dry_run": True, "use_query_cache": False}


def test_execute_sets_a_bytes_billed_cap_and_reads_billed_bytes():
    client = Client()
    out = cr.measure(client, "SELECT SUM(x) FROM t", execute=True, max_bytes=123, config_factory=cfg)
    assert client.calls[0][1] == {"dry_run": False, "use_query_cache": False, "maximum_bytes_billed": 123}
    assert out == {"processed": 3 * cr.GIB, "billed": 3 * cr.GIB}


def test_missing_bytes_is_an_error_not_a_silent_zero():
    with pytest.raises(RuntimeError, match="total_bytes_processed"):
        cr.measure(Client(none=True), "select 1", execute=False, max_bytes=1, config_factory=cfg)


def test_report_percentages_are_relative_to_the_full_scan():
    client = Client()
    cases = cr.build_cases("meu-projeto-gcp", "2026-10-01", CNPJ)
    results = [cr.measure(client, c["sql"], True, 10 ** 12, cfg) for c in cases]
    report = cr.build_report(cases, results, True, "meu-projeto-gcp", "2026-10-01", CNPJ, None, now=NOW)
    rows = [r for r in report.splitlines() if r.startswith("| ") and "---" not in r][1:]
    pct = [r.split("|")[-2].strip() for r in rows]
    assert pct == ["100.00%", "3.10%", "0.06%", "0.00%"]            # cobrado: 3GiB, 100MB, 2MB, 1000B (dividido por 3GiB)
    assert "Bytes cobrados" in report and "2026-12-02 12:00 UTC" in report and "US$" not in report


def test_price_column_appears_only_when_the_user_supplies_a_price():
    cases = cr.build_cases("meu-projeto-gcp", "2026-10-01", CNPJ)
    results = [{"processed": 1024 ** 4, "billed": None}] * 4
    report = cr.build_report(cases, results, False, "meu-projeto-gcp", "2026-10-01", CNPJ, 10.0, now=NOW)
    assert "US$ (a 10.0/TiB)" in report and "| 10.000000 |" in report and "Bytes cobrados" not in report


def test_humanize():
    assert cr.humanize(None) == "-" and cr.humanize(512) == "512 B" and cr.humanize(2048) == "2.00 KiB"
    assert cr.humanize(3 * cr.GIB) == "3.00 GiB"


def test_default_cnpj_picks_a_fund_and_fails_when_the_month_is_empty():
    class Rows(Client):
        def __init__(self, rows):
            super().__init__()
            self.rows = rows

        def query(self, sql, job_config=None):
            self.calls.append((sql, job_config))
            return type("J", (), {"result": lambda s: self.rows})()

    assert cr.default_cnpj(Rows([{"fundo_cnpj": CNPJ}]), "meu-projeto-gcp", "2026-10-01", cfg) == CNPJ
    with pytest.raises(RuntimeError, match="nenhum fundo"):
        cr.default_cnpj(Rows([]), "meu-projeto-gcp", "2026-10-01", cfg)
