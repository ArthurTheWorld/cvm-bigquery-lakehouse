from datetime import date

import pytest

import cvm_files as cf
import cvm_tasks as ct
import fetch_cvm as fc
from fakes import FakeBucket, FakeSession, latin1_csv, make_zip
from test_load_bigquery import COLS, FakeBQ, FakeReader, INF_NEW, ROW, loader

DADOS = "https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS"


class FakeStorage:
    def __init__(self):
        self.bucket_obj = FakeBucket()

    def bucket(self, name):
        self.last = name
        return self.bucket_obj


def test_months_for_run_covers_current_and_previous_month():
    assert ct.months_for_run(date(2026, 10, 12), 2) == ["202609", "202610"]
    assert ct.months_for_run(date(2026, 1, 5), 2) == ["202512", "202601"]


def test_run_fetch_lands_files_in_the_bucket_under_the_prefix():
    storage = FakeStorage()
    session = FakeSession({
        f"{DADOS}/inf_diario_fi_202610.zip": make_zip({"inf_diario_fi_202610.csv": latin1_csv(INF_NEW, [ROW])}),
        cf.CAD_FI_URL: latin1_csv("CNPJ_FUNDO;DENOM_SOCIAL", ["00.000.000/0001-91;X"]),
    })
    summary = ct.run_fetch(["202610"], "meu-bucket", "cvm", today=date(2026, 10, 12), storage_client=storage, session=session)
    assert storage.last == "meu-bucket"
    assert sorted(storage.bucket_obj.store) == ["cvm/cad_fi/data=20261012/cad_fi.csv", "cvm/inf_diario/ano_mes=202610/inf_diario_fi_202610.csv"]
    assert summary["inf_diario"] == {"202610": "written"}


def test_run_load_loads_every_month_of_the_window_even_if_the_download_skipped_them():
    """Se o download gravou e a carga falhou, a execução seguinte vê o arquivo como 'igual' (skipped):
    a carga NÃO pode depender disso."""
    uri = lambda m: f"gs://b/cvm/{fc.inf_diario_key(m)}"
    cad_uri = f"gs://b/cvm/{fc.cad_fi_key(date(2026, 10, 12))}"
    files = {uri("202609"): latin1_csv(INF_NEW, [ROW]), uri("202610"): latin1_csv(INF_NEW, [ROW]),
             cad_uri: latin1_csv("CNPJ_FUNDO;DENOM_SOCIAL", ["00.000.000/0001-91;X"])}
    bq = FakeBQ(existing=COLS + ["cnpj_fundo", "denom_social"])
    result = ct.run_load(["202609", "202610"], "20261012", "meu-projeto-gcp", "b", "cvm", loader=loader(bq, files))
    assert sorted(result["inf_diario"]) == ["202609", "202610"] and list(result["cad_fi"]) == ["20261012"]
    assert sum(1 for s in bq.sqls() if s.startswith("BEGIN TRANSACTION")) == 3  # 2 meses + 1 snapshot


def test_settings_requires_project_and_bucket(monkeypatch):
    monkeypatch.delenv("GCP_PROJECT", raising=False)
    monkeypatch.delenv("CVM_BUCKET", raising=False)
    with pytest.raises(RuntimeError, match="GCP_PROJECT"):
        ct.settings()
    monkeypatch.setenv("GCP_PROJECT", "p")
    monkeypatch.setenv("CVM_BUCKET", "b")
    cfg = ct.settings()
    assert cfg["prefix"] == "cvm" and cfg["months_back"] == 2 and cfg["dbt_target"] == "dev"


class FakeRows:
    def __init__(self, rows):
        self.rows = rows

    def result(self):
        return self.rows


class FakeRoutineBQ:
    """Responde o SELECT final do script de histórico e registra tudo o que foi enviado."""

    def __init__(self, counts=(0, 3)):
        self.counts, self.sent = counts, []

    def query(self, sql):
        self.sent.append(sql)
        return FakeRows([{"fechadas": self.counts[0], "inseridas": self.counts[1]}])


def test_month_start_validates_the_value_that_goes_into_sql():
    assert ct.month_start("202610") == date(2026, 10, 1)
    for bad in ["2026-10", "20261", "2026100", "abcdef", "202613", "202600", "", None, "2026'; drop"]:
        with pytest.raises((ValueError, TypeError)):
            ct.month_start(bad)


def test_run_history_calls_the_procedure_once_per_month_and_returns_counts():
    bq = FakeRoutineBQ(counts=(2, 5))
    out = ct.run_history(["202609", "202610"], "meu-projeto-gcp", client=bq)
    assert out == {"202609": {"fechadas": 2, "inseridas": 5}, "202610": {"fechadas": 2, "inseridas": 5}}
    assert len(bq.sent) == 2
    assert "CALL `meu-projeto-gcp.marts.sp_historico_fundo_mes`(DATE '2026-09-01', fechadas, inseridas)" in bq.sent[0]
    assert "DATE '2026-10-01'" in bq.sent[1]


def test_run_history_refuses_a_bad_month_before_sending_anything():
    bq = FakeRoutineBQ()
    with pytest.raises(ValueError):
        ct.run_history(["202610", "bad"], "meu-projeto-gcp", client=bq)
    assert bq.sent == []              # valida todos os meses antes de enviar qualquer SQL


def test_run_quality_audit_passes_the_failure_flag():
    bq = FakeRoutineBQ()
    ct.run_quality_audit("202610", "meu-projeto-gcp", client=bq)
    ct.run_quality_audit("202610", "meu-projeto-gcp", fail_on_alert=True, client=bq)
    assert bq.sent[0].endswith("(DATE '2026-10-01', FALSE);") and bq.sent[1].endswith("(DATE '2026-10-01', TRUE);")
    assert "sp_auditoria_qualidade" in bq.sent[0]
