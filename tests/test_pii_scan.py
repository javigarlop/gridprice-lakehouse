"""The PII scan (ADR 0015) on the generator's own output and on the repo's contracts."""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest
from presidio_analyzer import BatchAnalyzerEngine

from gridprice.governance import pii_scan
from gridprice.governance.pii_scan import Property
from gridprice.ingestion.synthetic.__main__ import main as generate

CONTRACTS = Path(__file__).parents[1] / "contracts"
# Presidio finds these; date_of_birth and postcode are classified in the contract by hand.
DETECTED = {"first_name", "last_name", "email", "phone_number", "street_address", "city", "iban"}


@pytest.fixture(scope="module")
def analyzer() -> BatchAnalyzerEngine:
    return pii_scan.build_analyzer()


@pytest.fixture(scope="module")
def landing(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("landing")
    assert generate(["--date", "2026-11-29", "--customers", "200", "--out", str(out)]) == 0
    return out


def test_repo_contracts_classify_every_property() -> None:
    contracts = pii_scan.load_contracts(CONTRACTS)

    assert {"bronze.customers", "gold.consumption_cost", "marts.monthly_bill"} <= set(contracts)
    assert pii_scan.contract_problems(contracts) == []


@pytest.mark.parametrize(
    ("prop", "problem"),
    [
        (Property(None, ()), "classification None"),
        (Property("secret", ()), "classification 'secret'"),
        (Property("restricted", ()), "needs exactly a pii:<category> tag"),
        (Property("internal", ("pii:email",)), "needs exactly a pii:<category> tag"),
    ],
)
def test_contract_problems(prop: Property, problem: str) -> None:
    problems = pii_scan.contract_problems({"bronze.customers": {"email": prop}})

    assert len(problems) == 1
    assert problems[0].startswith("bronze.customers.email: ")
    assert problem in problems[0]


def test_detect_finds_the_pii_columns(landing: Path, analyzer: BatchAnalyzerEngine) -> None:
    customers = pd.read_parquet(landing / "customers" / "2026-11-29.parquet")

    found = pii_scan.detect(customers, analyzer)

    assert set(found) == DETECTED
    assert found["iban"]["IBAN_CODE"] == 1.0
    assert found["email"]["EMAIL_ADDRESS"] == 1.0


@pytest.mark.parametrize("dataset", ["tariffs", "meters"])
def test_detect_finds_nothing_without_pii(
    landing: Path, analyzer: BatchAnalyzerEngine, dataset: str
) -> None:
    frame = pd.read_parquet(landing / dataset / "2026-11-29.parquet")

    assert pii_scan.detect(frame, analyzer) == {}


def test_detect_skips_empty_text_columns(analyzer: BatchAnalyzerEngine) -> None:
    frame = pd.DataFrame({"note": pd.Series([None, None], dtype="string")})

    assert pii_scan.detect(frame, analyzer) == {}


def test_data_problems_pass_with_the_repo_contracts(
    landing: Path, analyzer: BatchAnalyzerEngine
) -> None:
    contracts = pii_scan.load_contracts(CONTRACTS)

    assert pii_scan.data_problems(landing, contracts, analyzer) == []


def test_data_problems_flag_unrestricted_and_missing_columns(
    landing: Path, analyzer: BatchAnalyzerEngine
) -> None:
    contracts = pii_scan.load_contracts(CONTRACTS)
    columns = dict(contracts["bronze.customers"])
    columns["email"] = Property("internal", ())
    del columns["iban"]
    contracts["bronze.customers"] = columns

    problems = pii_scan.data_problems(landing, contracts, analyzer)

    assert len(problems) == 2
    assert any(p.startswith("bronze.customers.email: ") and "'internal' in" in p for p in problems)
    assert any(p.startswith("bronze.customers.iban: ") and "missing from" in p for p in problems)


def test_data_problems_flag_pii_without_a_contract(
    landing: Path, analyzer: BatchAnalyzerEngine, tmp_path: Path
) -> None:
    shutil.copytree(landing / "customers", tmp_path / "people")
    (tmp_path / "empty").mkdir()

    problems = pii_scan.data_problems(tmp_path, {}, analyzer)

    assert {p.split(":", 1)[0] for p in problems} == {f"bronze.people.{c}" for c in DETECTED}
    assert all("bronze.people has no contract" in p for p in problems)


def test_newest_file_takes_the_latest_day_across_zones(tmp_path: Path) -> None:
    for name in ["ES/2026-11-29", "NL/2026-11-28", "DE_LU/2026-11-27"]:
        (tmp_path / f"{name}.parquet").parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f"{name}.parquet").touch()

    assert pii_scan.newest_file(tmp_path) == tmp_path / "ES" / "2026-11-29.parquet"


def test_main_passes_on_the_generator_output(landing: Path) -> None:
    assert pii_scan.main(["--landing", str(landing), "--contracts", str(CONTRACTS)]) == 0


def test_main_fails_on_an_unclassified_contract(landing: Path, tmp_path: Path) -> None:
    contract = (CONTRACTS / "bronze_customers.odcs.yaml").read_text()
    (tmp_path / "bronze_customers.odcs.yaml").write_text(
        contract.replace('        classification: restricted\n        tags: ["pii:iban"]\n', "")
    )

    assert pii_scan.main(["--landing", str(landing), "--contracts", str(tmp_path)]) == 1
