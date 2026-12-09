"""PII scan: fail when a dataset holds PII that its ODCS contract doesn't classify (ADR 0015).

Two checks, both needed for a pass:

1. **Contracts.** Every property in ``contracts/*.odcs.yaml`` has a ``classification`` from
   ``CLASSIFICATIONS``, and a property is ``restricted`` exactly when it has a ``pii:<category>``
   tag. The categories are the values of the ``pii`` column tag on Databricks
   (governance/databricks/vault.sql).
2. **Data.** Presidio samples every text column of every landing dataset. A column where enough
   values hold a PII entity must be ``restricted`` in the contract for that dataset's Bronze
   table; a dataset with such a column and no contract fails too.

Presidio's spaCy model is the multilingual ``xx_ent_wiki_sm``, because the names and addresses
are Spanish, Dutch and German. Presidio can't tell a date of birth from any other date, and has
no recognizer for these postcodes, so those columns rely on the contract alone.

Usage: python -m gridprice.governance.pii_scan [--landing landing] [--contracts contracts]
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import yaml
from presidio_analyzer import AnalyzerEngine, BatchAnalyzerEngine
from presidio_analyzer.nlp_engine import NlpEngineProvider
from presidio_analyzer.predefined_recognizers import PhoneRecognizer

log = logging.getLogger(__name__)

# public: anyone may see it. internal: not personal. confidential: a pseudonym (customer_id,
# meter_id), still personal data under GDPR. restricted: identifies a person; tagged pii.
CLASSIFICATIONS = frozenset({"public", "internal", "confidential", "restricted"})
PII_CLASSIFICATION = "restricted"
PII_TAG = "pii:"

# Entities that identify a person. DATE_TIME and URL are left out: every date and every email
# would match them, so they say nothing about a column.
ENTITIES = (
    "PERSON",
    "LOCATION",
    "EMAIL_ADDRESS",
    "PHONE_NUMBER",
    "IBAN_CODE",
    "CREDIT_CARD",
    "IP_ADDRESS",
)
PHONE_REGIONS = ("ES", "NL", "DE")
SPACY_MODEL = "xx_ent_wiki_sm"
# Presidio scores a phone number 0.4, a name or place from spaCy 0.85, a valid IBAN 1.0.
SCORE_THRESHOLD = 0.4
# Share of sampled values with an entity above which a column holds PII. Measured on the
# generator's data (ADR 0015): PII columns 0.55 to 1.0, other columns 0.14 at most.
COLUMN_THRESHOLD = 0.3
SAMPLE_ROWS = 200
SAMPLE_SEED = 0
# Landing datasets load into Bronze tables of the same name.
LANDING_SCHEMA = "bronze"


@dataclass(frozen=True)
class Property:
    """A contract property's classification and tags."""

    classification: str | None
    tags: tuple[str, ...]

    @property
    def pii_tags(self) -> tuple[str, ...]:
        return tuple(tag for tag in self.tags if tag.startswith(PII_TAG))


# "<schema>.<table>" -> column -> Property
Contracts = dict[str, dict[str, Property]]


def load_contracts(folder: Path) -> Contracts:
    """Read every ODCS contract in ``folder``, keyed by the schema and table it describes."""
    contracts: Contracts = {}
    for path in sorted(folder.glob("*.odcs.yaml")):
        doc = yaml.safe_load(path.read_text())
        schemas = {server["schema"] for server in doc.get("servers", [])}
        for table in doc.get("schema", []):
            columns = {
                prop["name"]: Property(prop.get("classification"), tuple(prop.get("tags", [])))
                for prop in table.get("properties", [])
            }
            for schema in schemas:
                contracts[f"{schema}.{table['name']}"] = columns
    return contracts


def contract_problems(contracts: Contracts) -> list[str]:
    """Properties without a valid classification, or whose pii tag and classification disagree."""
    problems = []
    for table, columns in sorted(contracts.items()):
        for column, prop in columns.items():
            where = f"{table}.{column}"
            if prop.classification not in CLASSIFICATIONS:
                problems.append(
                    f"{where}: classification {prop.classification!r} not in "
                    f"{sorted(CLASSIFICATIONS)}"
                )
            elif (prop.classification == PII_CLASSIFICATION) != bool(prop.pii_tags):
                problems.append(
                    f"{where}: {PII_CLASSIFICATION!r} needs exactly a pii:<category> "
                    f"tag, and the tag needs {PII_CLASSIFICATION!r}"
                )
    return problems


def build_analyzer() -> BatchAnalyzerEngine:
    """Presidio with the multilingual spaCy model and phone numbers from the three countries."""
    nlp = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            # Presidio's recognizers are registered for "en"; the model is what reads the text.
            "models": [{"lang_code": "en", "model_name": SPACY_MODEL}],
            "ner_model_configuration": {
                "model_to_presidio_entity_mapping": {"PER": "PERSON", "LOC": "LOCATION"},
                "labels_to_ignore": ["ORG", "MISC"],
            },
        }
    ).create_engine()
    engine = AnalyzerEngine(nlp_engine=nlp)
    engine.registry.remove_recognizer("PhoneRecognizer")
    engine.registry.add_recognizer(PhoneRecognizer(supported_regions=PHONE_REGIONS))
    return BatchAnalyzerEngine(engine)


def detect(frame: pd.DataFrame, analyzer: BatchAnalyzerEngine) -> dict[str, dict[str, float]]:
    """Text columns that hold PII, each with the share of sampled values per entity found."""
    sample = frame.sample(min(SAMPLE_ROWS, len(frame)), random_state=SAMPLE_SEED)
    found = {}
    for column in sample.columns:
        if not pd.api.types.is_string_dtype(sample[column]):
            continue
        values = [str(value) for value in sample[column].dropna()]
        if not values:
            continue
        results = analyzer.analyze_iterator(
            values, language="en", entities=list(ENTITIES), score_threshold=SCORE_THRESHOLD
        )
        per_entity: Counter[str] = Counter()
        with_any = 0
        for value_results in results:
            entities = {result.entity_type for result in value_results}
            per_entity.update(entities)
            with_any += bool(entities)
        if with_any / len(values) >= COLUMN_THRESHOLD:
            found[column] = {e: round(n / len(values), 2) for e, n in per_entity.most_common()}
    return found


def newest_file(dataset: Path) -> Path | None:
    """The latest delivery of a landing dataset (files are named by day, zone folders aside)."""
    files = sorted(dataset.rglob("*.parquet"), key=lambda path: (path.stem, str(path)))
    return files[-1] if files else None


def data_problems(
    landing: Path, contracts: Mapping[str, Mapping[str, Property]], analyzer: BatchAnalyzerEngine
) -> list[str]:
    """PII columns in the landing datasets that their contract doesn't mark restricted."""
    problems = []
    for dataset in sorted(path for path in landing.iterdir() if path.is_dir()):
        path = newest_file(dataset)
        if path is None:
            continue
        table = f"{LANDING_SCHEMA}.{dataset.name}"
        columns = contracts.get(table)
        found = detect(pd.read_parquet(path), analyzer)
        log.info("%s (%s): PII in %s", table, path, sorted(found) or "no column")
        for column, entities in found.items():
            if columns is None:
                problems.append(f"{table}.{column}: holds {entities}, and {table} has no contract")
                continue
            prop = columns.get(column)
            if prop is None or prop.classification != PII_CLASSIFICATION:
                state = "missing from" if prop is None else f"{prop.classification!r} in"
                problems.append(f"{table}.{column}: holds {entities}, but is {state} the contract")
    return problems


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--landing", type=Path, default=Path("landing"), help="landing root")
    parser.add_argument("--contracts", type=Path, default=Path("contracts"), help="ODCS folder")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    # Presidio logs every recognizer it loads, and warns about each one for another language.
    logging.getLogger("presidio-analyzer").setLevel(logging.ERROR)
    contracts = load_contracts(args.contracts)
    problems = contract_problems(contracts) + data_problems(
        args.landing, contracts, build_analyzer()
    )
    for problem in problems:
        log.error("FAIL %s", problem)
    log.info("PII scan: %s", f"{len(problems)} problem(s)" if problems else "pass")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
