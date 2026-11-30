"""The rules file: valid, and the checks that keep it valid."""

import pytest

from gridprice.rules import load_rules, parse_rules


def rule(name: str = "ok", condition: str = "x > 0") -> dict[str, str]:
    return {"name": name, "description": "A rule.", "condition": condition}


def test_readings_rules_load_in_file_order() -> None:
    names = [r.name for r in load_rules("readings")]
    assert names == [
        "meter_known",
        "consumption_present",
        "consumption_not_negative",
        "consumption_not_spike",
    ]


def test_prices_rules_load_in_file_order() -> None:
    names = [r.name for r in load_rules("prices")]
    assert names == [
        "zone_known",
        "price_present",
        "price_plausible",
        "resolution_known",
        "mtu_in_delivery_day",
        "day_complete",
    ]


def test_multiline_condition_is_stripped() -> None:
    spike = next(r for r in load_rules("readings") if r.name == "consumption_not_spike")
    assert spike.condition.endswith("15 * _meter_mean_kwh")
    assert "\n" not in spike.condition


def test_unknown_dataset_raises() -> None:
    with pytest.raises(KeyError, match="no rules for 'nope'"):
        load_rules("nope")


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"d": []}, "non-empty list"),
        ({"d": [{"name": "a", "condition": "x"}]}, "name, description and condition"),
        ({"d": [rule(name="Not-Snake")]}, "not snake_case"),
        ({"d": [rule(condition="  ")]}, "empty condition"),
        ({"d": [rule(), rule()]}, "duplicate rule names"),
    ],
)
def test_invalid_documents_are_refused(document: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_rules(document)  # type: ignore[arg-type]
