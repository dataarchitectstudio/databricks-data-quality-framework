"""Checks the rules file before it is deployed. Needs no Spark and no workspace."""
import json
from pathlib import Path

RULES_FILE = Path(__file__).resolve().parents[1] / "conf" / "dq_rules.json"

REQUIRED_KEYS = {
    "condition": {"condition"},
    "unique": {"column"},
    "exists_in": {"column", "reference_table"},
    "min_rows": {"min_rows"},
    "freshness": {"column", "max_age_hours"},
}
DATASET_RULE_TYPES = {"min_rows", "freshness"}


def all_table_rules():
    config = json.loads(RULES_FILE.read_text())
    return [settings for layers in config.values() for settings in layers.values()]


def test_every_rule_is_complete():
    for settings in all_table_rules():
        for rule in settings["rules"]:
            assert rule["type"] in REQUIRED_KEYS, rule
            assert rule["action"] in {"warn", "quarantine", "fail"}, rule
            assert REQUIRED_KEYS[rule["type"]] <= rule.keys(), rule


def test_rule_names_are_unique():
    for settings in all_table_rules():
        names = [rule["name"] for rule in settings["rules"]]
        assert len(names) == len(set(names))


def test_dataset_rules_do_not_quarantine_rows():
    for settings in all_table_rules():
        for rule in settings["rules"]:
            if rule["type"] in DATASET_RULE_TYPES:
                assert rule["action"] != "quarantine", rule


def test_invalid_percent_is_a_percentage():
    for settings in all_table_rules():
        assert 0 <= settings["max_invalid_percent"] <= 100
