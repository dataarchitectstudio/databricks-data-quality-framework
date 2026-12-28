"""
Data quality engine.

run_quality_checks() does five things, in this order:
  1. Read the rules for a table from conf/dq_rules.json
  2. Check every rule
  3. Split the data into valid rows and invalid rows
  4. Save one line per rule into the audit table
  5. Stop the pipeline if a "fail" rule is broken or too many rows are invalid
"""
import json
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

RULES_FILE = Path(__file__).resolve().parents[2] / "conf" / "dq_rules.json"

# These rule types judge the whole dataset. All other types judge single rows.
DATASET_RULE_TYPES = ("min_rows", "freshness")

AUDIT_COLUMNS = (
    "run_id string, table_name string, layer string, rule_name string, "
    "action string, total_rows long, failed_rows long, check_status string"
)


class DataQualityError(Exception):
    """Raised when the data is so bad that the pipeline must stop."""


def load_table_rules(table_name, layer):
    with open(RULES_FILE) as rules_file:
        all_rules = json.load(rules_file)
    return all_rules[table_name][layer]


def add_rule_flag(spark, input_df, rule, target_schema):
    """Add a True/False column named after the rule. True means the row passed."""
    rule_name = rule["name"]

    if rule["type"] == "condition":
        # A NULL answer (for example NULL > 0) counts as a failure
        passed = F.coalesce(F.expr(rule["condition"]), F.lit(False))
        return input_df.withColumn(rule_name, passed)

    if rule["type"] == "unique":
        same_key = Window.partitionBy(rule["column"])
        return input_df.withColumn(rule_name, F.count(F.lit(1)).over(same_key) == 1)

    if rule["type"] == "exists_in":
        key_column = rule["column"]
        reference_df = (spark.table(f"{target_schema}.{rule['reference_table']}")
                        .select(key_column)
                        .distinct()
                        .withColumn(rule_name, F.lit(True)))
        return (input_df.join(reference_df, on=key_column, how="left")
                .fillna(False, subset=[rule_name]))

    raise ValueError(f"Unknown rule type: {rule['type']}")


def check_dataset_rule(input_df, rule, total_rows):
    """Return 0 if the whole dataset passes the rule, otherwise 1."""
    if rule["type"] == "min_rows":
        return 0 if total_rows >= rule["min_rows"] else 1

    # freshness: is there at least one recent record?
    is_recent = f"{rule['column']} >= current_timestamp() - INTERVAL {rule['max_age_hours']} HOURS"
    return 0 if input_df.filter(is_recent).count() > 0 else 1


def split_valid_invalid(flagged_df, quarantine_rules, source_columns):
    """A row is valid only if it passed every quarantine rule."""
    is_valid = F.lit(True)
    failed_rule_names = []
    for rule_name in quarantine_rules:
        is_valid = is_valid & F.col(rule_name)
        failed_rule_names.append(F.when(~F.col(rule_name), F.lit(rule_name)))

    valid_df = flagged_df.filter(is_valid).select(source_columns)
    invalid_df = (flagged_df.filter(~is_valid)
                  .withColumn("failed_rules", F.concat_ws(", ", *failed_rule_names))
                  .select(source_columns + ["failed_rules"]))
    return valid_df, invalid_df


def write_audit_log(spark, audit_rows, target_schema):
    audit_df = (spark.createDataFrame(audit_rows, AUDIT_COLUMNS)
                .withColumn("checked_at", F.current_timestamp()))
    audit_df.write.mode("append").saveAsTable(f"{target_schema}.dq_results_audit")


def run_quality_checks(spark, input_df, table_name, layer, run_id, target_schema):
    """Check the data and return two DataFrames: valid rows and invalid rows."""
    table_rules = load_table_rules(table_name, layer)
    source_columns = input_df.columns
    total_rows = input_df.count()

    flagged_df = input_df
    audit_rows = []
    quarantine_rules = []
    stop_reasons = []

    for rule in table_rules["rules"]:
        rule_name = rule["name"]
        action = rule["action"]

        if rule["type"] in DATASET_RULE_TYPES:
            failed_rows = check_dataset_rule(input_df, rule, total_rows)
        else:
            flagged_df = add_rule_flag(spark, flagged_df, rule, target_schema)
            failed_rows = flagged_df.filter(~F.col(rule_name)).count()
            if action == "quarantine":
                quarantine_rules.append(rule_name)

        check_status = "PASSED" if failed_rows == 0 else "FAILED"
        audit_rows.append((run_id, table_name, layer, rule_name, action,
                           total_rows, failed_rows, check_status))

        if check_status == "FAILED" and action == "fail":
            stop_reasons.append(rule_name)

    valid_df, invalid_df = split_valid_invalid(flagged_df, quarantine_rules, source_columns)

    # Circuit breaker: too many invalid rows means something is wrong upstream
    invalid_rows = invalid_df.count()
    if total_rows > 0 and invalid_rows * 100 / total_rows > table_rules["max_invalid_percent"]:
        audit_rows.append((run_id, table_name, layer, "max_invalid_percent", "fail",
                           total_rows, invalid_rows, "FAILED"))
        stop_reasons.append("max_invalid_percent")

    # Save the results first, so that a stopped run is still recorded
    write_audit_log(spark, audit_rows, target_schema)

    if stop_reasons:
        raise DataQualityError("Pipeline stopped by: " + ", ".join(stop_reasons))

    return valid_df, invalid_df
