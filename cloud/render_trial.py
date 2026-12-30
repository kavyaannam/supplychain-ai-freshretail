"""Render a bounded Snowflake worksheet using the verified Databricks job result."""
from pathlib import Path
import json


def render(report):
    rows = report["gold_rows"]
    if (len(rows) != 4 or any(len(row) != 7 or any(type(x) is not int or x < 0 for x in row)
                             for row in rows) or len({tuple(row[:4]) for row in rows}) != 4
            or [sum(col) for col in zip(*rows)][4:] != [470,28,442]):
        raise ValueError("Invalid fixture export")
    values = ",\n    ".join("(" + ",".join(map(str,row)) + ")" for row in rows)
    template = Path(__file__).with_name("snowflake_trial.sql").read_text(encoding="utf8")
    return template.replace("{{DELTA_GOLD_ROWS}}", values)


if __name__ == "__main__":
    report = json.loads(Path("data/databricks_etl.json").read_text())
    Path("data/trial_load.sql").write_text(render(report), encoding="utf8")
