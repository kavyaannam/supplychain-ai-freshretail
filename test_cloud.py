"""Offline checks for the two synthetic cloud smoke tests."""
import ast
import csv
from pathlib import Path
import re

import pytest

from cloud.submit_fixture import submit


def test_only_synthetic_inputs():
    source = Path("cloud/free_edition.py").read_text(encoding="utf8")
    compile(source, "free_edition.py", "exec")
    tree = ast.parse(source)
    rows = next(ast.literal_eval(node.value) for node in tree.body if isinstance(node, ast.Assign)
                and getattr(node.targets[0], "id", None) == "fixture")
    with open("fixtures/demo.csv", newline="") as handle:
        records = list(csv.reader(handle))[1:]
    assert rows == [",".join(row) for row in records]
    assert "train.csv" not in source and "cohort" not in source


def test_snowflake_trial_input():
    from cloud.render_trial import render
    sql = render({"gold_rows":[[3,1,101,21,100,5,95],[3,1,102,22,120,2,118],
                               [4,1,101,21,160,20,140],[4,1,102,22,90,1,89]]})
    rows = [tuple(map(int, match.split(","))) for match in re.findall(r"\((\d+(?:,\d+){6})\)", sql)]
    with open("fixtures/demo.csv", newline="") as handle:
        records = list(csv.reader(handle))[1:]
    valid = {tuple(int(r[i]) for i in (0,1,3,5,6,8,10)) for r in records if int(r[6]) >= 0}
    assert len(rows) == len(valid) and set(rows) == valid
    assert tuple(map(sum,zip(*rows)))[4:] == (470,28,442)


def test_no_untrusted_oauth_hosts():
    for host in ("http://a.cloud.databricks.com","https://a.cloud.databricks.com.example.org",
                 "https://a.cloud.databricks.com/signin","https://test.example.org"):
        with pytest.raises(ValueError):
            submit(host)


@pytest.mark.parametrize("ops",[False,True])
def test_native_dashboard_definition(ops):
    import json
    from cloud.native_dashboard import build
    doc = build(operations=ops)
    suffix = "_operations" if ops else ""
    assert doc == json.loads(Path(f"cloud/freshretail{suffix}.lvdash.json").read_text(encoding="utf8"))
    assert len(doc["pages"]) == (3 if ops else 2)
    datasets = {ds["name"] for ds in doc["datasets"]}
    assert datasets == {"cities", "products"} | ({"runs","forecast","spikes"} if ops else set())
    if ops:
        assert all("freshretail_v2." in "".join(ds["queryLines"]) for ds in doc["datasets"])
    for page in doc["pages"]:
        used = set()
        for item in page["layout"]:
            pos = item["position"]
            cells = {(x, y) for x in range(pos["x"], pos["x"]+pos["width"])
                     for y in range(pos["y"], pos["y"]+pos["height"])}
            assert cells and not used.intersection(cells)
            assert all(0 <= x < 12 and y >= 0 for x,y in cells)
            used.update(cells)
            for binding in item["widget"].get("queries", []):
                assert binding["query"]["datasetName"] in datasets
