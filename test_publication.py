"""Offline controls for private v2 distribution and incremental intake."""
from decimal import Decimal

import pytest

from cloud.genie import fresh_config
from cloud.load_fresh import checked_rows, publish_needed
from cloud.stage_revision import prepare


def test_genie_uses_only_the_city_mart():
    for use_v2,version in [(False,"v1"),(True,"v2")]:
        sources=fresh_config(use_v2)["data_sources"]["tables"]
        assert [s["identifier"] for s in sources]==[f"workspace.freshretail_{version}.gold_city_day"]


def test_snapshot_controls():
    row=["eval","2024-06-26","1","24","0.056123","9","16","1"]
    assert checked_rows([row])[0][4]==Decimal("0.056123")
    for invalid in [[],[row,row],[row[:4]+["NaN"]+row[5:]],
                    [row[:5]+["10","16","1"]],[row[:6]+["17","1"]]]:
        with pytest.raises(ValueError):
            checked_rows(invalid)


def test_snowflake_replay_and_revision_order():
    assert publish_needed(None,0,"a")
    assert publish_needed((0,"a"),1,"b")
    assert not publish_needed((1,"b"),1,"b")
    with pytest.raises(ValueError):
        publish_needed((1,"b"),1,"c")
    with pytest.raises(ValueError):
        publish_needed((1,"b"),0,"a")


def test_revision_split_and_rejections(tmp_path):
    duckdb=pytest.importorskip("duckdb")
    raw=tmp_path/"raw.parquet"
    target=tmp_path/"batch.parquet"
    with duckdb.connect() as db:
        db.sql("""SELECT 1 AS store_id,2 AS product_id,d AS dt, 24.0 AS sale_amount,
            repeat([1.0],24) AS hours_sale,repeat([0],24) AS hours_stock_status
            FROM (VALUES ('2024-06-25'),('2024-06-26'),('2024-07-02'),('2024-07-03')) AS dates(d)
            """).write_parquet(str(raw))
        assert prepare(raw,target,raw)==4
        assert db.read_parquet(str(target)).order("dt").project("split").fetchall()==[
            ("train",),("eval",),("eval",),("live",)]
        bad=tmp_path/"bad.parquet"
        original=db.read_parquet(str(raw))
        original.union(original).write_parquet(str(bad))
        with pytest.raises(ValueError,match="duplicate"):
            prepare(bad,tmp_path/"dup.parquet",raw)
        with pytest.raises(ValueError,match="columns"):
            prepare(target,tmp_path/"drift.parquet",raw)
