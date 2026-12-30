"""Run the same history and feature SQL locally with DuckDB date syntax."""
from datetime import date
import pytest

from cloud.deploy_operations import notebook, validate_release
from cloud.retail_sql import features_sql, history_sql, merge_sql


@pytest.fixture
def db():
    duckdb=pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        yield con


def test_packaged_job():
    source=notebook()
    assert b"# INJECT_RETAIL_SQL" not in source
    assert b"def merge_sql" in source
    assert b"freshretail_v2" in source


def test_schedule_requires_current_qa_and_reconciled_replay():
    base=dict(batch=0,status="SUCCESS",version="old",matched_groups=1746,daily_rows=4850000,
              rejected=0,observed_hours=116400000,spikes=256308,daytime_stockouts=15325567,dates=97)
    replay=dict(base,status="NO_CHANGE",version="new")
    state=dict(host="workspace",version="new",checks=[base,replay])
    probe=dict(host="workspace",version="new",quality="PASS",correction="PASS",insert="PASS",
               scd="PASS",replay="PASS",alert_recovery="PASS",interruption="PASS",digest_guard="PASS")
    validate_release(state,"new",probe)
    for invalid in [dict(probe,version="old"),dict(probe,host="other"),dict(probe,correction="FAIL"),
                    dict(probe,interruption="FAIL"),dict(probe,digest_guard=None)]:
        with pytest.raises(ValueError):
            validate_release(state,"new",invalid)
    for invalid in [dict(replay,dates=96),dict(replay,version="old"),dict(replay,status="FAILED")]:
        with pytest.raises(ValueError):
            validate_release(dict(state,checks=[base,invalid]),"new",probe)


def test_history_backdated_change_and_return(db):
    db.execute("""CREATE TABLE daily AS SELECT * FROM (VALUES
        (1,10,DATE '2024-04-01'),(1,10,DATE '2024-04-02'),(1,10,DATE '2024-04-04'),
        (2,99,DATE '2024-04-03')) d(store_id,city_id,business_date)""")
    query=history_sql("daily","store_id",["city_id"])
    assert len(db.execute(query).fetchall())==2
    db.execute("INSERT INTO daily VALUES (1,20,DATE '2024-04-03')")
    rows=db.execute(query+" WHERE store_id=1 ORDER BY valid_from").fetchall()
    assert rows==[(1,10,date(2024,4,1),date(2024,4,3),False),
                  (1,20,date(2024,4,3),date(2024,4,4),False),
                  (1,10,date(2024,4,4),None,True)]


def feature_query():
    return features_sql("daily").replace("date_diff(DAY,", "date_diff('day',")


def test_past_only_features_cold_start_and_spikes(db):
    db.execute("""CREATE TABLE daily AS SELECT 1 store_id,2 product_id,
        DATE '2024-01-01'+i::INT AS business_date, 3 city_id,'train' AS split,
        CASE WHEN i=28 THEN 999 ELSE i END AS sale_amount,
        CASE WHEN i=28 THEN 6 ELSE 0 END AS stock_hour6_22_cnt FROM range(30) t(i)""")
    db.execute("CREATE VIEW features AS "+feature_query())
    assert db.execute("SELECT prior_sales_avg_7,stockout_spike FROM features ORDER BY business_date LIMIT 1").fetchone()==(None,None)
    assert db.execute("""SELECT sales_lag_1,sales_lag_7,prior_sales_avg_7,prior_sales_avg_28,
        stockout_spike,seasonal_abs_error FROM features WHERE business_date='2024-01-29'""").fetchone()==(27,21,24,13.5,True,978)
    db.execute("DELETE FROM daily WHERE business_date='2024-01-22'")
    assert db.execute("""SELECT sales_lag_7,samples_7,samples_28 FROM features
        WHERE business_date='2024-01-29'""").fetchone()==(None,6,27)


def test_replay_and_stale_revision(db):
    db.execute("""CREATE TABLE facts AS SELECT 1 store_id,2 product_id,
        DATE '2024-01-01' business_date, 5 qty, 1 revision""")
    db.execute("CREATE TABLE incoming AS SELECT * FROM facts WHERE FALSE")
    db.execute("INSERT INTO incoming VALUES (1,2,'2024-01-01',7,2),(2,2,'2024-01-01',10,2)")
    # Only dialect difference is the shorthand for by-name update / insert.
    statement=merge_sql("facts","incoming").replace("UPDATE SET *","UPDATE BY NAME").replace("INSERT *","INSERT BY NAME")
    db.execute(statement)
    db.execute(statement)
    db.execute("UPDATE incoming SET revision=1,qty=999")
    db.execute(statement)
    assert db.execute("SELECT qty FROM facts ORDER BY store_id").fetchall()==[(7,),(10,)]
