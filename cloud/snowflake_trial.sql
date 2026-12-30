-- Render first with render_trial.py. Only for the small synthetic trial.
CREATE DATABASE IF NOT EXISTS SUPPLY_FIXTURE_DEV;
CREATE SCHEMA IF NOT EXISTS SUPPLY_FIXTURE_DEV.MART;
CREATE TABLE IF NOT EXISTS SUPPLY_FIXTURE_DEV.MART.WEEKLY (
    WEEK_ID INTEGER, AGENCY INTEGER, ROUTE INTEGER, PRODUCT INTEGER,
    SOLD INTEGER, RETURNED INTEGER, DEMAND INTEGER
);
MERGE INTO SUPPLY_FIXTURE_DEV.MART.WEEKLY t
USING (SELECT * FROM VALUES
    {{DELTA_GOLD_ROWS}}
) s (week_id,agency,route,product,sold,returned,demand)
ON t.week_id=s.week_id AND t.agency=s.agency AND t.route=s.route AND t.product=s.product
WHEN MATCHED AND (t.sold<>s.sold OR t.returned<>s.returned OR t.demand<>s.demand)
    THEN UPDATE SET sold=s.sold,returned=s.returned,demand=s.demand
WHEN NOT MATCHED THEN INSERT (week_id,agency,route,product,sold,returned,demand)
    VALUES(s.week_id,s.agency,s.route,s.product,s.sold,s.returned,s.demand);
CREATE SECURE VIEW IF NOT EXISTS SUPPLY_FIXTURE_DEV.MART.GOLD AS
    SELECT week_id, agency, route, product, sold, returned, demand
    FROM SUPPLY_FIXTURE_DEV.MART.WEEKLY;
SELECT COUNT(*) AS row_count, SUM(sold) AS sold, SUM(returned) AS returned, SUM(demand) AS demand,
    IFF(COUNT(*)=4 AND SUM(sold)=470 AND SUM(returned)=28 AND SUM(demand)=442,
        'PASS', 'FAIL') AS reconciliation
FROM SUPPLY_FIXTURE_DEV.MART.GOLD;
