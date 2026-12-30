"""Shared SQL for the Databricks job and offline contract tests. Identifiers are internal."""

KEYS = ("store_id", "product_id", "business_date")
HIERARCHIES = {
    "store_id": ["city_id"],
    "product_id": ["management_group_id", "first_category_id", "second_category_id", "third_category_id"],
}


def merge_sql(target, source, keys=KEYS):
    match = " AND ".join(f"t.{k}=s.{k}" for k in keys)
    return f"""MERGE INTO {target} t USING {source} s ON {match}
        WHEN MATCHED AND s.revision > t.revision THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""


def history_sql(source, key, attrs):
    fields = ", ".join(attrs)
    changed = " OR ".join(
        f"{a} <> lag({a}) OVER (PARTITION BY {key} ORDER BY business_date)" for a in attrs)
    return f"""WITH snapshots AS (
        SELECT DISTINCT {key}, business_date, {fields} FROM {source}
    ), flags AS (
        SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY business_date)=1
            OR {changed} AS is_change FROM snapshots
    ), spans AS (
        SELECT {key}, {fields}, business_date AS valid_from,
            lead(business_date) OVER (PARTITION BY {key} ORDER BY business_date) AS valid_to
        FROM flags WHERE is_change
    ) SELECT *, valid_to IS NULL AS is_current FROM spans"""


def features_sql(source):
    # Numeric day ranges ensure that missing calendar dates never shift lag values.
    return f"""WITH daily AS (
        SELECT store_id, product_id, business_date, city_id, split,
            date_diff(DAY, DATE '2020-01-01', business_date) AS day_num,
            cast(sale_amount AS DECIMAL(14,6)) AS observed_sales,
            stock_hour6_22_cnt AS out_hours
        FROM {source}
    ), history AS (
        SELECT *,
            max(observed_sales) OVER prev AS sales_lag_1,
            max(observed_sales) OVER weekly AS sales_lag_7,
            avg(observed_sales) OVER short_hist AS prior_sales_avg_7,
            avg(observed_sales) OVER long_hist AS prior_sales_avg_28,
            count(*) OVER short_hist AS samples_7,
            count(*) OVER long_hist AS samples_28,
            avg(out_hours) OVER long_hist AS prior_out_avg_28,
            stddev_samp(out_hours) OVER long_hist AS prior_out_sd_28
        FROM daily WINDOW
            prev AS (PARTITION BY store_id,product_id ORDER BY day_num RANGE BETWEEN 1 PRECEDING AND 1 PRECEDING),
            weekly AS (PARTITION BY store_id,product_id ORDER BY day_num RANGE BETWEEN 7 PRECEDING AND 7 PRECEDING),
            short_hist AS (PARTITION BY store_id,product_id ORDER BY day_num RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING),
            long_hist AS (PARTITION BY store_id,product_id ORDER BY day_num RANGE BETWEEN 28 PRECEDING AND 1 PRECEDING)
    ) SELECT *, abs(observed_sales-sales_lag_7) AS seasonal_abs_error,
        CASE WHEN samples_28 >= 21 THEN
            out_hours >= prior_out_avg_28 + greatest(4.0, 2.0*prior_out_sd_28)
        END AS stockout_spike
    FROM history"""


def city_sql(source):
    return f"""SELECT split,business_date,city_id,count(*)*24 AS observed_hours,
        sum(cast(sale_amount AS DECIMAL(14,6))) AS normalized_sales,
        sum(aggregate(hours_stock_status,0L,(a,x)->a+x)) AS stockout_hours,
        count(*)*16 AS daytime_hours, sum(stock_hour6_22_cnt) AS daytime_stockouts
        FROM {source} GROUP BY split,business_date,city_id"""


QUALITY_RULE = """CASE
    WHEN store_id IS NULL OR product_id IS NULL OR business_date IS NULL OR city_id IS NULL
        OR management_group_id IS NULL OR first_category_id IS NULL OR second_category_id IS NULL
        OR third_category_id IS NULL THEN 'key_or_dimension'
    WHEN split IS NULL OR split NOT IN ('train','eval','live') OR
        NOT ((split='train' AND business_date BETWEEN DATE '2024-03-28' AND DATE '2024-06-25')
          OR (split='eval' AND business_date BETWEEN DATE '2024-06-26' AND DATE '2024-07-02')
          OR (split='live' AND business_date>DATE '2024-07-02')) THEN 'split_date'
    WHEN hours_sale IS NULL OR hours_stock_status IS NULL
        OR size(hours_sale)<>24 OR size(hours_stock_status)<>24 THEN 'array_length'
    WHEN sale_amount IS NULL OR isnan(sale_amount) OR sale_amount<0 OR sale_amount>=1e8
        OR exists(hours_sale,x -> x IS NULL OR isnan(x) OR x<0 OR x>=1e8) THEN 'sales_range'
    WHEN abs(aggregate(hours_sale,cast(0 AS DOUBLE),(a,x)->a+x)-sale_amount)>0.000001 THEN 'sales_sum'
    WHEN exists(hours_stock_status,x -> x IS NULL OR x NOT IN (0,1)) THEN 'status'
    WHEN stock_hour6_22_cnt IS NULL OR aggregate(slice(hours_stock_status,7,16),0L,(a,x)->a+x)
         <>stock_hour6_22_cnt THEN 'daytime_count'
    ELSE NULL END"""
