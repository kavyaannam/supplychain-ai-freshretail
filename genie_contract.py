"""The only analytical objects and query templates available to the retail application."""
from dataclasses import dataclass

SCHEMA = "workspace.freshretail_genie"
GOLD = "workspace.freshretail_v2"
CITY = SCHEMA + ".gold_city_day"
SKU = SCHEMA + ".gold_features"
SCORE = SCHEMA + ".forecast_scorecard"
HEALTH = SCHEMA + ".pipeline_health"

DIMENSIONS = {
    "business_date": "Local business date. One date belongs to exactly one split.",
    "city_id": "Anonymized city number. Zero is a valid city.",
    "split": "train covers March 28 through June 25, 2024. eval covers June 26 through July 2. live is later.",
}
COLUMNS = {
    CITY: {**DIMENSIONS,
        "daytime_hours": "Number of observed store-product hours from 06:00 through 21:59.",
        "daytime_stockouts": "Daytime store-product hours with the binary out-of-stock flag set.",
        "observed_hours": "Total store-product hours across the full day, including overnight.",
        "stockout_hours": "Full-day store-product hours flagged out of stock.",
        "normalized_sales": "Sum of normalized observed sales across 24 hours. No monetary units."},
    SKU: {**DIMENSIONS,
        "store_id": "Anonymized store number. A store can carry several SKUs.",
        "product_id": "Anonymized SKU. A product can appear in several stores.",
        "observed_sales": "Normalized daily recorded sales. Availability can constrain observed sales.",
        "out_hours": "Daytime hours out of stock, inclusive range zero to sixteen.",
        "sales_lag_1": "Normalized sales exactly one calendar day earlier, null if missing.",
        "sales_lag_7": "Seasonal prediction from the same weekday one week earlier.",
        "prior_sales_avg_7": "Mean sales over available preceding seven days, excluding today.",
        "prior_sales_avg_28": "Mean sales over available preceding 28 days, excluding today.",
        "samples_7": "Observed days in the preceding week. Require seven for forecast comparisons.",
        "samples_28": "Observed days in the prior 28 calendar days.",
        "prior_out_avg_28": "Mean daytime stockout hours in the preceding 28 days.",
        "prior_out_sd_28": "Sample standard deviation of preceding 28 days of daytime stockout hours.",
        "seasonal_abs_error": "Absolute difference between observed sales and the seven-day lag.",
        "stockout_spike": "True for an unusually long daytime stockout. Null means fewer than 21 prior observations."},
    SCORE: {"split": DIMENSIONS["split"],
        "scored": "Rows with a seven-day lag available for the seasonal prediction.",
        "seasonal_mae": "Mean absolute error of the same weekday last week, in normalized units.",
        "rolling_mae": "Mean absolute error of the previous seven-day average on complete windows.",
        "seasonal_wape": "Seasonal sum of absolute errors divided by summed actuals on scored days. Fraction, not percent."},
    HEALTH: {"status": "Latest ETL event. Only SUCCESS and NO_CHANGE permit answers.",
        "batch_id": "Committed revision for a completed run. Zero denotes the historical release.",
        "daily_rows": "Reconciled number of daily store-product records.",
        "rejected": "Rejected input count. No input on a no-change check counts as zero.",
        "last_business_date": "Most recent observation. Historical data can remain unchanged.",
        "fresh": "True when the latest event is within the eight-day processing threshold.",
        "event_time": "UTC event time used to detect an intervening run."}
}
DESCRIPTIONS = {
    CITY: "City by date. Use additive 24-hour and daytime exposures for weighted network and city KPIs.",
    SKU: "One store, SKU and date. Use for product or store analysis and stockout spike investigations.",
    SCORE: "One summary per split for one-day-ahead sales predictions. Use eval for model comparison.",
    HEALTH: "Latest ETL state for the application. Excludes raw failures, file paths and user identifiers."
}
SYNONYMS = {"product_id":["SKU","item number"],"store_id":["shop number"],
            "stockout_spike":["stockout anomaly"],"normalized_sales":["observed volume"],
            "daytime_stockouts":["daytime out-of-stock hours"],"seasonal_wape":["weighted absolute percentage error"]}
RATE = "round(100.0*sum(daytime_stockouts)/nullif(sum(daytime_hours),0),2)"
FULL = "round(100.0*sum(stockout_hours)/nullif(sum(observed_hours),0),2)"
SPIKES = "sum(case when stockout_spike then 1 else 0 end)"
ASSETS = {
    "city": ("What was the weighted daytime stockout percentage in City 3 across all dates?",
        f"SELECT {RATE} AS stockout_pct FROM {CITY} WHERE city_id=CAST(:city_id AS BIGINT)",
        "city_id", "3", "Anonymized city ID"),
    "sku": ("How many daytime stockout hours did SKU 4 have across all dates?",
        f"SELECT sum(out_hours) AS hours_out FROM {SKU} WHERE product_id=CAST(:product_id AS BIGINT)",
        "product_id", "4", "Anonymized product ID"),
    "scores": ("Compare seasonal and trailing seven-day MAE on the evaluation split.",
        f"SELECT round(seasonal_mae,4) AS seasonal, round(rolling_mae,4) AS rolling FROM {SCORE} WHERE split=:split",
        "split", "eval", "Choose train, eval or live"),
    "spikes": ("How many stockout spikes were recorded on July 2, 2024?",
        f"SELECT {SPIKES} AS flags FROM {SKU} WHERE business_date=CAST(:day AS DATE)",
        "day", "2024-07-02", "Business date in YYYY-MM-DD format"),
}


@dataclass(frozen=True)
class Case:
    question: str
    sql: str
    columns: tuple
    source: str


def case(question, source, fields, columns, suffix=""):
    return Case(question, f"SELECT {fields} FROM {source} {suffix}".strip(), tuple(columns.split()), source)


# Fixed, independently executable reference queries. Keep prompt order stable for benchmark IDs.
CASES = [
    case("How many full-day hours were observed across the network?",CITY,"sum(observed_hours)","hours"),
    case("How many daytime hours were observed across the network?",CITY,"sum(daytime_hours)","hours"),
    case("How many daytime hours were out of stock in total?",CITY,"sum(daytime_stockouts)","hours_out"),
    case("How many stockout hours were there including overnight?",CITY,"sum(stockout_hours)","hours_out"),
    case("What was the network daytime stockout percentage to two decimals?",CITY,RATE,"pct"),
    case("What was the network 24-hour stockout percentage to two decimals?",CITY,FULL,"pct"),
    case("How many distinct cities are represented?",CITY,"count(distinct city_id)","cities"),
    case("How many distinct business dates are represented?",CITY,"count(distinct business_date)","days"),
    case("What were the first and last business dates?",CITY,"min(business_date),max(business_date)","start end"),
    case("What were total normalized sales rounded to two decimals?",CITY,"round(sum(normalized_sales),2)","sales"),
    case("Show evaluation daytime stockout hours as one number.",CITY,"sum(daytime_stockouts)","hours_out","WHERE split='eval'"),
    case("Show training daytime stockout hours as one number.",CITY,"sum(daytime_stockouts)","hours_out","WHERE split='train'"),
    case("Which three cities lost the most daytime hours? Return city ID and hours in descending order.",CITY,
         "city_id,sum(daytime_stockouts)","city hours_out","GROUP BY city_id ORDER BY 2 DESC,1 LIMIT 3"),
    case("Which three cities have the highest weighted daytime stockout percentage? Return city ID and percent to two decimals.",CITY,
         "city_id,"+RATE,"city pct","GROUP BY city_id ORDER BY 2 DESC,1 LIMIT 3"),
    case("How many daytime stockout hours were in City 0?",CITY,"sum(daytime_stockouts)","hours_out","WHERE city_id=0"),
    case("What was City 12's daytime stockout percentage to two decimals?",CITY,RATE,"pct","WHERE city_id=12"),
    case("Show each evaluation date and its total daytime stockout hours in date order.",CITY,
         "business_date,sum(daytime_stockouts)","date hours_out","WHERE split='eval' GROUP BY business_date ORDER BY 1"),
    case("How many store-product-days were recorded?",SKU,"count(*)","days"),
    case("How many distinct stores are represented?",SKU,"count(distinct store_id)","stores"),
    case("How many distinct SKUs are represented?",SKU,"count(distinct product_id)","skus"),
    case("How many store-product-days had a stockout spike?",SKU,SPIKES,"flags"),
    case("How many observations had sufficient history for spike detection?",SKU,"count(stockout_spike)","eligible"),
    case("How many observations lacked sufficient history for spike detection?",SKU,
         "count(*)-count(stockout_spike)","unscored"),
    case("How many stockout spikes occurred during evaluation?",SKU,SPIKES,"flags","WHERE split='eval'"),
    case("Which five SKUs had the most evaluation spikes? Return SKU and count, highest first, then SKU ascending.",SKU,
         "product_id,"+SPIKES,"sku flags","WHERE split='eval' GROUP BY product_id ORDER BY 2 DESC,1 LIMIT 5"),
    case("How many store-product-days were out of stock all 16 daytime hours?",SKU,"count(*)","days","WHERE out_hours=16"),
    case("How many store-product-days had zero daytime stockout hours?",SKU,"count(*)","days","WHERE out_hours=0"),
    case("How many evaluation observations have all seven preceding sales days?",SKU,"count(*)","complete","WHERE split='eval' AND samples_7=7"),
    case("How many seasonal forecasts were scored during evaluation?",SCORE,"scored","scored","WHERE split='eval'"),
    case("What was seasonal MAE during evaluation to four decimals?",SCORE,"round(seasonal_mae,4)","mae","WHERE split='eval'"),
    case("What was the trailing seven-day MAE during evaluation to four decimals?",SCORE,"round(rolling_mae,4)","mae","WHERE split='eval'"),
    case("What was evaluation seasonal WAPE as a percentage to two decimals?",SCORE,"round(100*seasonal_wape,2)","pct","WHERE split='eval'"),
]
