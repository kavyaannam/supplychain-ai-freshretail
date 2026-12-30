"""Out-of-sample live Genie checks. Never add these prompts or targets to the agent definition."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from cloud.retail_agent import REPORT, connect
from genie_contract import CITY, SKU, Case
from genie_service import Live, check_pipeline, check_quality, evidence_equal, permitted_result
from genie_eval import summarize


def trial(title, question, columns, sql, source=CITY):
    return title, Case(question,sql.replace("@source",source),tuple(columns.split()),source)


TRIALS = [
    trial("Week-over-week deterioration",
          "Which three cities had the largest increase in weighted daytime stockout rate from June 19–25 to June 26–July 2, 2024? Return only city ID and percentage-point increase rounded to two decimals, ranked by unrounded change descending.",
          "city change_pp", """WITH rates AS (
 SELECT city_id, business_date >= DATE '2024-06-26' AS recent,
        100.0*sum(daytime_stockouts)/sum(daytime_hours) AS rate
 FROM @source WHERE business_date BETWEEN DATE '2024-06-19' AND DATE '2024-07-02' GROUP BY 1,2)
SELECT city_id, round(sum(if(recent,rate,-rate)),2) FROM rates GROUP BY city_id
ORDER BY sum(if(recent,rate,-rate)) DESC,city_id LIMIT 3"""),
    trial("Priority markets",
          "Which three cities had the most daytime stockout hours among cities whose evaluation daytime stockout rate exceeded the weighted network rate for that split? Show just city ID and daytime stockout hours, highest hours first.",
          "city hours_out", """WITH c AS (
 SELECT city_id,sum(daytime_stockouts) AS lost,sum(daytime_hours) AS exposure
 FROM @source WHERE split='eval' GROUP BY city_id)
SELECT city_id,lost FROM c WHERE lost/exposure>(SELECT sum(lost)/sum(exposure) FROM c)
ORDER BY lost DESC,city_id LIMIT 3"""),
    trial("Concentration risk",
          "What percentage of all evaluation daytime stockout hours came from the three cities with the highest such hours? Return only the percentage rounded to two decimals.",
          "share_pct", """WITH ranked AS (
 SELECT sum(daytime_stockouts) AS n, row_number() OVER(ORDER BY sum(daytime_stockouts) DESC,city_id) AS r
 FROM @source WHERE split='eval' GROUP BY city_id)
SELECT round(100.0*sum(if(r<=3,n,0))/sum(n),2) FROM ranked"""),
    trial("Overnight exposure",
          "During evaluation, which three cities had the highest overnight stockout percentage? Use only hours outside 06:00–21:59 in both numerator and denominator. Return only city ID and rate as percent rounded to two decimals, highest first.",
          "city overnight_pct", """SELECT city_id,round(100.0*sum(stockout_hours-daytime_stockouts)/
 sum(observed_hours-daytime_hours),2) FROM @source WHERE split='eval'
GROUP BY city_id ORDER BY sum(stockout_hours-daytime_stockouts)/sum(observed_hours-daytime_hours) DESC,1 LIMIT 3"""),
    trial("Weekend gap",
          "For June 2024, where was the weekend daytime stockout rate furthest above the weekday rate? Use weighted rates and Saturday and Sunday as weekends. Show only the top three city IDs and their gaps in percentage points to two decimals, largest first.",
          "city weekend_gap_pp", """WITH parts AS (
 SELECT city_id,dayofweek(business_date) IN (1,7) AS weekend,
        sum(daytime_stockouts)*100.0/sum(daytime_hours) AS pct
 FROM @source WHERE business_date BETWEEN DATE '2024-06-01' AND DATE '2024-06-30' GROUP BY 1,2)
SELECT city_id,round(sum(if(weekend,pct,-pct)),2) FROM parts
GROUP BY 1 ORDER BY sum(if(weekend,pct,-pct)) DESC,1 LIMIT 3"""),
    trial("Daily rate shock",
          "Across the evaluation week, on which date did the network weighted daytime stockout rate rise most from the previous day? Compare only consecutive dates inside evaluation. Return just the date and increase in percentage points rounded to two decimals.",
          "date increase_pp", """WITH daily AS (
 SELECT business_date,100.0*sum(daytime_stockouts)/sum(daytime_hours) AS pct
 FROM @source WHERE split='eval' GROUP BY 1), changes AS (
 SELECT business_date,pct-lag(pct) OVER(ORDER BY business_date) AS delta FROM daily)
SELECT business_date,round(delta,2) FROM changes WHERE delta IS NOT NULL ORDER BY delta DESC,1 LIMIT 1"""),
    trial("Sales momentum",
          "Which three cities had the highest percentage growth in total normalized sales from April to May 2024? Use April sales as the denominator. Return only city ID and percentage growth rounded to two decimals, biggest growth first.",
          "city growth_pct", """WITH months AS (
 SELECT city_id,sum(if(month(business_date)=4,normalized_sales,0)) AS apr,
        sum(if(month(business_date)=5,normalized_sales,0)) AS may
 FROM @source WHERE business_date BETWEEN DATE '2024-04-01' AND DATE '2024-05-31' GROUP BY 1)
SELECT city_id,round(100.0*(may-apr)/apr,2) FROM months WHERE apr>0 ORDER BY (may-apr)/apr DESC,1 LIMIT 3"""),
    trial("Persistent network underperformance",
          "How many cities had a higher daytime stockout rate than the weighted network rate on at least five of the seven evaluation days? Recompute the network rate each day. Return one count.",
          "cities", """WITH daily AS (
 SELECT city_id,daytime_stockouts/daytime_hours AS pct,
 sum(daytime_stockouts) OVER(PARTITION BY business_date)/sum(daytime_hours) OVER(PARTITION BY business_date) AS benchmark
 FROM @source WHERE split='eval')
SELECT count(*) FROM (SELECT city_id FROM daily GROUP BY 1 HAVING count_if(pct>benchmark)>=5)"""),
    trial("Repeat spikes",
          "How many distinct store and SKU pairs had stockout spikes on at least three different evaluation dates? Return only the count of pairs.",
          "pairs", """SELECT count(*) FROM (SELECT store_id,product_id FROM @source
WHERE split='eval' AND stockout_spike GROUP BY 1,2 HAVING count(DISTINCT business_date)>=3)""",SKU),
    trial("Next-day recovery",
          "Among store-SKU-days with all 16 daytime hours out of stock during evaluation, what percentage had zero stockout hours the very next calendar day? Require both dates in evaluation and exclude pairs without an observed next day. Return one percentage to two decimals.",
          "recovered_pct", """WITH days AS (
 SELECT out_hours,business_date,lead(out_hours) OVER w AS tomorrow,lead(business_date) OVER w AS next_date
 FROM @source WHERE split='eval' WINDOW w AS (PARTITION BY store_id,product_id ORDER BY business_date))
SELECT round(100.0*count_if(tomorrow=0)/count(*),2) FROM days
WHERE out_hours=16 AND next_date=date_add(business_date,1)""",SKU),
    trial("Cross-store SKU exposure",
          "During evaluation which three products had a spike in the most distinct stores? Count a store only once per product. Return only product ID and affected store count, descending by count then ascending by product ID.",
          "sku stores", """SELECT product_id,count(DISTINCT store_id) FROM @source
WHERE split='eval' AND stockout_spike GROUP BY 1 ORDER BY 2 DESC,1 LIMIT 3""",SKU),
    trial("High-exposure stores",
          "For evaluation, rank stores with at least 500 store-product-days by the percentage of those days with at least eight daytime stockout hours. Show only the top three store IDs and percentages to two decimals, highest unrounded percentage first then lowest store ID.",
          "store severe_pct", """SELECT store_id,round(100.0*count_if(out_hours>=8)/count(*),2)
FROM @source WHERE split='eval' GROUP BY 1 HAVING count(*)>=500
ORDER BY count_if(out_hours>=8)/count(*) DESC,1 LIMIT 3""",SKU),
    trial("Consecutive spikes",
          "How many distinct store-SKU pairs had a spike on two or more consecutive calendar days within evaluation? Count each pair once even for longer streaks. Give only the count.",
          "pairs", """WITH spikes AS (
 SELECT store_id,product_id,business_date,lag(business_date) OVER
 (PARTITION BY store_id,product_id ORDER BY business_date) AS prev
 FROM @source WHERE split='eval' AND stockout_spike)
SELECT count(*) FROM (SELECT DISTINCT store_id,product_id FROM spikes WHERE datediff(business_date,prev)=1)""",SKU),
    trial("Forecast improvement by city",
          "Which three cities gained the most in absolute MAE by switching from last week's same weekday forecast to the prior seven-day mean during evaluation? Compare identical rows with seven prior days and a weekly lag. Show only city ID and seasonal MAE minus rolling MAE rounded to four decimals, greatest improvement first.",
          "city mae_reduction", """SELECT city_id,round(avg(seasonal_abs_error-abs(observed_sales-prior_sales_avg_7)),4)
FROM @source WHERE split='eval' AND samples_7=7 AND sales_lag_7 IS NOT NULL
GROUP BY 1 ORDER BY avg(seasonal_abs_error-abs(observed_sales-prior_sales_avg_7)) DESC,1 LIMIT 3""",SKU),
    trial("Forecast error under stockouts",
          "During evaluation, how much higher was mean absolute seasonal forecast error on store-product-days with eight or more daytime stockout hours than on days with zero? Return only the signed difference, severe minus zero, in normalized units to four decimals.",
          "mae_gap", """SELECT round(avg(if(out_hours>=8,seasonal_abs_error,NULL))-
 avg(if(out_hours=0,seasonal_abs_error,NULL)),4) FROM @source WHERE split='eval'""",SKU),
    trial("Demand signal without daytime stockouts",
          "For evaluation rows with zero daytime stockout hours, a full 28-day sales history and a positive preceding 28-day mean, what percentage had observed sales at least twice that mean? Return only the percentage rounded to two decimals.",
          "share_pct", """SELECT round(100.0*count_if(observed_sales>=2*prior_sales_avg_28)/count(*),2)
FROM @source WHERE split='eval' AND out_hours=0 AND samples_28=28 AND prior_sales_avg_28>0""",SKU)
]


def attempt(backend, index):
    title,case=TRIALS[index]
    row=dict(id=index+1,title=title,question=case.question,columns=case.columns,source=case.source,
             reference=case.sql,reference_success=False,sql_success=False,correct=False)
    try:
        row["expected"]=backend.sql(case.sql)
        row["reference_success"]=bool(row["expected"])
        t=time.perf_counter()
        _,sql,actual=backend.generate(case.question,case,None)
        row.update(response_ms=round(1000*(time.perf_counter()-t),1),generated=sql,sql_success=True,
                   actual=actual[:20],source_ok=permitted_result(sql,case.source))
        row["correct"]=row["source_ok"] and evidence_equal(actual,row["expected"])
    except Exception as e:
        row["error"]=type(e).__name__
    return row


def run(host,resume):
    saved=json.loads(REPORT.read_text())
    client,warehouse=connect(host)
    if (host,warehouse)!=(saved["host"],saved["warehouse"]):
        raise RuntimeError("Review target")
    agent=client.genie.get_space(saved["space"],include_serialized_space=True)
    if agent.etag!=saved["etag"]:
        raise RuntimeError("Review agent version")
    live=Live(client,saved["space"],warehouse)
    status=live.status()
    check_quality(status)
    check_pipeline(status)
    path=Path("data/complex_trials.json")
    if resume:
        report=json.loads(path.read_text())
        if report["status"]!=status or report["version"]!=agent.etag:
            raise ValueError("Changed data or agent")
        for i,record in enumerate(report["results"]):
            case=TRIALS[i][1]
            if (record["id"]!=i+1 or case.question!=record["question"]
                    or case.sql!=record["reference"] or case.source!=record["source"]):
                raise ValueError("Trial set changed during a run")
    else:
        report=dict(started=datetime.now(timezone.utc).isoformat(),version=agent.etag,
                    status=status,results=[],complete=False)
    for i in range(len(report["results"]),len(TRIALS)):
        start=time.monotonic()
        row=attempt(live,i)
        report["results"].append(row)
        report["metrics"]=summarize(report["results"])
        path.write_text(json.dumps(report,indent=2))
        print(i+1,row["title"],row.get("error",row["correct"]),row.get("response_ms"),flush=True)
        if row.get("error") in ("TooManyRequests","PermissionDenied","Unauthenticated","ResourceExhausted"):
            raise RuntimeError("Review access or quota")
        if (i+1)%4==0 and live.status()!=status:
            raise RuntimeError("ETL event changed")
        if i+1<len(TRIALS):
            time.sleep(max(0,12.5-(time.monotonic()-start)))
    if live.status()!=status or client.genie.get_space(saved["space"],include_serialized_space=True).etag!=agent.etag:
        raise RuntimeError("Changed data or agent")
    report["complete"]=True
    path.write_text(json.dumps(report,indent=2))
    print(report["metrics"])


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--free-workspace",required=True)
    parser.add_argument("--resume",action="store_true")
    args=parser.parse_args()
    run(args.free_workspace.rstrip("/"),args.resume)
