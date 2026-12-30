"""Build and deploy the FreshRetailNet native Databricks AI/BI dashboard."""
import argparse
import json
from pathlib import Path
import re
import time

TITLE = "SupplyChain AI | Fresh retail demand and stockouts"
CITY = """SELECT business_date, concat('City ',city_id) AS market,
  CASE WHEN split='train' THEN 'Training' ELSE 'Evaluation' END AS period,
  observed_hours, daytime_hours, daytime_stockouts, normalized_sales
FROM workspace.freshretail_v1.gold_city_day"""
PRODUCT = """SELECT concat('City ',city_id) AS market,
  CASE WHEN split='train' THEN 'Training' ELSE 'Evaluation' END AS period,
  concat('SKU ',product_id) AS sku,
  count(*) AS product_days, count(*) * 16 AS daytime_hours,
  sum(stock_hour6_22_cnt) AS daytime_stockouts,
  sum(cast(sale_amount AS DECIMAL(14,6))) AS normalized_sales,
  sum(CASE WHEN stock_hour6_22_cnt>0 THEN 1 ELSE 0 END) AS affected_days
FROM workspace.freshretail_v1.gold_store_product_day
GROUP BY city_id, split, product_id"""
OUT = "SUM(`daytime_stockouts`)"
HOURS = "SUM(`daytime_hours`)"
SALES = "SUM(`normalized_sales`)"
RATE = f"100.0 * {OUT} / {HOURS}"
SOURCE = "Dingdong-Inc · FreshRetailNet-50K · CC BY 4.0 · Derived from paired hourly sales and availability readings."


def tile(widget, x, y, width, height):
    return dict(widget=widget, position=dict(x=x, y=y, width=width, height=height))


def note(name, lines, y, height=2):
    return tile(dict(name=name, multilineTextboxSpec=dict(lines=lines.splitlines(keepends=True))),
                0, y, 12, height)


def chart(ds, name, title, kind, fields, encodings, rect, order=None):
    query = dict(datasetName=ds, fields=[dict(name=k, expression=v) for k,v in fields.items()],
                 disaggregated=False)
    if order:
        query["orders"]=[dict(direction="DESC",expression=fields[order])]
    spec = dict(version=3 if kind in ("bar","line") else 2, widgetType=kind,
                frame=dict(showTitle=True,title=title), encodings=encodings)
    return tile(dict(name=ds+"_"+name,queries=[dict(name="main_query",query=query)],spec=spec), *rect)


def selector(ds, name, title, x, kind="multi-select"):
    return chart(ds, "filter_"+name, title,"filter-"+kind,{name:f"`{name}`"},
                 dict(fields=[dict(fieldName=name,displayName=title,queryName="main_query")]),
                 (x,2,4,2))


def kpis(ds):
    definitions=[
        ("rate","Daytime stockout rate",OUT+" / "+HOURS,"#BB4F28"),
        ("out","Daytime stockout hours",OUT,"#193F58"),
        ("exposure","Daytime hours observed",HOURS,"#193F58"),
        ("sales","Normalized sales · 24h",SALES,"#00796B")]
    result=[]
    for i,(key,title,expr,color) in enumerate(definitions):
        fmt=dict(type="number-percent" if i==0 else "number-plain",decimalPlaces=dict(type="max",places=2))
        value=dict(fieldName=key,displayName=title,format=fmt,style=dict(foreground=color))
        result.append(chart(ds,key,title,"counter",{key:expr},dict(value=value),(3*i,4,3,3)))
    return result


def plot(name, title, dim, metric, label, x, y):
    timeline = dim=="business_date"
    scale = dict(type="temporal") if timeline else dict(type="categorical",sort=dict(by="value"))
    axes = dict(x=dict(fieldName=dim,displayName="Date" if timeline else "City",scale=scale),
                y=dict(fieldName="metric",displayName=label,scale=dict(type="quantitative")))
    return chart("cities",name,title,"line" if timeline else "bar",
                 {dim:f"`{dim}`","metric":metric},axes,(x,y,6,6))


def ranking(ds, dimension, title, order, rect):
    fields={dimension:f"`{dimension}`","pct":f"ROUND({RATE}, 2)","out_hours":OUT,
            "hours":HOURS,"sales_total":f"ROUND({SALES}, 2)"}
    labels=["City" if dimension=="market" else "Product","Stockout %","Stockout hours","Daytime hours","Normalized sales"]
    if ds=="products":
        fields["affected"]="SUM(`affected_days`)"
        labels.append("Affected store-days")
    return chart(ds,"rank_"+order,title,"table",fields,
                 dict(columns=[dict(fieldName=k,displayName=v) for k,v in zip(fields,labels)]),rect,order)


HEALTH = """SELECT recorded_at, status, batch_id, elapsed_s, daily_rows, rejected,
    spikes, last_business_date, failure, run_id
FROM workspace.freshretail_v2.quality_monitor"""
ANOMALIES = """SELECT business_date, concat('City ',city_id) AS market,
    split, count(*) AS scored, count_if(stockout_spike) AS spikes,
    sum(out_hours) AS out_hours, sum(observed_sales) AS normalized_sales
FROM workspace.freshretail_v2.gold_features
WHERE stockout_spike IS NOT NULL
GROUP BY business_date,city_id,split"""
MODEL = """SELECT scored, seasonal_mae, seasonal_wape, rolling_mae
FROM workspace.freshretail_v2.forecast_scorecard WHERE split='eval'"""


def operations_page():
    layout=[note("ops_intro","## Forecast checks and stockout alerts\n\nEvaluation covers 26 June–2 July 2024. Forecasts predict normalized sales. Seven-day lag and trailing average use prior days only.",0)]
    for i,(metric,title) in enumerate([
            ("scored","Scored observations"),("seasonal_mae","Same weekday · MAE"),
            ("rolling_mae","Trailing 7 days · MAE"),("seasonal_wape","Same weekday · WAPE")]):
        fmt=dict(type="number-percent" if metric=="seasonal_wape" else "number-plain",
                 decimalPlaces=dict(type="max",places=3))
        layout.append(chart("forecast",metric,title,"counter",{metric:f"MAX(`{metric}`)"},
                      dict(value=dict(fieldName=metric,displayName=title,format=fmt)),(3*i,2,3,3)))
    layout.append(note("ops_explanation","**Stockout spikes** · At least 21 days of prior history are required. A flag needs a rise of at least four hours and two standard deviations above the prior 28-day average. Review before acting.",5))
    for i,(dim,label,kind) in enumerate([("business_date","Daily spike rate (%)","line"),("market","Alert counts by city","bar")]):
        scale={"type":"temporal"} if not i else {"type":"categorical","sort":{"by":"value"}}
        axes=dict(x=dict(fieldName=dim,displayName="City" if i else "Date",scale=scale),
                  y=dict(fieldName="metric",displayName="Flags" if i else "Flagged %",scale={"type":"quantitative"}))
        layout.append(chart("spikes",dim,label,kind,{dim:f"`{dim}`","metric":
            "SUM(`spikes`)" if i else "100.0*SUM(`spikes`)/SUM(`scored`)"},axes,(6*i,7,6,6)))
    headers={"recorded_at":"Event time","status":"State","batch_id":"Revision","elapsed_s":"Seconds",
             "daily_rows":"Daily rows","rejected":"Rejected","spikes":"Spikes",
             "last_business_date":"Latest date","failure":"Failure","run_id":"Run ID"}
    layout.append(chart("runs","history","Lakeflow · quality events, newest first","table",
                  {name:f"`{name}`" for name in headers},
                  dict(columns=[dict(fieldName=name,displayName=label) for name,label in headers.items()]),
                  (0,13,12,7),"recorded_at"))
    return dict(name="operations",displayName="ETL health & forecasts",pageType="PAGE_TYPE_CANVAS",
                layoutVersion="GRID_V1",layout=layout)


def build(genie_url=None,operations=False):
    link=f"  ·  [Ask Genie about city trends]({genie_url})" if genie_url else ""
    city=[
        note("network_intro","## Stock availability across cities\n\nDaytime covers 06:00–21:59. Each hour represents one product at one store."+link,0),
        selector("cities","business_date","Date range",0,"date-range-picker"),
        selector("cities","market","City",4),selector("cities","period","Data split",8),
        *kpis("cities"),
        plot("daily_rate","Daily stockout rate (%)","business_date",RATE,"Stockout %",0,7),
        plot("daily_sales","Daily normalized sales","business_date",SALES,"Sales",6,7),
        plot("city_rate","Where is the stockout rate highest?","market",RATE,"Stockout %",0,13),
        plot("city_hours","Where are the most hours lost to stockouts?","market",OUT,"Stockout hours",6,13),
        ranking("cities","market","City performance · ranked by weighted stockout rate","pct",(0,19,12,7)),
        note("network_source","**Reading the numbers** · Divide total daytime stockouts by total daytime hours. Sales are normalized quantities and can understate demand.\n\n"+SOURCE,26)]
    products=[
        note("product_intro","## Product investigation\n\nChoose a city or product. Compare hours out of stock with the share of observed hours affected. Filters apply to this page only.",0),
        selector("products","market","City",0),selector("products","sku","Product",4),
        selector("products","period","Data split",8),*kpis("products"),
        ranking("products","sku","Products ranked by stockout hours · select a product to investigate","out_hours",(0,7,12,9)),
        ranking("products","market","City breakdown for selected products","pct",(0,16,12,7)),
        note("product_source","**Interpretation** · An affected store-day has at least one daytime stockout for one SKU. Small samples can produce extreme rates. Review exposure before acting.\n\n"+SOURCE,23)]
    doc=dict(datasets=[dict(name=k,displayName=label,queryLines=sql.splitlines(keepends=True))
                          for k,label,sql in [("cities","City by day",CITY),("products","Products by city and split",PRODUCT)]],
                pages=[dict(name=k,displayName=label,pageType="PAGE_TYPE_CANVAS",layoutVersion="GRID_V1",layout=layout)
                       for k,label,layout in [("overview","Network overview",city),("investigate","Product investigation",products)]])
    if operations:
        for dataset in doc["datasets"]:
            query="".join(dataset["queryLines"]).replace("freshretail_v1.","freshretail_v2.")
            query=query.replace("ELSE 'Evaluation'", "WHEN split='eval' THEN 'Evaluation' ELSE 'Live'")
            query=query.replace("gold_store_product_day","gold_features").replace(
                "stock_hour6_22_cnt","out_hours").replace("sale_amount","observed_sales")
            dataset["queryLines"]=query.splitlines(keepends=True)
        doc["datasets"].extend(dict(name=k,displayName=label,queryLines=sql.splitlines(keepends=True))
            for k,label,sql in [("forecast","Evaluation scores",MODEL),("spikes","Anomaly exposure",ANOMALIES),
                                ("runs","Lakeflow events",HEALTH)])
        doc["pages"].append(operations_page())
    return doc


def deploy(host,operations=False):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.dashboards import Dashboard
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Expected workspace origin")
    w=WorkspaceClient(host=host,auth_type="external-browser")
    folder=f"/Users/{w.current_user.me().user_name}/SupplyChainAI"
    warehouses=list(w.warehouses.list())
    if len(warehouses)!=1 or warehouses[0].cluster_size!="2X-Small":
        raise ValueError("Check expected Free Edition warehouse")
    wh=warehouses[0].id
    genie=Path("data/genie_fresh.json")
    link=None
    if genie.exists():
        space=json.loads(genie.read_text())["space"]
        if re.fullmatch("[0-9a-f]{32}",space) and w.genie.get_space(space).space_id==space:
            link=host+"/genie/rooms/"+space
    doc=build(link,operations)
    analyst=Path("data/genie_operations.json")
    if operations and analyst.exists():
        saved=json.loads(analyst.read_text())
        if saved["host"]!=host or saved["warehouse"]!=wh:
            raise ValueError("Review operations agent deployment")
        agent=w.genie.get_space(saved["space"])
        if agent.title!="SupplyChain AI | Retail Operations Analyst" or agent.warehouse_id!=wh:
            raise ValueError("Review linked Genie Agent")
        doc["uiSettings"]={"genieSpace":{"isEnabled":True,"overrideId":agent.space_id,
                                         "enablementMode":"ENABLED"}}
    expected=None if operations else [77600000,15325567,4911229.31]
    for ds in doc["datasets"]:
        sql="SELECT SUM(daytime_hours), SUM(daytime_stockouts), ROUND(SUM(normalized_sales),2) FROM ("+"".join(ds["queryLines"])+") d"
        if ds["name"] in ("forecast","spikes","runs"):
            sql="SELECT count(*) FROM ("+"".join(ds["queryLines"])+") d"
        q=w.statement_execution.execute_statement(statement=sql,warehouse_id=wh,wait_timeout="50s")
        for _ in range(40):
            if q.status.state.value not in ("PENDING","RUNNING"):
                break
            time.sleep(3)
            q=w.statement_execution.get_statement(q.statement_id)
        if not q.result or not q.result.data_array:
            raise RuntimeError(f"Dataset reconciliation failed for {ds['name']}: {q.status}")
        values=[float(x) for x in q.result.data_array[0]]
        if len(values)==1:
            if values[0]<1:
                raise RuntimeError(f"Empty dataset {ds['name']}")
        else:
            if expected is None:
                expected=values
            if values!=expected or values[0]<=0 or not 0<=values[1]<=values[0] or values[2]<0:
                raise RuntimeError(f"Unexpected totals for {ds['name']}")
        print(ds["name"],q.result.data_array[0],flush=True)
    path=Path("data/native_dashboard.json")
    path.parent.mkdir(exist_ok=True)
    payload=Dashboard(display_name=TITLE,warehouse_id=wh,serialized_dashboard=json.dumps(doc))
    if path.exists():
        last=json.loads(path.read_text())
        previous=w.lakeview.get(last["id"])
        draft_doc=json.loads(previous.serialized_dashboard)
        # The editor can add the same Genie association before the next publish.
        if "uiSettings" in doc and draft_doc.get("uiSettings",{}).get("genieSpace")==doc["uiSettings"]["genieSpace"]:
            doc["uiSettings"]=draft_doc["uiSettings"]
        if previous.display_name!=TITLE or (previous.etag!=last["etag"] and draft_doc!=doc) or last["host"]!=host:
            raise ValueError("Review edits before updating dashboard")
        if draft_doc==doc:
            draft=previous
        else:
            payload.serialized_dashboard=json.dumps(doc)
            payload.etag=previous.etag
            draft=w.lakeview.update(previous.dashboard_id,payload)
    else:
        if any(d.display_name==TITLE for d in w.lakeview.list()):
            raise ValueError("A dashboard with that title already exists")
        w.workspace.mkdirs(folder)
        payload.parent_path=folder
        draft=w.lakeview.create(payload)
    uid=draft.dashboard_id
    print("Draft",uid,flush=True)
    def verify():
        remote=w.lakeview.get(uid)
        path.write_text(json.dumps(dict(id=uid,host=host,etag=remote.etag),indent=2))
        definition=json.loads(remote.serialized_dashboard)
        if "uiSettings" in doc and definition["uiSettings"]["genieSpace"]!=doc["uiSettings"]["genieSpace"]:
            raise RuntimeError("Unexpected Genie association")
        if [len(p["layout"]) for p in definition["pages"]]!=[len(p["layout"]) for p in doc["pages"]]:
            raise RuntimeError("Unexpected layout after save")
    verify()
    w.lakeview.publish(uid,warehouse_id=wh,embed_credentials=False)
    published=w.lakeview.get_published(uid)
    assert published.warehouse_id==wh and not published.embed_credentials
    verify()
    print("Published",uid, "widgets", [len(p["layout"]) for p in doc["pages"]])


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--free-workspace")
    parser.add_argument("--operations",action="store_true")
    args=parser.parse_args()
    output="cloud/freshretail_operations.lvdash.json" if args.operations else "cloud/freshretail.lvdash.json"
    Path(output).write_text(json.dumps(build(operations=args.operations),indent=2,ensure_ascii=False)+"\n",encoding="utf8")
    if args.free_workspace:
        deploy(args.free_workspace.rstrip("/"),args.operations)
