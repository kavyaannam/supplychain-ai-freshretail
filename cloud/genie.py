"""Configure a private Genie Agent on synthetic Gold only. Compare two live answers."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
import re
import time

TITLE = "SupplyChain AI - Returns and Demand (synthetic)"
TABLE = "workspace.supplychain_etl_v2.gold"
QUESTIONS = [
    "Show total units sold, total units returned, and total adjusted demand in that column order for all weeks. One row only.",
    "Show product ID and summed returned units, in that order, for each product. Sort by product ID ascending.",
]

def config():
    return {"version":2,"config":{"sample_questions":[
        {"id":f"{i:032x}","question":[q]} for i,q in enumerate(
            ["How does adjusted demand vary by week?", "Which agency and route have the highest return ratio?"],1)]},
        "data_sources":{"tables":[{"identifier":TABLE,"description":[
            "Synthetic weekly product facts by agency and route. sold, returned and demand are additive unit counts."]}]},
        "instructions":{"text_instructions":[{"id":"a"*32,"content":[
            "Use only the configured synthetic Gold table. Group routes by agency and route together. "
            "Adjusted demand is SUM(demand). Return ratio is SUM(returned) / NULLIF(SUM(sold),0). "
            "Returns may lag sales. Do not infer causes, inventory levels, suppliers or shipment times. "
            "State when evidence is missing. Do not treat these examples as actual business results."]}]}}

def fresh_config(operations=False):
    source="workspace.freshretail_v2.gold_city_day" if operations else "workspace.freshretail_v1.gold_city_day"
    return {"version":2,"config":{"sample_questions":[
        {"id":f"{i:032x}","question":[q]} for i,q in enumerate([
        "Which cities had the highest daytime stockout rate?",
        "How did normalized sales change by date?",
        "Where was the largest number of daytime stockout hours in the evaluation period?"],1)]},
        "data_sources":{"tables":[{"identifier":source,"description":[
            "One row per city and date. Hour counts are paired product-store-hour observations. "
            "Daytime is 06:00 inclusive to 22:00 exclusive. The train and eval dates are disjoint."]}]},
        "instructions":{"text_instructions":[{"id":"b"*32,"content":[
            "Use only gold_city_day. Include all splits unless a date or split is requested. "
            "Report daytime stockout rate as 100*SUM(daytime_stockouts)/NULLIF(SUM(daytime_hours),0). "
            "Full-day rate uses stockout_hours and observed_hours instead. "
            "Observed sales are normalized quantities. Sales during stockouts can understate demand. "
            "Actual lost sales, revenue, causal drivers, on-hand quantities, returns, store and product rankings are unavailable. "
            "Attribute data to Dingdong-Inc FreshRetailNet-50K CC BY 4.0."]}]}}


def run(host,fresh=False,operations=False):
    if not re.fullmatch(r"https://[a-zA-Z0-9.-]+\.cloud\.databricks\.com",host):
        raise ValueError("Free Edition workspace origin required")
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState
    client=WorkspaceClient(host=host,auth_type="external-browser")
    user=client.current_user.me()
    root=f"/Users/{user.user_name}/SupplyChainAI"
    definition=fresh_config(operations) if fresh else config()
    table=definition["data_sources"]["tables"][0]["identifier"]
    title="SupplyChain AI - Fresh demand and stockouts" if fresh else TITLE
    client.tables.get(table)
    warehouses=list(client.warehouses.list())
    if len(warehouses)!=1 or warehouses[0].cluster_size!="2X-Small":
        raise RuntimeError("Expected one Free Edition warehouse")
    warehouse=warehouses[0].id
    def query(sql):
        answer=client.statement_execution.execute_statement(warehouse_id=warehouse,statement=sql,wait_timeout="50s")
        for _ in range(50):
            if answer.status.state==StatementState.SUCCEEDED:
                return [[int(value) for value in row] for row in answer.result.data_array]
            if answer.status.state not in (StatementState.PENDING,StatementState.RUNNING):
                raise RuntimeError(answer.status.state)
            time.sleep(3)
            answer=client.statement_execution.get_statement(answer.statement_id)
        raise TimeoutError("SQL validation timed out")
    prompts=QUESTIONS
    if fresh:
        prompts=["Across the entire dataset, give me total observed hours, total daytime hours and total daytime stockout hours in that order, one row of exact counts.",
                 "Show the three cities with the most daytime stockout hours across all dates. Return city ID and summed daytime stockout hours in that order, descending by total."]
        expected=[query(f"SELECT SUM(observed_hours),SUM(daytime_hours),SUM(daytime_stockouts) FROM {table}"),
                  query(f"SELECT city_id,SUM(daytime_stockouts) FROM {table} GROUP BY city_id ORDER BY 2 DESC LIMIT 3")]
        if operations:
            prompts.append("For the eval split only, show the total number of daytime stockout hours as one exact integer.")
            expected.append(query(f"SELECT SUM(daytime_stockouts) FROM {table} WHERE split='eval'"))
            if query("SELECT count(*) FROM workspace.freshretail_v2.alerts")!=[[0]]:
                raise RuntimeError("Review pipeline alerts before connecting Genie")
        elif expected != [[[116400000,77600000,15325567]],[[0,7680632],[12,1616173],[16,1375449]]]:
            raise RuntimeError("Unexpected FreshRetail warehouse content")
    else:
        expected=[query(f"SELECT SUM(sold), SUM(returned), SUM(demand) FROM {TABLE}"),
                  query(f"SELECT product, SUM(returned) FROM {TABLE} GROUP BY product ORDER BY product")]
        if expected != [[[470,28,442]],[[21,25],[22,3]]]:
            raise RuntimeError("Unexpected synthetic warehouse content")
    print("Direct SQL checks passed",flush=True)
    spaces=client.genie.list_spaces().spaces or []
    matches=[s for s in spaces if s.title==title and s.parent_path==root]
    path=Path("data/genie_fresh.json" if fresh else "data/genie_fixture.json")
    if path.exists() and fresh:
        space=client.genie.get_space(json.loads(path.read_text())["space"])
        if space.title!=title or space.warehouse_id!=warehouse:
            raise ValueError("Review existing Genie target")
    elif len(matches)>1:
        raise ValueError("Multiple project spaces")
    else:
        space=matches[0] if matches else client.genie.create_space(
            warehouse,json.dumps(definition),title=title,parent_path=root,
            description="Dingdong-Inc FreshRetailNet-50K, CC BY 4.0. City-day sales and stockouts." if fresh else "Synthetic weekly demand and returns.")
    if fresh:
        remote=client.genie.get_space(space.space_id,include_serialized_space=True)
        current=json.loads(remote.serialized_space)
        tables=current["data_sources"]["tables"]
        if len(tables)!=1:
            raise ValueError("Review custom Genie data sources")
        if tables[0]["identifier"]!=table:
            if not operations or tables[0]["identifier"]!="workspace.freshretail_v1.gold_city_day":
                raise ValueError("Review Genie source. Use --operations for v2")
            backup=path.with_name("genie_original.json")
            if not backup.exists():
                backup.write_text(remote.serialized_space)
            tables[0]["identifier"]=table
            for item in current["instructions"].get("text_instructions",[]):
                item["content"]=[line.replace("Include both splits","Include all splits") for line in item["content"]]
            client.genie.update_space(space.space_id,serialized_space=json.dumps(current),etag=remote.etag)
            updated=client.genie.get_space(space.space_id,include_serialized_space=True)
            if json.loads(updated.serialized_space)["data_sources"]["tables"][0]["identifier"]!=table:
                raise RuntimeError("Genie source update failed")
    report={"space":space.space_id,"table":table,"checks":[]}
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(report,indent=2))
    print("Genie Agent",space.space_id,flush=True)
    for prompt,rows in zip(prompts,expected):
        started=time.monotonic()
        msg=client.genie.start_conversation_and_wait(space.space_id,prompt,timeout=timedelta(minutes=4))
        answers=[]
        for a in msg.attachments or []:
            if not a.query:
                continue
            correct_source=table in (a.query.query or "").lower().replace("`","")
            statement=client.genie.get_message_attachment_query_result(
                space.space_id,msg.conversation_id,msg.message_id,a.attachment_id).statement_response
            if statement and statement.result:
                if not operations or correct_source:
                    answers.append(statement.result.data_array)
        passed=any(answer==[[str(v) for v in r] for r in rows] for answer in answers)
        report["checks"].append(dict(prompt=prompt,expected=rows,actual=answers,passed=passed,
                                     seconds=round(time.monotonic()-started,2)))
        path.write_text(json.dumps(report,indent=2))
        print(report["checks"][-1],flush=True)
    if not all(c["passed"] for c in report["checks"]):
        raise RuntimeError("Genie output mismatch. Review local evidence.")

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--free-workspace",required=True)
    parser.add_argument("--fresh",action="store_true")
    parser.add_argument("--operations",action="store_true")
    args=parser.parse_args()
    run(args.free_workspace.rstrip("/"),args.fresh or args.operations,args.operations)
