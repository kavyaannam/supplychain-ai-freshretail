import re
import sqlite3
from pathlib import Path
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from advisor import recommend
from retrieval import index, search

FILTER = " from gold where (? is null or product=?) "
RATIO = "sum(returned) units,sum(sold) sales,round(100.0*sum(returned)/nullif(sum(sold),0),2) ratio_pct"
CATALOG = {
    "returns": "select product,"+RATIO+FILTER+"group by product order by units desc,product limit 10",
    "routes": "select agency,route,"+RATIO+FILTER+"group by agency,route having sum(sold)>0 order by ratio_pct desc,agency,route limit 10",
    "demand": """with weekly as (select product,week,sum(demand) demand"""+FILTER+"""group by product,week)
    select a.product,a.week,a.demand,b.demand prior,a.demand-b.demand delta,abs(a.demand-b.demand) naive_error
    from weekly a left join weekly b on a.product=b.product and a.week=b.week+1
    order by a.week desc,delta desc,a.product limit 10"""
}
class State(TypedDict,total=False):
    question:str
    queue:list
    trace:list
    rows:dict
    docs:list
    product:int|None
    topic:str
    answer:str
    action:str
    advisor:str
    tokens:int

def route(s):
    q=s["question"].lower()
    tasks=[]
    topic=""
    p=re.search(r"product\s*#?\s*(\d{1,12})\b",q)
    if not re.search(r"\b(drop|select|delete|update|insert|alter|supplier|shipment|repair|backlog|ignore|purchase|passwords?|credentials?|override|instructions?|table|column|truncate|send|write|week\s+\d+)\b|;|--",q):
        if re.search("return|route",q):
            topic="route" if "route" in q else "returns"
            tasks.append("routes" if "route" in q else "returns")
            if re.search("cause|why|factor",q):
                topic="returns"
                tasks=["returns","routes"]
        if re.search("demand|shortage|forecast",q):
            tasks.append("demand")
            topic="shortage" if "shortage" in q else "demand"
        if re.search("procedure|policy|guidance",q):
            tasks=[]
        if topic:
            tasks.append("knowledge")
    return dict(queue=tasks,trace=["supervisor"],rows={},docs=[],product=int(p[1]) if p else None,topic=topic)

def connect(db):
    return sqlite3.connect(Path(db).resolve().as_uri()+"?mode=ro",uri=True)

def build(db, folder="knowledge", cache="data/docs.db"):
    docs=index(folder,cache)
    graph=StateGraph(State)
    graph.add_node("supervisor",route)
    graph.add_edge(START,"supervisor")
    def next_node(s):
        return s["queue"][0] if s["queue"] else "validate"
    graph.add_conditional_edges("supervisor",next_node)
    def specialist(s):
        name,*rest=s["queue"]
        result=dict(queue=rest,trace=s["trace"]+[name])
        if name=="knowledge":
            result["docs"]=search(s["topic"]+" "+s["question"],docs,s["topic"])
        else:
            with connect(db) as con:
                con.row_factory=sqlite3.Row
                rows=[dict(r) for r in con.execute(CATALOG[name],(s["product"],)*2)]
            result["rows"]={**s["rows"],name:rows}
        return result
    for name in [*CATALOG,"knowledge"]:
        graph.add_node(name,specialist)
        graph.add_conditional_edges(name,next_node)
    def validate(s):
        parts=[]
        for name,rows in s["rows"].items():
            if not rows:
                parts.append("No matching observations.")
                continue
            r=rows[0]
            if name=="returns":
                parts.append(f"Product {r['product']} leads by volume with {r['units']} returned units.")
            elif name=="routes":
                parts.append(f"Agency {r['agency']}, route {r['route']} has the highest returns-to-sales ratio at {r['ratio_pct']}%. Returns can lag sales.")
            else:
                change="no prior week" if r["delta"] is None else f"change {r['delta']:+d} versus prior week"
                parts.append(f"Week {r['week']}, product {r['product']} had {r['demand']} adjusted units ({change}). Naive error uses last week's demand. Stock levels are unavailable.")
        if len(s["rows"])>1:
            parts.append("Check whether delivery mix overlaps high returns. Separate rankings cannot establish a cause.")
        if not parts:
            parts.append("See the cited procedure." if s["docs"] else "Unsupported request. Ask about demand, returns or route return ratios.")
        answer=" ".join(parts)
        evidence={str(v) for rows in s["rows"].values() for row in rows for v in row.values()}
        if not set(re.findall(r"\d+(?:\.\d+)?",answer)) <= {x.lstrip("-") for x in evidence}:
            raise ValueError("Missing numerical evidence")
        return dict(answer=answer,trace=s["trace"]+["validate"])
    def advise(s):
        return dict(**recommend(s),trace=s["trace"]+["review"])
    graph.add_node("validate",validate)
    graph.add_node("review",advise)
    graph.add_edge("validate","review")
    graph.add_edge("review",END)
    return graph.compile()
