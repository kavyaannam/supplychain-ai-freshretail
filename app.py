import json
import logging
import os
import secrets
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, Field

from agents import build, connect
from genie_contract import CASES
from genie_service import Assistant, Blocked, from_environment

env=os.getenv("APP_ENV","development")
key=os.getenv("APP_KEY","")
if env not in ("development","staging","production") or (env!="development" and len(key)<32):
    raise RuntimeError("Invalid environment or missing API key")
db=os.getenv("WAREHOUSE","data/control.db")
graph=build(db)
audit=db+".history.db"
with sqlite3.connect(audit) as con:
    con.execute("create table if not exists history(id text primary key,created text default current_timestamp,body text,status text,reviewed text)")
app=FastAPI(title="SupplyChain AI")
retail=Assistant(from_environment())
app.add_middleware(TrustedHostMiddleware,allowed_hosts=["127.0.0.1","localhost","testserver"])

@app.middleware("http")
async def guard(request:Request,call_next):
    if request.url.path not in ("/","/health") and key and not secrets.compare_digest(request.headers.get("x-key","").encode(),key.encode()):
        return JSONResponse({"detail":"Authentication required"},401)
    if request.method=="POST" and request.headers.get("content-type","").split(";")[0]!="application/json":
        return JSONResponse({"detail":"JSON required"},415)
    result=await call_next(request)
    result.headers["Cache-Control"]="no-store"
    result.headers["X-Frame-Options"]="DENY"
    return result

@app.get("/")
def home():
    return FileResponse("index.html")

@app.get("/health")
def health():
    with connect(db) as c:
        if not c.execute("select 1 from silver limit 1").fetchone():
            raise HTTPException(503,"No accepted observations")
    return {"status":"ok"}

@app.get("/overview")
def overview():
    with connect(db) as c:
        c.row_factory=sqlite3.Row
        def rows(sql):
            return [dict(r) for r in c.execute(sql)]
        summary=None
        return dict(reconciled=bool(c.execute("select (select count(*) from bronze)=(select count(*) from silver)+(select count(*) from quarantine)").fetchone()[0]),
                    products=[r[0] for r in c.execute("select product from dim_product order by product")],
                    routes=[f"{r[0]}/{r[1]}" for r in c.execute("select agency,route from dim_route order by agency,route")],
                    profile=summary,
                    batches=rows("select id,source,loaded,accepted,rejected,duration_ms from batches left join timing on id=batch order by loaded desc"),
                    errors=rows("select substr(batch,1,8) batch,line,error from quarantine limit 50"),
                    source=("Synthetic fixture" if db=="data/control.db" else "Local sample"))

@app.get("/dashboard")
def dashboard(product:int|None=None,agency:int|None=None,route:int|None=None):
    if (agency is None)!=(route is None):
        raise HTTPException(422,"Choose an agency and route together")
    values=(product,agency,route)
    if any(v is not None and not 0<=v<=10**12 for v in values):
        raise HTTPException(422,"Invalid identifier")
    with connect(db) as c:
        c.row_factory=sqlite3.Row
        def query(sql):
            return [dict(row) for row in c.execute(sql,(product,product,agency,agency,route,route))]
        where=" from silver where (? is null or product=?) and (? is null or agency=?) and (? is null or route=?) "
        sums="sum(sold) sold,sum(returned) returned,sum(demand) demand"
        return dict(
            weeks=query("select week,"+sums+where+"group by week order by week"),
            products=query("select product,"+sums+where+"group by product order by returned desc,product limit 10"),
            routes=query("select agency,route,"+sums+where+"group by agency,route order by returned desc,agency,route limit 7"),
            details=query("select week,agency,route,product,"+sums+where+"group by week,agency,route,product order by week,product,agency,route limit 100"))

@app.get("/evaluation")
def evaluation():
    return json.loads(Path("report.json").read_text(encoding="utf8"))

class Ask(BaseModel):
    question:str=Field(min_length=3,max_length=300)


class RetailAsk(Ask):
    session:str|None=Field(default=None,pattern=r"^[A-Za-z0-9_-]{43}$")
    model_config={"extra":"forbid"}


@app.get("/genie/questions")
def questions():
    return {"mode":retail.backend.mode,"questions":[c.question for c in CASES]}


@app.post("/genie/ask")
def ask_retail(data:RetailAsk):
    try:
        return retail.ask(data.question,data.session)
    except Blocked as exc:
        raise HTTPException(exc.code,exc.reason) from None

class Result(BaseModel):
    question:str
    answer:str
    action:str
    advisor:str
    tokens:int|None=None
    rows:dict[str,list[dict]]
    trace:list[str]
    docs:list[dict[str,str]]
    ms:float
    id:str
    status:str
    batches:list[str]

@app.post("/ask",response_model=Result)
def ask(data:Ask):
    start=time.perf_counter()
    try:
        state=graph.invoke(data.model_dump())
        with connect(db) as c:
            ids=[r[0] for r in c.execute("select id from batches")]
    except (ValueError,sqlite3.Error) as e:
        raise HTTPException(503,"Evidence unavailable. Check pipeline.") from e
    result=Result(**state,id=uuid.uuid4().hex,status="pending" if state["action"] else "information",
                  ms=round(1000*(time.perf_counter()-start),2),batches=ids)
    with sqlite3.connect(audit) as c:
        c.execute("insert into history(id,body,status) values(?,?,?)",(result.id,result.model_dump_json(),result.status))
    logging.getLogger("uvicorn.error").info(json.dumps(dict(id=result.id,ms=result.ms,trace=result.trace)))
    return result

@app.get("/history")
def history():
    with sqlite3.connect(audit) as c:
        return [dict(json.loads(body),status=status,created=created) for body,status,created in c.execute("select body,status,created from history order by rowid desc limit 25")]

class Decision(BaseModel):
    status:Literal["approved","rejected"]

@app.post("/review/{item}")
def review(item:str,decision:Decision):
    if env=="production":
        raise HTTPException(403,"Read only")
    with sqlite3.connect(audit) as c:
        if not c.execute("update history set status=?,reviewed=current_timestamp where id=? and status='pending'",(decision.status,item)).rowcount:
            raise HTTPException(409,"Review unavailable")
    return decision
