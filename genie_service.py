"""Constrained FastAPI adapter. A question never becomes executable SQL."""
from collections import deque
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import json
import logging
import os
from pathlib import Path
import re
import secrets
import sqlite3
import threading
import time

from genie_contract import ASSETS, CASES, CITY, HEALTH, SCHEMA, SCORE, SKU
from retrieval import index, search

LOG = logging.getLogger("retail.genie")
KNOWLEDGE = Path(__file__).parent / "retail_knowledge"
FOLLOW = "And for evaluation?"
EVAL_PAIR = {2: 10, 11: 10, 20: 23}
CITY_PAIR = {4: 15}
STATUS_SQL = f"SELECT status,batch_id,daily_rows,rejected,last_business_date,fresh,event_time FROM {HEALTH}"
MAX_ROWS = 20


class Blocked(Exception):
    def __init__(self, code, reason):
        self.code, self.reason = code, reason
        super().__init__(reason)


def classify(question, previous=None):
    clean = " ".join(question.split()).casefold().rstrip("?")
    if clean == FOLLOW.casefold().rstrip("?") and previous in EVAL_PAIR:
        return EVAL_PAIR[previous], FOLLOW
    if clean == "and for city 12" and previous in CITY_PAIR:
        return CITY_PAIR[previous], "And for City 12? Give the percentage rounded to two decimals."
    for i, case in enumerate(CASES):
        if clean == case.question.casefold().rstrip("?"):
            if case.source==SCORE:
                metric=("scored","seasonal_mae","rolling_mae","seasonal_wape")[i-28]
                return i, case.question+f" Return one column only for {metric} from forecast_scorecard. Do not include comparison metrics."
            return i, case.question
    raise Blocked(422, "Choose a supported retail question or a related follow-up.")


def check_pipeline(row):
    if len(row)!=7 or row[0] not in ("SUCCESS","NO_CHANGE") or str(row[5]).lower()!="true" or not row[6]:
        raise Blocked(503, "Pipeline is unavailable, running or overdue.")


def check_quality(row):
    if (not all(str(row[i]).isdigit() for i in (1,2,3)) or int(row[2])<1 or int(row[3])!=0
            or not row[4] or (int(row[1])==0 and int(row[2])!=4850000)):
        raise Blocked(503, "Quality checks are incomplete or failed.")


def evidence_equal(actual, expected):
    def cell(value):
        if value is None:
            return None
        try:
            v = Decimal(str(value))
            if v.is_finite():
                return v
        except InvalidOperation:
            pass
        return date.fromisoformat(str(value))
    try:
        if not actual or not expected or len(actual)>MAX_ROWS or len(actual)!=len(expected):
            return False
        return all(len(a)==len(b) and [cell(x) for x in a]==[cell(x) for x in b]
                   for a,b in zip(actual,expected))
    except (ValueError,TypeError,InvalidOperation):
        return False


def permitted_result(sql, source):
    # Post-execution check on the Genie attachment. We never run generated SQL ourselves.
    q=sql.lower().replace(chr(96),"").strip().removesuffix(";")
    refs=re.findall(r"\b\w+\.\w+\.\w+\b",q)
    return (q.startswith(("select","with")) and set(refs)=={source}
            and not re.search(r";|--|/\*|\b(insert|update|delete|alter|create|drop|merge|grant|execute|call|read_files|ai_query|http_request)\b",q))


def query(client, warehouse, sql, values=None):
    from databricks.sdk.service.sql import StatementParameterListItem
    args=[StatementParameterListItem(name=k,value=str(v)) for k,v in (values or {}).items()]
    api=client.statement_execution
    response=api.execute_statement(warehouse_id=warehouse,statement=sql,parameters=args or None,
                                   wait_timeout="30s",row_limit=MAX_ROWS+1)
    for _ in range(20):
        status=response.status.state.value
        if status=="SUCCEEDED":
            if response.manifest and response.manifest.truncated:
                raise Blocked(502,"The result exceeded the row limit.")
            return (response.result.data_array or []) if response.result else []
        if status not in ("PENDING","RUNNING"):
            raise RuntimeError(str(response.status.error)[:450])
        time.sleep(2)
        response=api.get_statement(response.statement_id)
    raise TimeoutError("Reference SQL timed out")


class Live:
    mode="live"

    def __init__(self, client, space, warehouse):
        self.client,self.space,self.warehouse=client,space,warehouse

    def sql(self, statement, values=None):
        return query(self.client,self.warehouse,statement,values)

    def status(self):
        rows=self.sql(STATUS_SQL)
        if len(rows)!=1:
            raise Blocked(503,"Missing pipeline state.")
        return rows[0]

    def generate(self, prompt, case, conversation):
        api=self.client.genie
        timeout=timedelta(seconds=100)
        if conversation:
            msg=api.create_message_and_wait(self.space,conversation,prompt,timeout=timeout)
        else:
            msg=api.start_conversation_and_wait(self.space,prompt,timeout=timeout)
        items=[a for a in msg.attachments or [] if a.query]
        if len(items)!=1:
            raise Blocked(502,"Expected one SQL result.")
        a=items[0]
        response=api.get_message_attachment_query_result(
            self.space,msg.conversation_id,msg.message_id,a.attachment_id).statement_response
        if not response or not response.result or (response.manifest and response.manifest.truncated):
            raise Blocked(502,"Missing or incomplete SQL result.")
        return msg.conversation_id,a.query.query or "",response.result.data_array or []


class Mock:
    mode="mock"

    def status(self):
        return ["SUCCESS","1","4","0","2024-07-02","true","fixture"]

    def sql(self, statement, values=None):
        # Fixed artificial rows for client development. Never used as reference for a cloud answer.
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE gold_city_day(city_id,business_date,split,daytime_hours,daytime_stockouts,
                    observed_hours,stockout_hours,normalized_sales);
                INSERT INTO gold_city_day VALUES (3,'2024-06-25','train',16,2,24,3,1.5),
                    (0,'2024-06-26','eval',16,4,24,4,2),(12,'2024-07-02','eval',32,4,48,7,3);
                CREATE TABLE gold_features(store_id,product_id,city_id,business_date,split,out_hours,stockout_spike,samples_7);
                INSERT INTO gold_features VALUES (1,4,3,'2024-06-25','train',2,NULL,0),
                    (2,4,0,'2024-06-26','eval',4,1,7),(3,5,12,'2024-07-02','eval',4,1,7),
                    (3,4,12,'2024-07-02','eval',0,0,7);
                CREATE TABLE forecast_scorecard(split,scored,seasonal_mae,rolling_mae,seasonal_wape);
                INSERT INTO forecast_scorecard VALUES ('eval',3,0.5,0.3,0.25);
            """)
            sql=statement.replace(SCHEMA+".","").replace("CAST(:day AS DATE)",":day")
            return [list(r) for r in db.execute(sql,values or {}).fetchall()]

    def generate(self,prompt,case,conversation):
        return conversation or secrets.token_hex(12),case.sql,self.sql(case.sql)


def from_environment():
    mode=os.getenv("GENIE_MODE","mock")
    if mode=="mock":
        if os.getenv("APP_ENV")=="production":
            raise RuntimeError("Production must use an authenticated live Genie reader")
        return Mock()
    if mode!="live" or len(os.getenv("APP_KEY",""))<32:
        raise RuntimeError("Live Genie requires an application key and explicit mode")
    from databricks.sdk import WorkspaceClient
    host=os.environ["DATABRICKS_HOST"].rstrip("/")
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise RuntimeError("Invalid workspace origin")
    identity=os.environ["GENIE_READER"].casefold()
    space=os.environ["GENIE_SPACE_ID"]
    warehouse=os.environ["GENIE_WAREHOUSE_ID"]
    client=WorkspaceClient(host=host,auth_type="databricks-cli")
    user=client.current_user.me()
    if (user.user_name.casefold()!=identity or not user.groups
            or any((g.display or "").casefold()=="admins" for g in user.groups)
            or client.genie.get_space(space).warehouse_id!=warehouse):
        raise RuntimeError("Use the configured non-admin Genie reader")
    return Live(client,space,warehouse)


class Assistant:
    def __init__(self,backend,cache="data/retail_docs.db"):
        self.backend=backend
        self.docs=index(KNOWLEDGE,cache)
        self.sessions={}
        self.lock=threading.Lock()
        self.times=deque()

    def ask(self,question,session=None):
        if not self.lock.acquire(blocking=False):
            raise Blocked(429,"One request is already running.")
        start=time.monotonic()
        outcome="error"
        i=None
        try:
            while self.times and self.times[0]<start-60:
                self.times.popleft()
            if len(self.times)>=10:
                raise Blocked(429,"Try again in one minute.")
            self.times.append(start)
            self.sessions={k:v for k,v in self.sessions.items() if v[0]>start}
            if session and session not in self.sessions:
                raise Blocked(409,"Session expired. Start a new conversation.")
            _,previous,remote,turns=self.sessions.get(session,(0,None,None,0))
            if turns>=8:
                raise Blocked(409,"Start a new conversation after eight turns.")
            i,prompt=classify(question,previous)
            case=CASES[i]
            before=self.backend.status()
            check_pipeline(before)
            check_quality(before)
            expected=self.backend.sql(case.sql)
            cid,sql,rows=self.backend.generate(prompt,case,remote)
            if remote and cid!=remote:
                raise Blocked(502,"Conversation mismatch.")
            if (not permitted_result(sql,case.source) or not evidence_equal(rows,expected)
                    or any(len(row)!=len(case.columns) for row in expected)):
                raise Blocked(502,"Answer could not be verified against the approved KPI.")
            if self.backend.status()!=before:
                raise Blocked(503,"Pipeline changed during this answer.")
            topic="forecast" if case.source==SCORE else "spike" if "spike" in case.sql else "availability"
            docs=search(case.question,self.docs,topic)
            handle=secrets.token_urlsafe(32)
            self.sessions.pop(session,None)
            self.sessions[handle]=(time.monotonic()+900,i,cid,turns+1)
            outcome="verified" if self.backend.mode=="live" else "mock"
            return dict(session=handle,mode=self.backend.mode,question=case.question,
                        rows=[dict(zip(case.columns,r)) for r in expected],source=case.source,
                        batch=before[1],last_date=before[4],docs=docs,
                        trace=["pipeline_monitoring","data_quality","reference_sql","genie","answer_check","rag_knowledge"],
                        follow_up=FOLLOW if i in EVAL_PAIR else "And for City 12?" if i in CITY_PAIR else None)
        except Blocked as e:
            outcome=str(e.code)
            if session and e.code>=500:
                self.sessions.pop(session,None)
            raise
        except Exception as exc:
            self.sessions.pop(session,None)
            raise Blocked(504 if isinstance(exc, TimeoutError) else 503,"Analytics unavailable. Start a new conversation.") from None
        finally:
            self.lock.release()
            LOG.info("mode=%s case=%s status=%s ms=%d", self.backend.mode,i,outcome,1000*(time.monotonic()-start))
