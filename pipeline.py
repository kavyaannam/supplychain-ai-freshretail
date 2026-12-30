"""Bounded local CSV ingestion. Each source is a new immutable batch."""
import time, csv
import hashlib
import json
import math
import sqlite3
import sys
from pathlib import Path
from itertools import islice

FIELDS = "Semana Agencia_ID Canal_ID Ruta_SAK Cliente_ID Producto_ID Venta_uni_hoy Venta_hoy Dev_uni_proxima Dev_proxima Demanda_uni_equil".split()
DDL = """
create table if not exists batches(id text primary key, source text, loaded text default current_timestamp, header text, accepted int default 0, rejected int default 0);
create table if not exists timing(batch text primary key, duration_ms real);
create table if not exists bronze(batch text,line int,raw text,error text);
create view if not exists quarantine as select * from bronze where error is not null;
create table if not exists silver(week int,agency int,channel int,route int,client int,product int,sold int,revenue real,returned int,credit real,demand int,batch text, primary key(week,agency,channel,route,client,product));
create view if not exists dim_product as select distinct product from silver;
create view if not exists dim_route as select distinct agency,route from silver;
create view if not exists gold as select week,agency,route,product,sum(sold) sold,sum(returned) returned,sum(demand) demand from silver group by week,agency,route,product;
"""

def ingest(path, db, limit=50000):
    started=time.perf_counter()
    if not 1 <= limit <= 100000:
        raise ValueError("Local sample limit exceeded")
    with open(path, encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        if next(reader) != FIELDS:
            raise ValueError("Unexpected train.csv schema")
        rows = list(islice(reader, limit))
    if not rows:
        raise ValueError("Empty input")
    key = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    with sqlite3.connect(db) as con:
        con.executescript(DDL)
        if con.execute("insert or ignore into batches(id,source,header) values(?,?,?)",
                       (key,Path(path).name,json.dumps(FIELDS))).rowcount:
            ok = 0
            for line,row in enumerate(rows,2):
                error = None
                try:
                    if len(row)!=11:
                        raise ValueError("width")
                    values = [float(x) if i in (7,9) else int(x) for i,x in enumerate(row)]
                    if any(not math.isfinite(x) or x<0 or x>10**12 for x in values):
                        raise ValueError("range")
                    con.execute("insert into silver values(?,?,?,?,?,?,?,?,?,?,?,?)",(*values,key))
                    ok += 1
                except sqlite3.IntegrityError:
                    error = "duplicate or conflicting grain"
                except (ValueError, OverflowError):
                    error = "invalid numeric or missing field"
                con.execute("insert into bronze values(?,?,?,?)",(key,line,json.dumps(row),error))
            con.execute("insert into timing values(?,?)",(key,round(1000*(time.perf_counter()-started),2)))
            con.execute("update batches set accepted=?, rejected=? where id=?",(ok,len(rows)-ok,key))
        return con.execute("select source,accepted,rejected,min(week),max(week),count(distinct product) from batches left join silver on batch=id where id=? group by id",(key,)).fetchone()

if __name__=="__main__":
    Path("data").mkdir(exist_ok=True)
    print(ingest(*(sys.argv[1:] or ["fixtures/demo.csv","data/demo.db"])))
