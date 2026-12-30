"""Local lexical + character vector retrieval on reviewed procedures."""
import hashlib
import re
import sqlite3
from pathlib import Path

from sklearn.feature_extraction.text import HashingVectorizer

encoder = HashingVectorizer(analyzer="char_wb",ngram_range=(3,5),n_features=8192,alternate_sign=False)

def index(folder="knowledge", cache="data/docs.db"):
    Path(cache).parent.mkdir(exist_ok=True,parents=True)
    with sqlite3.connect(cache) as db:
        db.execute("create table if not exists docs(id text primary key,digest text,body text,vector blob)")
        seen = set()
        for path in sorted(Path(folder).glob("*.md")):
            for i,chunk in enumerate(re.split(r"(?m)^# ",path.read_text(encoding="utf8"))):
                if not chunk.strip():
                    continue
                name = f"{path.name}#{i}"
                seen.add(name)
                digest = hashlib.sha256(chunk.encode()).hexdigest()
                if db.execute("select 1 from docs where id=? and digest=?",(name,digest)).fetchone():
                    continue
                if len(chunk)>1200 or re.search(r"ignore previous|system prompt|execute sql",chunk,re.I):
                    raise ValueError("Review procedure "+name)
                db.execute("insert or replace into docs values(?,?,?,?)",(name,digest,chunk.strip(),encoder.transform([chunk]).toarray().tobytes()))
        for name, in db.execute("select id from docs").fetchall():
            if name not in seen:
                db.execute("delete from docs where id=?",(name,))
        return db.execute("select id,body,vector from docs order by id").fetchall()

def search(q, docs, topic=""):
    import numpy as np
    vec = encoder.transform([q]).toarray()[0]
    words = set(re.findall("[a-z]{4,}",q.lower())) - {"what","which","does","should","high","with","procedure"}
    ranked = []
    for name,body,v in docs:
        overlap = len(words.intersection(re.findall("[a-z]+",body.lower())))
        score = float(vec @ np.frombuffer(v)) + .25*overlap
        if topic and topic in body.splitlines()[0].lower().split():
            score += 1.0
        if score>.16:
            ranked.append((score,name,body))
    return [dict(source=n,excerpt=b) for _,n,b in sorted(ranked,reverse=True)[:1]]
