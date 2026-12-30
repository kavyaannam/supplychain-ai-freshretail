"""Build a local comparison of retail trial questions, results and reviewed SQL."""
from datetime import date
from decimal import Decimal, InvalidOperation
from html import escape
import json
from pathlib import Path
import re

from cloud.check_trials import reconcile
from cloud.complex_trials import TRIALS
from genie_eval import summarize
from genie_service import evidence_equal, permitted_result


def safe_cell(value):
    raw=str(value)
    try:
        number=Decimal(raw)
        if number.is_finite() and len(raw)<32 and abs(number)<10**15 and number.as_tuple().exponent>=-15:
            return format(number,",f")
    except InvalidOperation:
        pass
    try:
        return date.fromisoformat(raw).isoformat()
    except ValueError:
        return "Withheld"


def values(rows):
    return " · ".join(" / ".join(safe_cell(c) for c in row) for row in rows) if rows else "No result"


def display_sql(sql,source):
    if not permitted_result(sql,source) or re.search(
            r"@|://|\b(?:token|secret|password|current_user)\b|[a-f0-9]{24,}|\d{12,}",sql,re.I):
        return "Withheld"
    return escape("\n".join(line.rstrip() for line in sql.splitlines()))


def report_html(report,baseline):
    reconcile(report,baseline)
    rows=report["results"]
    stats=summarize(rows)
    blocks=[]
    for i,((title,case),row) in enumerate(zip(TRIALS,rows),1):
        actual=row.get("actual",[])
        permitted=permitted_result(row.get("generated",""),case.source)
        same=evidence_equal(actual,row["expected"])
        valid=permitted and same and row["sql_success"]
        if row["id"]!=i or valid!=row["correct"]:
            raise ValueError("Review saved trial evidence")
        status="Match" if valid else "Review"
        seconds=row.get("response_ms",0)/1000
        result=values(actual) if permitted else "Withheld"
        reason=("All ordered results agree." if valid else
                "No usable SQL result." if not row["sql_success"] else
                "The generated statement did not pass the expected source check." if not permitted else
                "The returned values, number of columns or order differed.")
        columns=" / ".join(col.replace("_"," ") for col in case.columns)
        blocks.append(f"""
        <details data-status="{status}" data-section="{'cities' if i<=8 else 'products' if i<=13 else 'sales'}">
          <summary>
            <span class="ordinal">{i:02}</span><span><b>{escape(title)}</b>
            <span class="prompt">{escape(case.question)}</span></span>
            <span class="lat">{f'{seconds:.2f} s' if seconds else '—'}</span>
            <span class="flag {status}">{status}</span>
          </summary>
          <div class="answers">
            <small>Requested columns &nbsp;·&nbsp; {escape(columns)}</small>
            <div class="compare"><div><small>Genie result</small><p>{escape(result)}</p></div>
            <div><small>Reference SQL</small><p>{escape(values(row["expected"]))}</p></div></div>
            <p>{reason} The reference also matched the local Parquet calculation.</p>
            <details class="query"><summary>Inspect Genie SQL</summary><pre>{display_sql(row.get('generated',''),case.source)}</pre></details>
            <details class="query"><summary>Inspect reference SQL</summary><pre>{escape(case.sql)}</pre></details>
          </div>
        </details>""")
    return HEAD+f"""
    <div class="eyebrow">FRESHRETAILNET-50K &nbsp; / &nbsp; {escape(report["started"][:10])} UTC</div>
    <h1>Retail Operations Analyst</h1>
    <p class="lead">Sixteen new business questions, each asked once in a fresh Databricks Genie conversation.</p>
    <div class="cards">
      <div><small>Strict matches</small><strong>{stats["correct"]} / {len(rows)}</strong></div>
      <div><small>SQL results returned</small><strong>{stats["sql_success"]} / {len(rows)}</strong></div>
      <div><small>Median response</small><strong>{stats["median_ms"]/1000:.2f} s</strong></div>
      <div><small>95th percentile</small><strong>{stats["p95_ms"]/1000:.2f} s</strong></div>
    </div>
    <h2>Question review</h2>
    <p>Expand a question to compare answers. Evaluation covers June 26 through July 2, 2024.
    Daytime covers 06:00 through 21:59. Sales are normalized quantities.</p>
    <nav><button data-filter="all" aria-pressed="true">All 16</button>
    <button data-filter="cities">Cities &amp; trends</button>
    <button data-filter="products">Stores &amp; SKUs</button>
    <button data-filter="sales">Forecasts &amp; sales</button>
    <button data-filter="Review">Review ({len(rows)-stats["correct"]})</button>
    <button id="expand">Expand results</button></nav>
    <p id="empty" hidden>No questions in this group need review.</p>
    <section>{''.join(blocks)}</section>
    <footer><b>How to interpret these results</b>
    <p>The trial uses the live Genie API without adding questions to the agent configuration.
    A match requires the expected source and the same values, number of columns and row order as the reference SQL.
    Only numeric and date results are displayed. A review flag can reflect a format or source difference.
    The comparison checks the result table, not the prose or whether every intermediate step was correct.</p>
    <p>Latency measures the Genie request through retrieval of the SQL result. It excludes the reference query,
    local calculation and time between prompts. The 95th percentile uses nearest rank and is the maximum for 16 observations.
    These selected questions do not establish performance on arbitrary prompts.</p>
    <p>Source credit · Dingdong-Inc, FreshRetailNet-50K, CC BY 4.0. Derived retail metrics and forecast errors.</p>
    </footer>"""+TAIL


HEAD="""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Retail Operations Analyst · 16 live Genie trials</title>
<style>
*{box-sizing:border-box}body{margin:0;border-top:6px solid #06775f;background:#f4f6f7;color:#18304a;font:16px/1.5 system-ui,sans-serif}
main{max-width:1120px;margin:auto;padding:44px 28px}h1{font-size:clamp(30px,4vw,48px);letter-spacing:-1.5px;margin:.2em 0}
.eyebrow,small{color:#146455;font-size:12px;font-weight:700;letter-spacing:.06em;text-transform:uppercase}
.lead{font-size:18px;color:#455e73;margin-top:4px}.cards,.compare{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:28px 0}
.cards div{background:#17354d;color:white;border-radius:10px;padding:20px}.cards small{color:#a9dfd4}
strong{display:block;font-size:28px;margin-top:4px;font-variant-numeric:tabular-nums}
h2{margin:28px 0 0}p{margin:6px 0 14px}nav{display:flex;flex-wrap:wrap;gap:8px;padding:8px 0 18px}
button{font:inherit;font-size:14px;padding:8px 14px;border:1px solid #bbcbd6;background:white;color:#163854;border-radius:18px;cursor:pointer}
button[aria-pressed=true]{background:#0a725d;color:white;border-color:#0a725d}#expand{margin-left:auto}
section>details{background:white;border:1px solid #dce4e8;margin-bottom:10px;border-radius:10px;overflow:hidden}
section>details>summary{display:grid;grid-template-columns:32px 1fr 82px 76px;gap:14px;padding:18px;cursor:pointer;align-items:start}
section>details>summary:hover{background:#f8fbfb}.ordinal,.lat{font-variant-numeric:tabular-nums;color:#577082;font-size:14px}
.ordinal:before{content:'+';margin-right:3px}details[open]>summary>.ordinal:before{content:'−'}
.prompt{display:block;font-size:14px;color:#415a70;margin-top:3px}.flag{font-weight:700;font-size:13px;text-align:center;border-radius:5px;padding:4px}
.Match{background:#e0f5ed;color:#076248}.Review{background:#fff0d9;color:#86420b}
.answers{padding:14px 24px;background:#f1f8f7}.compare{grid-template-columns:repeat(2,1fr);margin:10px 0;gap:22px}
.compare p{font-variant-numeric:tabular-nums;font-weight:600;overflow-wrap:anywhere}.query summary{cursor:pointer}
pre{white-space:pre-wrap;overflow-wrap:anywhere;color:#24465d}footer{font-size:14px;color:#455e73;padding-top:24px}
@media(max-width:720px){main{padding:24px 12px}.cards{grid-template-columns:1fr 1fr}.cards div{padding:12px}strong{font-size:22px}
section>details>summary{grid-template-columns:36px 1fr 65px;gap:6px;padding:14px}.flag{grid-column:3}.lat{grid-column:2;grid-row:2}.compare{display:block}}
@media print{nav{display:none}section>details{break-inside:avoid}}
</style><main>
<nav aria-label="Project"><a href="index.html" style="color:#006958;font-weight:650">← Project overview</a> &nbsp; <a href="architecture.svg" style="color:#006958">Architecture diagram</a></nav>"""

TAIL="""</main><script>
const records=[...document.querySelectorAll('section>details')],filters=document.querySelectorAll('[data-filter]');
filters.forEach(btn=>btn.onclick=()=>{
 const f=btn.dataset.filter;
 filters.forEach(b=>b.setAttribute('aria-pressed',String(b===btn)));
 records.forEach(r=>r.hidden=!(f==='all'||r.dataset.section===f||r.dataset.status===f));
 document.querySelector('#empty').hidden=records.some(r=>!r.hidden);
 toggle.disabled=records.every(r=>r.hidden);
 toggle.textContent=records.some(r=>!r.hidden&&!r.open)?'Expand results':'Collapse results';
});
const toggle=document.querySelector('#expand');
toggle.onclick=()=>{
 const open=records.some(r=>!r.hidden&&!r.open);
 records.forEach(r=>{if(!r.hidden)r.open=open});
 toggle.textContent=open?'Collapse results':'Expand results';
};
</script></html>"""


if __name__=="__main__":
    results=json.loads(Path("data/complex_trials.json").read_text())
    baseline=json.loads(Path("data/trial_baseline.json").read_text())
    Path("docs/genie_trials.html").write_text(report_html(results,baseline),encoding="utf8")
