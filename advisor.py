"""Optional constrained model selection. No data, prompts or credentials leave by default."""
import os
from typing import Literal
from urllib.parse import urlsplit
import httpx
from pydantic import BaseModel, ConfigDict

class Selection(BaseModel):
    model_config=ConfigDict(extra="forbid")
    choice: Literal["timing","reasons","stock","coverage","abstain"]

OPTIONS={
    "timing":"Review delivery timing against earlier sales.",
    "reasons":"Request reason codes and inspect the affected routes.",
    "stock":"Confirm on-hand inventory and open orders before replenishment.",
    "coverage":"Check whether customer coverage changed.",
    "abstain":""
}

def recommend(state,post=None):
    topic=state["topic"]
    allowed=["timing","reasons"] if topic in ("returns","route") else ["stock","coverage"]
    if not state["docs"] or not any(state["rows"].values()):
        return dict(action="",advisor="insufficient evidence")
    default=dict(action=OPTIONS[allowed[0]],advisor="local rule")
    if os.getenv("ENABLE_BILLED_ADVISOR")!="yes":
        return default
    url=os.getenv("AZURE_CHAT_URL","")
    parts=urlsplit(url)
    if parts.scheme!="https" or not (parts.hostname or "").endswith(".openai.azure.com") or parts.username or parts.password:
        return dict(action="",advisor="invalid configuration")
    # Only aggregated metrics and reviewed procedure IDs. No free text from users or documents.
    facts={k:[{a:b for a,b in r.items() if a not in ("product","agency","route")} for r in rows[:3]]
           for k,rows in state["rows"].items()}
    payload=dict(model=os.getenv("AZURE_DEPLOYMENT"),messages=[
        dict(role="system",content="Choose one review step justified by these aggregates. Abstain if uncertain. Return JSON with only the key choice."),
        dict(role="user",content=str((facts,[d["source"] for d in state["docs"]],{k:OPTIONS[k] for k in allowed+["abstain"]})))],
        response_format={"type":"json_object"},max_completion_tokens=100)
    try:
        response=(post or httpx.post)(url,json=payload,headers={"api-key":os.environ["AZURE_API_KEY"]},timeout=8)
        response.raise_for_status()
        body=response.json()
        choice=Selection.model_validate_json(body["choices"][0]["message"]["content"]).choice
        return dict(action=OPTIONS[choice] if choice in allowed else "",advisor="model",tokens=int(body["usage"]["total_tokens"]))
    except (httpx.HTTPError,KeyError,IndexError,TypeError,ValueError):
        return dict(action="",advisor="unavailable")
