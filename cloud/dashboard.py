"""Build a standalone internal snapshot from validated Delta city-day rows."""
import json
from pathlib import Path
import re
import sys


def render(host):
    from load_fresh import verified_rows
    verified_rows()
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Expected a Free Edition origin")
    root=Path("data")
    report=json.loads((root/"fresh_etl.json").read_text())
    report["genie"]=json.loads((root/"genie_fresh.json").read_text())
    report["snowflake"]=json.loads((root/"snowflake_verified.json").read_text())
    if not re.fullmatch("[0-9a-f]{32}",report["genie"]["space"]):
        raise ValueError("Unexpected space ID")
    report["url"]=host+"/genie/rooms/"+report["genie"]["space"]
    html=Path("fresh.html").read_text(encoding="utf8")
    (root/"fresh.html").write_text(html.replace("__DATA__",json.dumps(report).replace("<","\\u003c")),encoding="utf8")


if __name__=="__main__":
    render(sys.argv[1].rstrip("/"))
