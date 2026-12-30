"""Local interactive test. Use a separate history database."""
import threading
import time
from pathlib import Path
import uvicorn
from playwright.sync_api import sync_playwright
import app
import sqlite3
import tempfile

if app.db != "data/control.db":
    raise RuntimeError("Public demo screenshots require the default synthetic fixture")
Path("docs").mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
    app.audit=str(Path(folder)/"audit.db")
    with sqlite3.connect(app.audit) as c:
        c.execute("create table history(id text,created text,body text,status text,reviewed text)")
    server=uvicorn.Server(uvicorn.Config(app.app,host="127.0.0.1",port=8764,log_level="warning"))
    threading.Thread(target=server.run,daemon=True).start()
    for _ in range(50):
        if server.started:
            break
        time.sleep(.1)
    assert server.started
    with sync_playwright() as pw:
        b=pw.chromium.launch(channel="msedge",headless=True)
        p=b.new_page(viewport={"width":1360,"height":900})
        p.set_default_timeout(5000)
        p.on("pageerror",lambda e:print(e))
        p.goto("http://127.0.0.1:8764")
        p.get_by_text("442",exact=True).wait_for()
        p.screenshot(path="docs/tower.png",full_page=True)
        p.locator("select").first.select_option("21")
        p.locator("strong").filter(has_text="235").wait_for()
        p.get_by_text("Investigate product",exact=False).first.click()
        p.get_by_text("Approve",exact=True).wait_for()
        p.screenshot(path="docs/copilot.png",full_page=True)
        p.get_by_text("Reject",exact=True).click()
        p.get_by_text("rejected",exact=False).first.wait_for()
        p.get_by_text("Data observatory",exact=True).click()
        p.get_by_text("Quarantined",exact=True).wait_for()
        p.get_by_text("Evaluation center",exact=True).click()
        p.get_by_text("Case traces",exact=True).wait_for()
        p.set_viewport_size({"width":390,"height":860})
        p.get_by_text("Control tower",exact=True).click()
        p.locator("strong").filter(has_text="235").wait_for()
        assert p.evaluate("document.documentElement.scrollWidth<=innerWidth")
        b.close()
    server.should_exit=True
    print("Browser checks passed")
