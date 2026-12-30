"""Opt-in browser test for the locally rendered FreshRetailNet snapshot."""
from pathlib import Path
from playwright.sync_api import sync_playwright


with sync_playwright() as driver:
    browser=driver.chromium.launch(channel="msedge",headless=True)
    page=browser.new_page(viewport={"width":1440,"height":1040})
    page.set_default_timeout(5000)
    page.goto(Path("data/fresh.html").resolve().as_uri())
    page.get_by_text("19.75%",exact=True).first.wait_for()
    assert page.locator("#chart circle").count()==97
    assert page.locator("#cities button").first.inner_text().startswith("City 3 ")
    page.screenshot(path="docs/fresh.png",full_page=True)
    page.locator("#rank").select_option("out")
    page.locator("#cities button").first.click()
    assert page.locator("#city").input_value()=="0"
    page.locator("#reset").click()
    page.locator("#split").select_option("eval")
    assert page.locator("#chart circle").count()==7
    assert "8,400,000" in page.locator("#coverage").inner_text()
    page.locator("#measure").select_option("sales")
    assert "normalized sales" in page.locator("#insight").inner_text()
    page.locator("summary").first.click()
    assert page.locator("#checks").inner_text().count("Pass")==2
    page.set_viewport_size({"width":390,"height":860})
    assert page.evaluate("document.documentElement.scrollWidth<=innerWidth")
    browser.close()
    print("Fresh dashboard checks passed")
