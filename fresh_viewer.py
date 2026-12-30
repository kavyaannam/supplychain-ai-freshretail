"""Loopback viewer for the private FreshRetailNet snapshot only."""
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware

snapshot = Path(__file__).parent / "data" / "fresh.html"
app = FastAPI(openapi_url=None)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])


@app.get("/")
def dashboard():
    return FileResponse(snapshot, headers={"Cache-Control":"no-store","X-Frame-Options":"DENY",
                                           "Referrer-Policy":"no-referrer"})
