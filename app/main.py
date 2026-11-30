import logging
import os
import traceback

import pyodbc
from fastapi import FastAPI, Request
from fastapi.exceptions import HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.db import FabricConnectionError
from app.routers import ai, auth, p2p

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("procure2pay")

app = FastAPI(title="Procure2Pay API (Microsoft Fabric)", version="1.0.0")

_default_origins = "http://localhost:5173,http://localhost:5174,http://localhost:5175,http://localhost:3000"
_origins = [
    o.strip()
    for o in os.getenv("ALLOWED_ORIGINS", _default_origins).split(",")
    if o.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth.router)
app.include_router(p2p.router)
app.include_router(ai.router)

_DEBUG = os.getenv("P2P_DEBUG", os.getenv("ORDERLENS_DEBUG", "false")).strip().lower() in {"1", "true", "yes"}


def _translate_fabric_error(msg: str) -> JSONResponse:
    """Map Fabric / ODBC errors to the same client-facing messages the
    Snowflake reference produces for its equivalents."""
    lowered = msg.lower()
    if "invalid object name" in lowered or "could not find stored procedure" in lowered:
        return JSONResponse(
            status_code=500,
            content={
                "detail": (
                    "A Procure2Pay object is missing. Deploy the Fabric SQL layer first "
                    "(information-mart views, app tables in sql/fabric/, stored procedures). "
                    "Details: " + msg
                )
            },
        )
    if "24559" in lowered or "dml statements are not supported" in lowered:
        return JSONResponse(
            status_code=503,
            content={
                "detail": (
                    "This table is a Lakehouse table behind a read-only SQL analytics endpoint. "
                    "Set the matching ONELAKE_*_PATH so writes go to OneLake, or create the "
                    "table in the Warehouse. Details: " + msg
                )
            },
        )
    if "login failed" in lowered or "cannot open server" in lowered:
        return JSONResponse(
            status_code=503,
            content={"detail": "Could not authenticate to Fabric. Check the managed identity / service principal and its Warehouse permissions."},
        )
    if "capacity" in lowered and ("throttl" in lowered or "exceeded" in lowered or "paused" in lowered):
        return JSONResponse(
            status_code=503,
            content={"detail": "Fabric capacity is paused or throttled. Ask your admin to resume or scale the capacity."},
        )
    return JSONResponse(status_code=503, content={"detail": msg})


@app.exception_handler(FabricConnectionError)
async def handle_fabric_connection_error(request: Request, exc: FabricConnectionError):
    logger.error("Fabric error on %s: %s", request.url.path, exc)
    return _translate_fabric_error(str(exc))


@app.exception_handler(pyodbc.Error)
async def handle_pyodbc_error(request: Request, exc: pyodbc.Error):
    logger.exception("Unhandled pyodbc.Error on %s", request.url.path)
    return _translate_fabric_error(str(exc))


@app.exception_handler(RuntimeError)
async def handle_runtime_error(request: Request, exc: RuntimeError):
    logger.exception("Unhandled RuntimeError on %s", request.url.path)
    msg = str(exc)
    if "Fabric connection details missing" in msg or "Azure OpenAI is not configured" in msg:
        return JSONResponse(status_code=503, content={"detail": msg})
    return JSONResponse(status_code=500, content={"detail": msg})


@app.exception_handler(Exception)
async def handle_any_error(request: Request, exc: Exception):
    logger.exception("Unhandled error on %s", request.url.path)
    content = {"detail": str(exc) or type(exc).__name__}
    if _DEBUG:
        content["traceback"] = traceback.format_exc().splitlines()[-15:]
    return JSONResponse(status_code=500, content=content)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "app": "ProcureSpendIQ",
        "backend": "fabric",
        "static": bool(_static_dir),
        "static_dir": _static_dir,
        "database": os.getenv("FABRIC_DATABASE", ""),
        "schema": os.getenv("FABRIC_SCHEMA", "INFORMATION_MART"),
        "agent_schema": os.getenv("FABRIC_AGENT_SCHEMA", os.getenv("P2P_AGENT_SCHEMA", "P2P_AGENT")),
    }


@app.get("/health/fabric")
def health_fabric():
    """Round-trip a trivial query so connection problems surface here."""
    from app.db import run_query

    run_query("SELECT 1 AS ok")
    return {"status": "ok", "backend": "fabric"}


def _resolve_static_dir() -> str | None:
    """Find the frontend build dir for Azure (/home/site/wwwroot/static) and local runs."""
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.normpath(os.path.join(here, "..", "static")),
        os.path.normpath(os.path.join(os.getcwd(), "static")),
        "/home/site/wwwroot/static",
    ]
    for path in candidates:
        if os.path.isfile(os.path.join(path, "index.html")):
            return path
    return None


_static_dir = _resolve_static_dir()
if _static_dir:
    _assets = os.path.join(_static_dir, "assets")
    if os.path.isdir(_assets):
        app.mount("/assets", StaticFiles(directory=_assets), name="assets")


@app.get("/")
def spa_index():
    if _static_dir:
        index = os.path.join(_static_dir, "index.html")
        if os.path.isfile(index):
            return FileResponse(index)
    return JSONResponse(
        status_code=404,
        content={"detail": "Frontend not deployed (static/index.html missing)"},
    )


@app.exception_handler(404)
async def spa_fallback(request: Request, exc: HTTPException):
    path = request.url.path
    if path.startswith("/api") or path.startswith("/health"):
        return JSONResponse(status_code=404, content={"detail": "Not found"})
    if _static_dir:
        index = os.path.join(_static_dir, "index.html")
        if os.path.isfile(index):
            return FileResponse(index)
    return JSONResponse(status_code=404, content={"detail": "Not found"})
