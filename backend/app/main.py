"""FastAPI application for Smart Energy Gold data."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from app.routers.dashboard import dashboard, router
from app.services.delta_service import DeltaReadError

app = FastAPI(
    title="Smart Energy Dashboard",
    version="1.0.0",
    description="Read-only Gold snapshots. Stream represents historical replay.",
)

app.include_router(router)
app.include_router(dashboard)


@app.exception_handler(DeltaReadError)
async def delta_error_handler(request: Request, exc: DeltaReadError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "Gold data unavailable"})


# Prometheus monitoring
Instrumentator().instrument(app).expose(
    app,
    endpoint="/metrics",
    include_in_schema=False,
)
