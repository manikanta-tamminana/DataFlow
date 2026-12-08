"""DataFlow HTTP application and request telemetry."""

import json
import logging
import time
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from app.api.routes import router
from app.core.config import settings
from app.db.session import Base, engine
from app.models import warehouse  # noqa: F401

logging.basicConfig(level=logging.INFO, format="%(message)s")
request_logger = logging.getLogger("dataflow.http")
Base.metadata.create_all(bind=engine)
app = FastAPI(
    title="DataFlow API",
    version="1.1.0",
    description="E-commerce data engineering platform API",
)


@app.exception_handler(RequestValidationError)
async def safe_validation_error(_request: Request, exc: RequestValidationError):
    """Do not echo submitted values (which can contain secrets) into 422 responses."""
    return JSONResponse(
        status_code=422,
        content={
            "detail": [
                {
                    "location": error.get("loc", []),
                    "message": error.get("msg", "Invalid input"),
                    "type": error.get("type", "value_error"),
                }
                for error in exc.errors()
            ]
        },
    )


app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in settings.cors_origins.split(",")],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-DataFlow-Admin-Key"],
)


@app.middleware("http")
async def request_telemetry(request: Request, call_next):
    started = time.monotonic()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        request_logger.info(
            json.dumps(
                {
                    "event": "http_request",
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": status_code,
                    "duration_ms": round((time.monotonic() - started) * 1000, 2),
                }
            )
        )


app.include_router(router)
