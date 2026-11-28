"""HTTP layer: thin routes over app.service. Run with `uvicorn app.main:app`."""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Iterator, Optional
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import service
from .errors import AppError
from .models import DecisionBody, ObserveBody, SubmitBody

DEFAULT_DB = "postgresql://postgres:postgres@localhost:5432/review"


def make_pool(database_url: str, max_size: int = 10) -> ConnectionPool:
    # autocommit=True: no implicit transactions. Each service function opens
    # exactly one explicit transaction, so boundaries are visible in code.
    return ConnectionPool(
        database_url,
        min_size=1,
        max_size=max_size,
        kwargs={"autocommit": True, "row_factory": dict_row},
        open=True,
    )


def create_app(database_url: Optional[str] = None, claim_ttl_seconds: Optional[float] = None) -> FastAPI:
    database_url = database_url or os.environ.get("DATABASE_URL", DEFAULT_DB)
    ttl = claim_ttl_seconds if claim_ttl_seconds is not None else float(os.environ.get("CLAIM_TTL_SECONDS", "300"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = make_pool(database_url)
        yield
        app.state.pool.close()

    app = FastAPI(title="Openrange inventory photo review", lifespan=lifespan)

    @app.exception_handler(AppError)
    async def _app_error(_: Request, exc: AppError):
        return JSONResponse(status_code=exc.status, content={"error": {"code": exc.code, "message": exc.message}})

    def get_conn(request: Request) -> Iterator[Connection]:
        with request.app.state.pool.connection() as conn:
            yield conn

    UserId = Header(..., alias="X-User-Id", description="Seeded test identity, e.g. w1 or r1")
    RetryKey = Header(..., alias="Idempotency-Key", min_length=1, max_length=200)

    def _receipt(response: Response, body: dict, replayed: bool) -> dict:
        if replayed:
            response.headers["Idempotent-Replayed"] = "true"
        return body

    # 01 claim -----------------------------------------------------------
    @app.post("/work/claims", status_code=201)
    def claim_work(user_id: str = UserId, conn: Connection = Depends(get_conn)):
        claim = service.claim_next(conn, user_id, "work", ttl)
        return claim if claim else Response(status_code=204)

    # 02 submit ----------------------------------------------------------
    @app.post("/work/claims/{claim_id}/submission", status_code=201)
    def submit(claim_id: UUID, body: SubmitBody, response: Response, user_id: str = UserId,
               key: str = RetryKey, conn: Connection = Depends(get_conn)):
        receipt, replayed = service.submit(conn, user_id, claim_id, key, body.answer.as_dict())
        if replayed:
            response.status_code = 200
        return _receipt(response, receipt, replayed)

    # 03 review ----------------------------------------------------------
    @app.post("/review/claims", status_code=201)
    def claim_review(user_id: str = UserId, conn: Connection = Depends(get_conn)):
        claim = service.claim_next(conn, user_id, "review", ttl)
        return claim if claim else Response(status_code=204)

    @app.post("/review/claims/{claim_id}/observation", status_code=201)
    def observe(claim_id: UUID, body: ObserveBody, user_id: str = UserId, conn: Connection = Depends(get_conn)):
        return service.observe(conn, user_id, claim_id, body.answer.as_dict())

    @app.post("/review/claims/{claim_id}/decision", status_code=201)
    def decide(claim_id: UUID, body: DecisionBody, response: Response, user_id: str = UserId,
               key: str = RetryKey, conn: Connection = Depends(get_conn)):
        final = body.final_answer.as_dict() if body.final_answer else None
        receipt, replayed = service.decide(conn, user_id, claim_id, key, body.decision, final)
        if replayed:
            response.status_code = 200
        return _receipt(response, receipt, replayed)

    # 04 export ----------------------------------------------------------
    @app.get("/exports/approved")
    def export(conn: Connection = Depends(get_conn)):
        return service.export_approved(conn)

    @app.get("/items/{item_id}/history")
    def history(item_id: int, conn: Connection = Depends(get_conn)):
        return service.item_history(conn, item_id)

    return app


app = create_app()
