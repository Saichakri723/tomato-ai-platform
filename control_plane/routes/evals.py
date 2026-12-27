"""Eval datasets and runs. A run is queued here and executed by the background worker."""

import json
from typing import Any, Optional
from uuid import UUID

import asyncpg
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn

router = APIRouter(prefix="/api/evals", tags=["evals"])


class EvalCase(BaseModel):
    input: dict[str, Any] | str
    expected: str


class DatasetCreate(BaseModel):
    team_id: UUID
    name: str = Field(..., min_length=1, max_length=120)
    cases: list[EvalCase] = Field(..., min_length=1, max_length=50)


class RunCreate(BaseModel):
    dataset_id: UUID
    prompt_version_ids: list[UUID] = Field(..., min_length=1, max_length=4)
    models: list[str] = Field(
        default=["gemini-3.5-flash-lite", "openai/gpt-oss-20b"], min_length=1, max_length=4
    )


def _decode(row: asyncpg.Record) -> dict[str, Any]:
    out = dict(row)
    for key in ("cases", "prompt_version_ids", "models", "summary"):
        if isinstance(out.get(key), str):
            out[key] = json.loads(out[key])
    for key in ("cost_inr", "accuracy_score"):
        if out.get(key) is not None:
            out[key] = float(out[key])
    return out


@router.post("/datasets", status_code=201)
async def create_dataset(payload: DatasetCreate):
    try:
        async with get_pg_conn() as conn:
            row = await conn.fetchrow(
                "INSERT INTO eval_datasets (team_id, name, cases) VALUES ($1, $2, $3::jsonb) RETURNING *",
                payload.team_id,
                payload.name,
                json.dumps([c.model_dump() for c in payload.cases]),
            )
    except asyncpg.ForeignKeyViolationError:
        raise HTTPException(status_code=404, detail="Team not found")
    return _decode(row)


@router.get("/datasets")
async def list_datasets():
    async with get_pg_conn() as conn:
        rows = await conn.fetch("SELECT * FROM eval_datasets ORDER BY created_at DESC LIMIT 100")
    return [_decode(r) for r in rows]


@router.post("/runs", status_code=202)
async def create_run(payload: RunCreate):
    async with get_pg_conn() as conn:
        found = await conn.fetchval(
            """
            SELECT COUNT(*) FROM prompt_versions v
            JOIN prompts p ON p.id = v.prompt_id
            JOIN eval_datasets d ON d.team_id = p.team_id
            WHERE d.id = $1 AND v.id = ANY($2::uuid[])
            """,
            payload.dataset_id,
            payload.prompt_version_ids,
        )
        if found != len(set(payload.prompt_version_ids)):
            raise HTTPException(status_code=404, detail="Dataset or prompt version not found for one team")
        row = await conn.fetchrow(
            """
            INSERT INTO eval_runs (dataset_id, prompt_version_ids, models)
            VALUES ($1, $2::jsonb, $3::jsonb) RETURNING *
            """,
            payload.dataset_id,
            json.dumps([str(v) for v in payload.prompt_version_ids]),
            json.dumps(payload.models),
        )
    return _decode(row)


@router.get("/runs")
async def list_runs():
    async with get_pg_conn() as conn:
        rows = await conn.fetch("SELECT * FROM eval_runs ORDER BY created_at DESC LIMIT 20")
    return [_decode(r) for r in rows]


@router.get("/runs/{run_id}")
async def get_run(run_id: UUID):
    async with get_pg_conn() as conn:
        run = await conn.fetchrow("SELECT * FROM eval_runs WHERE id = $1", run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        results = await conn.fetch(
            "SELECT * FROM eval_results WHERE run_id = $1 ORDER BY prompt_version_id, model, case_index",
            run_id,
        )
    return _decode(run) | {"results": [_decode(r) for r in results]}
