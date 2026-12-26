"""FastAPI entry point: ``uvicorn app.choco.main:app``."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from starlette.middleware.gzip import GZipMiddleware

from app.choco.http_client import close_client, get_client
from app.choco.routers import channels, playlists, search, videos
from app.choco.settings import APP_NAME, APP_VERSION


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await get_client()
    try:
        yield
    finally:
        await close_client()


app = FastAPI(title=APP_NAME, version=APP_VERSION, lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=500)

for module in (videos, search, channels, playlists):
    app.include_router(module.router)


@app.get("/healthz")
async def healthz():
    return JSONResponse({"ok": True, "name": APP_NAME, "version": APP_VERSION})
