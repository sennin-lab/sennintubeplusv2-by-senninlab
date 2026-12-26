"""サイトのHTMLを取得する機能 (旧 /proxy の代わり)。

取得はサーバー側で行い、結果を JSON (HTML 本文を含む) で返す。
安全のため次を守る:
- http / https のみ。ポートは 80 / 443 のみ。認証情報付きURLは不可
- 接続先がプライベート/ループバック/リンクローカル等の場合は拒否 (リダイレクトの各段で再検査)
- リダイレクトは最大5回。Cookie は送らず、本文は最大 2MB まで
- テキスト系の Content-Type だけを返す (画像・動画・バイナリは拒否)
- 取得結果のHTMLはブラウザ側で sandbox 付き iframe に入れてプレビューする (スクリプトは実行しない)
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urljoin, urlparse

import httpx
from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates

router = APIRouter()
templates = Jinja2Templates(directory="templates")

MAX_BYTES = 2 * 1024 * 1024
MAX_REDIRECTS = 5
ALLOWED_PORTS = {80, 443}
TEXT_TYPES = ("text/html", "application/xhtml+xml", "text/plain", "text/xml", "application/xml")
USER_AGENT = "Mozilla/5.0 (compatible; SenninTube-Fetch/1.0)"


class FetchError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _validate_url(raw: str) -> httpx.URL:
    raw = (raw or "").strip()
    if not raw or len(raw) > 2048:
        raise FetchError("URLが不正です", 400)
    parsed = urlparse(raw)
    if parsed.scheme not in ("http", "https"):
        raise FetchError("http / https のURLだけ指定できます", 400)
    if not parsed.hostname:
        raise FetchError("ホスト名がありません", 400)
    if parsed.username or parsed.password:
        raise FetchError("認証情報を含むURLは使えません", 400)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if port not in ALLOWED_PORTS:
        raise FetchError("このポートは使えません", 400)
    return httpx.URL(raw)


def _is_public_ip(ip_text: str) -> bool:
    ip = ipaddress.ip_address(ip_text)
    return not (
        ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved
        or ip.is_multicast or ip.is_unspecified
    )


async def _ensure_public_host(url: httpx.URL) -> None:
    host = url.host
    if host in ("localhost",) or host.endswith(".localhost") or host.endswith(".local"):
        raise FetchError("このホストには接続できません", 403)
    port = url.port or (443 if url.scheme == "https" else 80)
    try:
        # IPリテラルもそのまま getaddrinfo で扱える
        infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        raise FetchError("ホストを解決できませんでした", 502)
    if not infos:
        raise FetchError("ホストを解決できませんでした", 502)
    for info in infos:
        if not _is_public_ip(info[4][0]):
            raise FetchError("内部ネットワークのアドレスには接続できません", 403)


async def fetch_site_html(raw_url: str) -> dict:
    current = _validate_url(raw_url)
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.1",
        "Accept-Language": "ja,en;q=0.8",
    }
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(10.0, connect=5.0), follow_redirects=False, headers=headers
    ) as client:
        for _hop in range(MAX_REDIRECTS + 1):
            await _ensure_public_host(current)
            async with client.stream("GET", current) as resp:
                if resp.status_code in (301, 302, 303, 307, 308) and resp.headers.get("location"):
                    current = _validate_url(urljoin(str(current), resp.headers["location"]))
                    continue

                content_type = resp.headers.get("content-type", "").split(";")[0].strip().lower()
                if not any(content_type == t or content_type.startswith("text/") for t in TEXT_TYPES):
                    raise FetchError(f"テキスト以外のコンテンツです ({content_type or 'unknown'})", 415)

                body = bytearray()
                truncated = False
                async for chunk in resp.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > MAX_BYTES:
                        del body[MAX_BYTES:]
                        truncated = True
                        break

                encoding = resp.charset_encoding or "utf-8"
                try:
                    html = bytes(body).decode(encoding, errors="replace")
                except LookupError:
                    html = bytes(body).decode("utf-8", errors="replace")

                return {
                    "url": str(current),
                    "status": resp.status_code,
                    "contentType": content_type,
                    "truncated": truncated,
                    "bytes": len(body),
                    "html": html,
                }

    raise FetchError("リダイレクトが多すぎます", 502)


@router.get("/api/fetch-html")
async def api_fetch_html(url: str = Query(...)):
    try:
        result = await fetch_site_html(url)
    except FetchError as exc:
        return JSONResponse({"error": str(exc)}, status_code=exc.status,
                            headers={"Cache-Control": "no-store"})
    except httpx.HTTPError:
        return JSONResponse({"error": "サイトに接続できませんでした"}, status_code=502,
                            headers={"Cache-Control": "no-store"})
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.get("/proxy", response_class=HTMLResponse)
async def site_fetch_page(request: Request, url: str = Query("")):
    return templates.TemplateResponse("proxy.html", {"request": request, "url": url})
