import asyncio
from contextlib import asynccontextmanager
import logging
import os
from typing import Any, Dict, List, Optional

from fastapi import (
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
    status,
)
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
import httpx

try:
    from client_ui.src import config
except (ImportError, ModuleNotFoundError):
    from src import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("client_ui")

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


class ControllerGateway:
    """Routes client UI requests to the active controller with automatic HA failover."""

    def __init__(self, controller_urls: List[str], journal_nodes: List[str]):
        self.controller_urls = controller_urls
        self.journal_nodes = journal_nodes
        self.client: Optional[httpx.AsyncClient] = None

    async def start(self):
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=3.0))

    async def stop(self):
        if self.client:
            await self.client.aclose()
            self.client = None

    async def _probe_single_controller(self, url: str) -> Dict[str, Any]:
        assert self.client is not None
        try:
            resp = await self.client.get(f"{url}/health", timeout=3.0)
            if resp.status_code == 200:
                data = resp.json()
                ha_info: Dict[str, Any] = {}
                try:
                    ha_resp = await self.client.get(f"{url}/internal/ha/status", timeout=3.0)
                    if ha_resp.status_code == 200:
                        ha_info = ha_resp.json()
                except Exception:
                    pass
                return {
                    "url": url,
                    "online": True,
                    "role": data.get("role", ha_info.get("role", "UNKNOWN")),
                    "ha": ha_info,
                }
        except Exception as e:
            logger.debug("Controller probe failed for %s: %s", url, e)
        return {"url": url, "online": False, "role": "OFFLINE", "ha": {}}

    async def probe_controllers(self) -> List[Dict[str, Any]]:
        return await asyncio.gather(*(self._probe_single_controller(u) for u in self.controller_urls))

    async def _probe_journal_node(self, url: str) -> Dict[str, Any]:
        assert self.client is not None
        try:
            resp = await self.client.get(f"{url}/v1/journal/status", timeout=1.5)
            if resp.status_code == 200:
                return {"url": url, "online": True, **resp.json()}
            health = await self.client.get(f"{url}/health", timeout=1.5)
            if health.status_code == 200:
                return {"url": url, "online": True, **health.json()}
        except Exception:
            pass
        return {"url": url, "online": False}

    async def probe_journal_nodes(self) -> List[Dict[str, Any]]:
        return await asyncio.gather(*(self._probe_journal_node(u) for u in self.journal_nodes))

    async def resolve_controller(self, require_active: bool = True) -> Dict[str, Any]:
        statuses = await self.probe_controllers()
        for entry in statuses:
            if entry["online"] and entry["role"] == "ACTIVE":
                return entry
        if not require_active:
            for entry in statuses:
                if entry["online"]:
                    return entry
        online_standby = any(entry["online"] and entry["role"] == "STANDBY" for entry in statuses)
        if online_standby:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Primary controller is unavailable and standby failover promotion is in progress. Please retry in a few seconds.",
            )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="No storage controllers are currently reachable.",
        )

    def parse_upstream_error(self, resp: httpx.Response) -> str:
        try:
            payload = resp.json()
            if isinstance(payload, dict):
                return str(payload.get("error") or payload.get("detail") or resp.text)
        except Exception:
            pass
        return resp.text or f"Upstream returned HTTP {resp.status_code}"


gateway = ControllerGateway(config.CONTROLLER_URLS, config.JOURNAL_NODES)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await gateway.start()
    logger.info("Client UI started. Watching controllers: %s", config.CONTROLLER_URLS)
    yield
    await gateway.stop()


app = FastAPI(
    title="CloudStore Client Console",
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    return JSONResponse(status_code=exc.status_code, content={"error": str(exc.detail)})


@app.get("/")
async def serve_index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/health")
async def ui_health():
    return {"status": "ok", "service": "client-ui"}


@app.get("/proxy/ha/status")
async def get_ha_overview():
    controllers, journals = await asyncio.gather(
        gateway.probe_controllers(),
        gateway.probe_journal_nodes(),
    )
    active = next((c for c in controllers if c["online"] and c["role"] == "ACTIVE"), None)
    return {
        "active_controller": active,
        "controllers": controllers,
        "journal_nodes": journals,
    }


@app.get("/proxy/cluster/status")
async def get_cluster_status():
    target = await gateway.resolve_controller(require_active=False)
    assert gateway.client is not None
    resp = await gateway.client.get(f"{target['url']}/internal/cluster/status")
    if resp.status_code != 200:
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    data = resp.json()
    data["served_by"] = target["url"]
    data["controller_role"] = target["role"]
    return data


@app.get("/proxy/objects")
async def list_objects(
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=100),
):
    target = await gateway.resolve_controller(require_active=False)
    assert gateway.client is not None
    resp = await gateway.client.get(
        f"{target['url']}/api/v1/objects",
        params={"page": page, "limit": limit},
    )
    if resp.status_code != 200:
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    data = resp.json()
    data["served_by"] = target["url"]
    data["controller_role"] = target["role"]
    return data


@app.post("/proxy/objects", status_code=status.HTTP_201_CREATED)
async def upload_object(
    file: UploadFile = File(...),
    metadata: Optional[str] = Form(None),
):
    target = await gateway.resolve_controller(require_active=True)
    assert gateway.client is not None
    file_bytes = await file.read()
    files = {"file": (file.filename or "upload.bin", file_bytes, file.content_type or "application/octet-stream")}
    form_data = {"metadata": metadata} if metadata else {}

    resp = await gateway.client.post(
        f"{target['url']}/api/v1/objects",
        files=files,
        data=form_data,
    )
    if resp.status_code not in (200, 201):
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    return JSONResponse(status_code=resp.status_code, content=resp.json())


@app.get("/proxy/objects/{object_id}/metadata")
async def get_object_metadata(object_id: str):
    target = await gateway.resolve_controller(require_active=False)
    assert gateway.client is not None
    resp = await gateway.client.get(f"{target['url']}/api/v1/objects/{object_id}/metadata")
    if resp.status_code != 200:
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    return resp.json()


@app.patch("/proxy/objects/{object_id}/metadata")
async def update_object_metadata(object_id: str, request: Request):
    target = await gateway.resolve_controller(require_active=True)
    assert gateway.client is not None
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON request body")

    resp = await gateway.client.patch(
        f"{target['url']}/api/v1/objects/{object_id}/metadata",
        json=body,
    )
    if resp.status_code != 200:
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    return resp.json()


@app.delete("/proxy/objects/{object_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_object(object_id: str):
    target = await gateway.resolve_controller(require_active=True)
    assert gateway.client is not None
    resp = await gateway.client.delete(f"{target['url']}/api/v1/objects/{object_id}")
    if resp.status_code != 204:
        raise HTTPException(status_code=resp.status_code, detail=gateway.parse_upstream_error(resp))
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/proxy/objects/{object_id}")
async def download_object(object_id: str, inline: bool = Query(False)):
    target = await gateway.resolve_controller(require_active=False)
    assert gateway.client is not None

    req = gateway.client.build_request("GET", f"{target['url']}/api/v1/objects/{object_id}")
    upstream_resp = await gateway.client.send(req, stream=True)

    if upstream_resp.status_code != 200:
        body = await upstream_resp.aread()
        await upstream_resp.aclose()
        try:
            detail = upstream_resp.json().get("error", body.decode("utf-8", errors="ignore"))
        except Exception:
            detail = body.decode("utf-8", errors="ignore") or "Download failed"
        raise HTTPException(status_code=upstream_resp.status_code, detail=detail)

    headers: Dict[str, str] = {}
    if "content-length" in upstream_resp.headers:
        headers["Content-Length"] = upstream_resp.headers["content-length"]
    if "x-object-checksum" in upstream_resp.headers:
        headers["X-Object-Checksum"] = upstream_resp.headers["x-object-checksum"]

    disposition = upstream_resp.headers.get("content-disposition", "")
    if inline and disposition.startswith("attachment;"):
        headers["Content-Disposition"] = disposition.replace("attachment;", "inline;", 1)
    elif disposition:
        headers["Content-Disposition"] = disposition

    media_type = upstream_resp.headers.get("content-type", "application/octet-stream")

    async def stream_body():
        try:
            async for chunk in upstream_resp.aiter_bytes():
                yield chunk
        finally:
            await upstream_resp.aclose()

    return StreamingResponse(stream_body(), media_type=media_type, headers=headers)


if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

