from contextlib import asynccontextmanager
from pathlib import Path

from arq import create_pool
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.config import get_settings
from app.database import close_db, init_db
from app.web.events import UpdateBroadcaster
from app.web.routes import router as api_router

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
STATIC_CANDIDATES = [
    ROOT_DIR / "static",
    ROOT_DIR / "frontend" / "dist",
]


def resolve_static_dir() -> Path | None:
    for candidate in STATIC_CANDIDATES:
        if (candidate / "index.html").is_file():
            return candidate
    return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    await init_db()
    app.state.arq_pool = await create_pool(settings.arq_redis_settings)
    broadcaster = UpdateBroadcaster()
    broadcaster.start(settings.REDIS_URL)
    app.state.broadcaster = broadcaster
    try:
        yield
    finally:
        await broadcaster.stop()
        pool = getattr(app.state, "arq_pool", None)
        if pool is not None:
            await pool.close(close_connection_pool=True)
        await close_db()


def create_app(enable_lifespan: bool = True) -> FastAPI:
    application = FastAPI(
        title="Containerized Browser-Task & Real-Time Data Platform",
        version="2.0.0",
        lifespan=lifespan if enable_lifespan else None,
    )

    application.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    application.include_router(api_router)

    static_dir = resolve_static_dir()
    if static_dir is not None:
        assets_dir = static_dir / "assets"
        if assets_dir.is_dir():
            application.mount(
                "/assets",
                StaticFiles(directory=str(assets_dir)),
                name="assets",
            )

        @application.get("/", include_in_schema=False)
        async def serve_index() -> FileResponse:
            return FileResponse(str(static_dir / "index.html"))

    return application


app = create_app()
