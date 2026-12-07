from __future__ import annotations
from contextlib import asynccontextmanager
import threading
from datetime import datetime, timezone
from uuid import UUID
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response, FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, AwareDatetime, ConfigDict, Field, model_validator
import psycopg
from .config import ROOT, Settings
from .store import Store, ExportPendingError


class IntervalInput(BaseModel):
    model_config = ConfigDict(extra='forbid')
    name: str = Field(min_length=1, max_length=120)
    start_at: AwareDatetime
    end_at: AwareDatetime

    @model_validator(mode='after')
    def valid_range(self):
        self.name = self.name.strip()
        if not self.name or self.end_at <= self.start_at:
            raise ValueError('Название и границы интервала некорректны')
        if self.end_at > datetime.now(timezone.utc):
            raise ValueError('Можно сохранить только уже прошедший интервал')
        return self



class AnnotationInput(BaseModel):
    model_config = ConfigDict(extra='forbid')
    message: str = Field(min_length=1, max_length=1000)
    occurred_at: AwareDatetime | None = None

    @model_validator(mode='after')
    def valid_annotation(self):
        self.message = self.message.strip()
        if not self.message or (self.occurred_at and self.occurred_at > datetime.now(timezone.utc)):
            raise ValueError('Укажите непустую заметку и уже наступившее время')
        return self


def create_app(settings: Settings | None = None) -> FastAPI:
    config = settings or Settings.load()
    store = Store(config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store.initialize()
        stop = threading.Event()
        worker = None
        if config.collector_enabled:
            from .collector import Collector
            worker = threading.Thread(target=Collector(store).run, args=(stop,), daemon=True, name='observation-collector')
            worker.start()
        try:
            yield
        finally:
            stop.set()
            if worker:
                worker.join(timeout=30)

    app = FastAPI(title='Наблюдение за стендом', lifespan=lifespan)
    app.state.store = store
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=['127.0.0.1', 'localhost', 'testserver'])

    @app.exception_handler(psycopg.Error)
    async def history_error(request, exc):
        return JSONResponse(status_code=503, content={'detail': 'Хранилище наблюдений временно недоступно.'})

    @app.get('/api/status')
    def status():
        return store.status()

    @app.get('/api/intervals')
    def intervals():
        return store.intervals()

    @app.post('/api/intervals', status_code=201)
    def save_interval(body: IntervalInput):
        return store.save_interval(body.name, body.start_at, body.end_at)

    @app.get('/api/intervals/{interval_id}/export')
    def export_interval(interval_id: UUID):
        try:
            result = store.export_interval(interval_id)
        except ExportPendingError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(413, str(exc)) from exc
        if result is None:
            raise HTTPException(404, 'Интервал не найден')
        return Response(result, media_type='application/zip', headers={'Content-Disposition': f'attachment; filename="observation-{interval_id}.zip"'})

    @app.post('/api/events', status_code=201)
    def annotate(body: AnnotationInput):
        return store.annotate(body.message, body.occurred_at or datetime.now(timezone.utc))

    if (ROOT / 'static').exists():
        app.mount('/static', StaticFiles(directory=ROOT/'static'), name='static')

        @app.get('/')
        def index():
            return FileResponse(ROOT/'static/index.html')

    return app
