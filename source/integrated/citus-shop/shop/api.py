from __future__ import annotations

import os
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Query, Request, Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, model_validator
import psycopg
from starlette.exceptions import HTTPException

from .db import Database, ROOT
from .worker_control import ControlError, WorkerControl
from .observation import ObservationJournal, ObservedFastAPI
from . import service

PositiveID = Annotated[int, PathParam(ge=1, le=2147483647)]


class OrderItem(BaseModel):
    model_config = ConfigDict(extra='forbid')
    product_id: int = Field(strict=True, ge=1, le=9223372036854775807)
    quantity: int = Field(strict=True, ge=1, le=1000)


class OrderRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    customer_id: int = Field(strict=True, ge=1, le=9223372036854775807)
    items: list[OrderItem] = Field(min_length=1, max_length=100)

    @model_validator(mode='after')
    def unique_products(self):
        if len({item.product_id for item in self.items}) != len(self.items):
            raise ValueError('Один товар указан несколько раз. Объедините его количество в одной позиции.')
        return self


def error(code, message, status, request: Request | None = None):
    if request is not None:
        request.scope['observation_error_code'] = code
    return JSONResponse(status_code=status, content={'error': {'code': code, 'message': message}})


class WorkerActionRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')


def authorize_worker_action(request: Request) -> None:
    host = request.url.hostname
    origin = request.headers.get('origin')
    same_origin = f'{request.url.scheme}://{request.headers.get("host", "")}'
    if (request.client is None or request.client.host not in {'127.0.0.1', '::1'}
            or host not in {'localhost', '127.0.0.1', '::1'}
            or request.headers.get('x-coursework-action') != 'worker-control'
            or (origin is not None and origin != same_origin)
            or request.headers.get('sec-fetch-site', 'none') not in {'same-origin', 'none'}):
        raise ControlError('local_control_required', 'Управление доступно только из локальной панели этого сервера.', 403)


def create_app(database: Database | None = None, workers: WorkerControl | None = None, *, enable_lab: bool = False) -> FastAPI:
    db = database or Database()
    from .runtime import lifespan
    app = ObservedFastAPI(title='Курсовая — магазины и Citus', docs_url='/api/docs', openapi_url='/api/openapi.json', lifespan=lifespan(db) if enable_lab else None)
    app.state.observation_journal = ObservationJournal(os.environ.get('CITUS_OBSERVATION_LOG'))
    app.state.database = db
    control = workers or WorkerControl()

    @app.exception_handler(ControlError)
    async def control_error(request, exc):
        return error(exc.code, exc.message, exc.status, request)

    @app.get('/api/workers')
    def worker_states():
        return control.workers()

    @app.post('/api/workers/{worker}/{action}')
    def worker_action(worker: str, action: str, request: Request, body: WorkerActionRequest):
        authorize_worker_action(request)
        if enable_lab and action == 'stop':
            from .control_guard import control_lock, require_stable_topology
            with control_lock():
                require_stable_topology(db)
                return control.perform(worker, action)
        return control.perform(worker, action)

    @app.exception_handler(service.ShopError)
    async def shop_error(request, exc):
        return error(exc.code, exc.message, exc.status, request)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        errors = exc.errors()
        if any(item['type'] == 'extra_forbidden' for item in errors):
            message = 'Переданы лишние поля. Цена и название товара определяются сервером.'
        elif any('quantity' in item['loc'] for item in errors):
            message = 'Количество должно быть целым числом от 1 до 1000.'
        elif any(item['type'] == 'value_error' for item in errors):
            message = 'Один товар указан несколько раз. Объедините количество в одной позиции.'
        elif any('items' in item['loc'] for item in errors):
            message = 'Заказ должен содержать от 1 до 100 корректных позиций.'
        else:
            message = 'Проверьте идентификаторы и параметры запроса.'
        return error('invalid_request', message, 422, request)

    @app.exception_handler(psycopg.IntegrityError)
    async def constraint_error(request, exc):
        return error('constraint_violation', 'Заказ не сохранён: данные нарушают ограничения магазина.', 400, request)

    @app.exception_handler(psycopg.Error)
    async def database_error(request, exc):
        return error('database_unavailable', 'Эта операция с данными временно недоступна. Другие магазины могут работать.', 503, request)

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return error('not_found' if exc.status_code == 404 else 'http_error',
                     'Запрошенный адрес не найден.' if exc.status_code == 404 else 'Запрос не поддерживается.', exc.status_code, request)

    @app.get('/api/health')
    def health():
        with db.connect() as conn:
            conn.execute('SELECT 1').fetchone()
        return {'status': 'ok', 'scope': 'coordinator'}

    @app.get('/api/stores')
    def stores():
        with db.connect() as conn:
            return service.list_stores(conn)

    @app.get('/api/stores/{sid}/customers')
    def customers(sid: PositiveID):
        with db.connect() as conn:
            return service.list_customers(conn, sid)

    @app.get('/api/stores/{sid}')
    def store(sid: PositiveID):
        with db.connect() as conn:
            return service.get_store(conn, sid)

    @app.get('/api/stores/{sid}/products')
    def products(sid: PositiveID, q: Annotated[str, Query(max_length=200)] = '',
                 category: Annotated[str | None, Query(max_length=100)] = None,
                 limit: Annotated[int, Query(ge=1, le=100)] = 24,
                 offset: Annotated[int, Query(ge=0, le=1000000)] = 0):
        with db.connect() as conn:
            return service.list_products(conn, sid, q, category, limit, offset)

    @app.get('/api/stores/{sid}/orders')
    def orders(sid: PositiveID, limit: Annotated[int, Query(ge=1, le=100)] = 10):
        with db.connect() as conn:
            return service.list_orders(conn, sid, limit)

    @app.post('/api/stores/{sid}/orders', status_code=201)
    def create_order(sid: PositiveID, body: OrderRequest):
        with db.connect() as conn:
            result = service.create_order(conn, sid, body.customer_id, [item.model_dump() for item in body.items])
        return result

    @app.get('/api/stores/{sid}/orders/{oid}')
    def order(sid: PositiveID, oid: UUID):
        with db.connect() as conn:
            return service.get_order(conn, sid, oid)

    @app.get('/api/analytics')
    def analytics(store_id: Annotated[int | None, Query(ge=1, le=2147483647)] = None):
        with db.connect() as conn:
            return service.analytics(conn, store_id)

    @app.get('/api/topology')
    def topology():
        with db.connect() as conn:
            return service.topology(conn)

    if enable_lab:
        from . import cluster_api, queue_api
        cluster_api.mount(app, db)
        queue_api.mount(app, db)

    if (ROOT / 'static').is_dir():
        app.mount('/static', StaticFiles(directory=ROOT / 'static'), name='assets')
        app.mount('/', StaticFiles(directory=ROOT / 'static', html=True), name='static')
    return app


app = create_app(enable_lab=True)
