"""HTTP adapter for the durable order queue. Mounted by the main application."""
from typing import Annotated
from uuid import UUID

from fastapi import Path, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import order_queue

StoreID = Annotated[int, Path(ge=1,le=2147483647)]


class RequestItem(BaseModel):
    model_config = ConfigDict(extra='forbid')
    product_id: int = Field(strict=True,ge=1,le=9223372036854775807)
    quantity: int = Field(strict=True,ge=1,le=1000)


class Intake(BaseModel):
    model_config = ConfigDict(extra='forbid')
    idempotency_key: UUID
    customer_id: int = Field(strict=True,ge=1,le=9223372036854775807)
    items: list[RequestItem] = Field(min_length=1,max_length=100)
    expected_total: str = Field(strict=True,pattern=r'^(0|[1-9][0-9]{0,15})\.[0-9]{2}$')

    @model_validator(mode='after')
    def unique_products(self):
        if len({item.product_id for item in self.items})!=len(self.items):
            raise ValueError('Один товар указан несколько раз.')
        return self


def mount(app,db):
    @app.post('/api/stores/{sid}/requests',status_code=202)
    def intake(sid: StoreID,body: Intake):
        try:
            return order_queue.accept(db,sid,body.idempotency_key,body.customer_id,
                                      [item.model_dump() for item in body.items],body.expected_total)
        except order_queue.PriceChanged as exc:
            return JSONResponse(status_code=409,content={'error':{'code':exc.code,'message':exc.message},'quote':exc.quote})

    @app.get('/api/stores/{sid}/requests')
    def requests(sid: StoreID,limit: Annotated[int,Query(ge=1,le=100)]=20):
        return order_queue.list_requests(db,sid,limit)

    @app.get('/api/stores/{sid}/requests/{rid}')
    def request(sid: StoreID,rid: UUID):
        return order_queue.get_request(db,sid,rid)

    @app.post('/api/stores/{sid}/requests/{rid}/cancel')
    def cancel(sid: StoreID,rid: UUID):
        result = order_queue.cancel(db,sid,rid)
        return JSONResponse(status_code=200 if result['terminal'] else 202,content=result)
