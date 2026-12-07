from typing import Literal
from uuid import UUID
from pydantic import BaseModel,ConfigDict
from . import cluster

class OperationRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    action: Literal['start','add','rebalance','drain','remove','stop']
    node: Literal['worker-1','worker-2','worker-3'] | None = None
    idempotency_key: UUID


def mount(app,db):
    @app.get('/api/cluster')
    def state(): return cluster.state(db)
    @app.post('/api/cluster/operations',status_code=202)
    def submit(body:OperationRequest): return cluster.submit(db,body.action,body.node,body.idempotency_key)
    @app.get('/api/cluster/operations/{operation_id}')
    def operation(operation_id:UUID): return cluster.get(db,operation_id)
