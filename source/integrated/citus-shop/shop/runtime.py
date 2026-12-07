"""Application workers resume persisted work; the browser never owns a job."""
from contextlib import asynccontextmanager
import logging
from threading import Event, Thread
from . import cluster,order_queue

log=logging.getLogger(__name__)


def lifespan(db):
    @asynccontextmanager
    async def run(app):
        # Node-control commands only belong to the dedicated Integrated lab database.
        with db.connect() as conn:
            if conn.info.port!=61432:
                raise RuntimeError('Integrated lab requires its isolated database on port 61432. Configure POSTGRES_PORT in .env.')
        cluster.install(db)
        order_queue.install(db)
        stop=Event()
        def loop(name,callback):
            while not stop.is_set():
                try: callback(db)
                except Exception as exc:
                    # Exception/SQL messages can include DSNs; only expose the type.
                    log.warning('%s worker will retry after %s',name,type(exc).__name__)
                stop.wait(0.25 if name=='queue' else 0.5)
        threads=[Thread(target=loop,args=(name,callback),daemon=True,name='citus-'+name)
                 for name,callback in [('queue',order_queue.process_once),('cluster',cluster.process_once)]]
        for thread in threads: thread.start()
        try: yield
        finally:
            stop.set()
            for thread in threads: thread.join(timeout=2)
    return run
