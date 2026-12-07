from __future__ import annotations
from dataclasses import dataclass
from pathlib import Path
import os
import psycopg
ROOT = Path(__file__).resolve().parents[1]


def private_values(path: Path) -> dict[str, str]:
    if path.stat().st_mode & 0o077:
        raise ValueError('Credential file must have mode 0600')
    return dict(line.split('=', 1) for line in path.read_text().splitlines() if line and not line.startswith('#') and '=' in line)


@dataclass(frozen=True)
class Settings:
    dsn: str
    spool_path: Path = ROOT / 'state' / 'requests.jsonl'
    collector_enabled: bool = True
    interval_seconds: float = 5.0
    shop_url: str = 'http://127.0.0.1:8080'
    grafana_url: str = 'http://127.0.0.1:3008'
    citus_project: str = 'coursework-citus-integrated'
    citus_port: int = 61432
    pilot_env: Path = ROOT.parent / 'citus-shop' / '.env'

    @classmethod
    def load(cls) -> Settings:
        values = private_values(ROOT / '.env')
        dsn = os.environ.get('OBS_DSN') or psycopg.conninfo.make_conninfo(host='127.0.0.1', port=61433, dbname='observations', user='observer', password=os.environ.get('OBS_DB_PASSWORD', values['OBS_DB_PASSWORD']), connect_timeout=3, options='-c statement_timeout=10000 -c timezone=UTC')
        return cls(
            dsn=dsn,
            spool_path=Path(os.environ.get('CITUS_OBSERVATION_LOG', str(ROOT / 'state' / 'requests.jsonl'))),
            collector_enabled=os.environ.get('OBS_COLLECTOR', '1') == '1',
            shop_url=os.environ.get('OBS_SHOP_URL', 'http://127.0.0.1:' + os.environ.get('OBS_SHOP_PORT', '8080')),
            citus_project=os.environ.get('OBS_CITUS_PROJECT', 'coursework-citus-integrated'),
            citus_port=int(os.environ.get('OBS_CITUS_PORT', '61432')),
            pilot_env=Path(os.environ.get('OBS_PILOT_ENV', str(ROOT.parent / 'citus-shop' / '.env'))),
        )
