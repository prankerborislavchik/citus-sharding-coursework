#!/usr/bin/env python3
"""Reproducible setup, migration, verification and local API for Citus coursework."""
from __future__ import annotations
import argparse
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
VENV = ROOT / '.venv'


def setup():
    if sys.version_info < (3, 12):
        raise RuntimeError('Для setup нужен Python 3.12 или новее. Укажите установленный python3.12 явно.')
    if not (VENV / 'bin' / 'python').exists():
        subprocess.run([sys.executable, '-m', 'venv', str(VENV)], check=True)
    subprocess.run([str(VENV / 'bin' / 'python'), '-m', 'pip', 'install', '-r', str(ROOT / 'requirements.txt')], check=True)
    print('Готово. Используйте .venv/bin/python manage.py prepare / verify / serve.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('setup')
    prepare = commands.add_parser('prepare')
    prepare.add_argument('--reset-demo', action='store_true', help='Replace only baseline/shop, preserving pilot and all database volumes')
    prepare.add_argument('--stores', type=int, default=32)
    prepare.add_argument('--customers', type=int, default=50)
    prepare.add_argument('--orders', type=int, default=300)
    prepare.add_argument('--catalog', type=Path, default=ROOT / 'data' / 'catalog.json')
    commands.add_parser('verify')
    serve = commands.add_parser('serve')
    serve.add_argument('--port', type=int, default=8000)
    args = parser.parse_args()
    if args.command == 'setup':
        setup()
        return
    if Path(sys.prefix).resolve() != VENV.resolve():
        interpreter = VENV / 'bin' / 'python'
        if not interpreter.exists():
            parser.error('Сначала выполните setup с Python 3.12+.')
        os.execv(str(interpreter), [str(interpreter), str(Path(__file__).resolve()), *sys.argv[1:]])
    if args.command == 'prepare':
        from shop.migration import prepare as prepare_shop
        prepare_shop(reset=args.reset_demo, stores=args.stores, customers=args.customers, orders=args.orders, catalog_path=args.catalog)
    elif args.command == 'verify':
        from shop.verification import verify
        verify()
    else:
        import uvicorn
        uvicorn.run('shop.api:app', host='127.0.0.1', port=args.port, reload=False)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'ERROR ({type(exc).__name__}): {exc}', file=sys.stderr)
        sys.exit(1)
