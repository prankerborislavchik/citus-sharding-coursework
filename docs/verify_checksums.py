#!/usr/bin/env python3
"""Verify tracked deliverable files using the portable SHA256SUMS manifest."""
from hashlib import sha256
from pathlib import Path
import sys

root = Path(__file__).resolve().parent.parent
failed = []
for line in (root / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
    expected, relative = line.split("  ", 1)
    path = root / relative
    if not path.is_file() or sha256(path.read_bytes()).hexdigest() != expected:
        failed.append(relative)
if failed:
    print("Не совпадают или отсутствуют:", *failed, sep="\n", file=sys.stderr)
    raise SystemExit(1)
print("Все контрольные суммы совпадают.")
