#!/usr/bin/env python3
"""Regenerate the deliverable manifest from files already staged in Git."""
from hashlib import sha256
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent.parent
paths = subprocess.check_output(["git", "ls-files", "--cached", "-z"], cwd=root).split(b"\0")
lines = []
for raw in paths:
    if not raw:
        continue
    relative = raw.decode("utf-8")
    if relative == "SHA256SUMS":
        continue
    if "\n" in relative or "\r" in relative:
        raise ValueError(f"Unsupported filename in manifest: {relative!r}")
    data = (root / relative).read_bytes()
    lines.append(f"{sha256(data).hexdigest()}  {relative}\n")
(root / "SHA256SUMS").write_text("".join(sorted(lines)), encoding="utf-8")
print(f"Записано контрольных сумм: {len(lines)}.")
