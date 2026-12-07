#!/usr/bin/env python3
"""Regenerate the deliverable manifest from the blobs staged in Git."""
from hashlib import sha256
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent.parent
raw_entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=root).split(b"\0")
entries = []
for entry in raw_entries:
    if not entry:
        continue
    metadata, raw_path = entry.split(b"\t", 1)
    mode, object_id, stage = metadata.split()
    relative = raw_path.decode("utf-8")
    if relative == "SHA256SUMS":
        continue
    if stage != b"0" or mode not in (b"100644", b"100755"):
        raise ValueError(f"Unsupported or unmerged Git entry: {relative!r}")
    if "\n" in relative or "\r" in relative:
        raise ValueError(f"Unsupported filename in manifest: {relative!r}")
    entries.append((relative, object_id))

lines = []
process = subprocess.Popen(["git", "cat-file", "--batch"], cwd=root,
                           stdin=subprocess.PIPE, stdout=subprocess.PIPE)
assert process.stdin is not None and process.stdout is not None
try:
    for relative, object_id in entries:
        process.stdin.write(object_id + b"\n")
        process.stdin.flush()
        header = process.stdout.readline().split()
        if len(header) != 3 or header[0] != object_id or header[1] != b"blob":
            raise RuntimeError(f"Cannot read Git blob for {relative!r}")
        remaining = int(header[2])
        digest = sha256()
        while remaining:
            block = process.stdout.read(min(remaining, 1024 * 1024))
            if not block:
                raise RuntimeError(f"Truncated Git blob for {relative!r}")
            digest.update(block)
            remaining -= len(block)
        if process.stdout.read(1) != b"\n":
            raise RuntimeError(f"Invalid Git blob separator for {relative!r}")
        lines.append(f"{digest.hexdigest()}  {relative}\n")
finally:
    process.stdin.close()
    process.stdout.close()
    process.wait()
if process.returncode:
    raise RuntimeError("git cat-file failed")
(root / "SHA256SUMS").write_text("".join(sorted(lines)), encoding="utf-8")
print(f"Записано контрольных сумм: {len(lines)}.")
