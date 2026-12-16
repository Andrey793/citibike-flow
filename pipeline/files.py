"""Small, explicit helpers for manifests and month names."""

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
from uuid import uuid4


def month_start(value):
    result = datetime.strptime(value, "%Y-%m").date()
    if result.strftime("%Y-%m") != value:
        raise ValueError("Month must use YYYY-MM.")
    return result


def shift_month(value, offset):
    current = month_start(value)
    number = current.year * 12 + current.month - 1 + offset
    return f"{number // 12:04d}-{number % 12 + 1:02d}"


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def checksum(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text())


def write_json(path, value):
    """Publish a complete manifest with an atomic rename on the same disk."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("w") as output:
            json.dump(value, output, indent=2, allow_nan=False, default=str)
            output.flush()
            os.fsync(output.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
