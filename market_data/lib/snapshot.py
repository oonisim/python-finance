"""Persist complete bytes atomically on the local filesystem.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (os, tempfile, pathlib) | yes | atomic filesystem writes |

Call Flow
---------
atomic_write(path, payload)
    ├── write and flush temporary file beside destination
    ├── fsync and os.replace
    └── remove temporary file if present

Pipeline / Helper Map
---------------------
One public persistence operation; temporary-path cleanup is internal.

Core Mechanism
--------------
Readers see an old complete file or a new complete file, not a partially written
payload. Filesystem errors propagate to the caller that owns domain error policy.

Boundary Ownership
------------------
This infrastructure helper owns only atomic byte writes. It imports stdlib only;
it does not import service contracts, providers or applications, interpret prices,
construct cache keys, validate provenance or choose retention policy.
"""
import os
import tempfile
from pathlib import Path


def atomic_write(path: Path, payload: bytes) -> None:
    """Publish a complete byte payload atomically even under concurrent fetches.

    The temporary file shares the destination filesystem so replacing the path
    cannot expose a partial snapshot to a concurrent reader.

    Args:
        path: Destination path whose parent directory already exists.
        payload: Bytes to publish without serialization or transformation.

    Returns:
        None.

    Raises:
        OSError: File creation, synchronization, replacement or cleanup fails.

    Usage::

        atomic_write(Path("cache/snapshot.json"), b"{}")
    """
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
