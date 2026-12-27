"""Retrieve SEC foreign issuer filing metadata and preserve original document links."""

import json
import logging
import time
import urllib.request
from pathlib import Path

LOGGER = logging.getLogger(__name__)


def submissions(cik: int, cache: Path, user_agent: str) -> dict:
    """Download a reusable raw submission inventory, or read a dated cache."""
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / f"CIK{cik:010d}-submissions.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    if "@" not in user_agent:
        raise ValueError("SEC_USER_AGENT needs a contactable email")
    url = f"https://data.sec.gov/submissions/CIK{cik:010d}.json"
    request = urllib.request.Request(url, headers={"User-Agent": user_agent})
    time.sleep(0.25)
    with urllib.request.urlopen(request, timeout=45) as response:
        data = json.load(response)
    if int(data.get("cik", -1)) != cik:
        raise ValueError("unexpected SEC submission identity")
    path.write_text(json.dumps(data), encoding="utf-8")
    LOGGER.info("SEC submissions retrieved cik=%s", cik)
    return data


def filing_document(url: str, output: Path, user_agent: str) -> None:
    """Download one explicitly selected official SEC filing document."""
    if not url.startswith("https://www.sec.gov/Archives/edgar/data/") or "@" not in user_agent:
        raise ValueError("invalid SEC document URL or User-Agent")
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        return
    request = urllib.request.Request(url, headers={"User-Agent": user_agent})
    time.sleep(0.25)
    with urllib.request.urlopen(request, timeout=60) as response:
        content = response.read()
    if not content or b"Request Rate Threshold Exceeded" in content[:10000]:
        raise ValueError("SEC document unavailable")
    temp = output.with_suffix(output.suffix + ".tmp")
    temp.write_bytes(content)
    temp.replace(output)
    LOGGER.info("SEC filing retrieved filename=%s", output.name)
