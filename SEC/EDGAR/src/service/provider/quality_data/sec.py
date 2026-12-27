"""SEC company facts adapter with a reusable dated local cache."""

import json
import logging
import time
import urllib.request
from pathlib import Path

LOGGER = logging.getLogger(__name__)


class SecCompanyFacts:  # pylint: disable=too-few-public-methods  # single capability
    """Retrieve and validate company facts; local cache is independent of policy."""

    def __init__(self, cache: Path, user_agent: str, interval: float = 0.25):
        self.cache = cache
        self.user_agent = user_agent
        self.interval = interval
        self.cache.mkdir(parents=True, exist_ok=True)

    def get(self, cik: int) -> dict:
        """Read cache or obtain a single original SEC document."""
        path = self.cache / f"CIK{cik:010d}.json"
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if int(data.get("cik", -1)) != cik or not isinstance(data.get("facts"), dict):
                raise ValueError("invalid cached SEC company facts")
            return data
        if "@" not in self.user_agent:
            raise ValueError("SEC_USER_AGENT needs a contactable email")
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
        request = urllib.request.Request(url, headers={"User-Agent": self.user_agent})
        started = time.monotonic()
        try:
            time.sleep(self.interval)
            with urllib.request.urlopen(request, timeout=45) as response:
                data = json.load(response)
            if int(data.get("cik", -1)) != cik or not isinstance(data.get("facts"), dict):
                raise ValueError("invalid SEC company facts")
            temp = path.with_suffix(".tmp")
            temp.write_text(json.dumps(data), encoding="utf-8")
            temp.replace(path)
            LOGGER.info(
                "SEC retrieval complete cik=%s duration=%.2f", cik, time.monotonic() - started
            )
            return data
        except (OSError, ValueError) as exc:
            LOGGER.warning("SEC retrieval failed cik=%s error=%s", cik, type(exc).__name__)
            raise
