"""Verify portable market-history semantics across CSV and Yahoo adapters.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (unittest, tempfile, csv, json, hashlib, logging) | yes | tests |
| market_data.interface.history | yes | typed domain contract |
| market_data.provider.yahoo, csv_history | yes | adapters under test |

Call Flow
---------
MarketDataContractTest
    ├── _fixture / _transport -> YahooHistoryProvider.fetch()
    ├── _csv -> CsvHistoryProvider.fetch()
    └── assert normalized values, failures and sanitized source observations

Pipeline / Helper Map
---------------------
_fixture creates two synthetic source observations; _transport freezes the raw
response bytes. _csv writes equivalent portable rows, with selectable invalid
volume or reversed dates. Provider adapters receive injected clocks/transports.

Failure scenario
----------------
Latent defect shape, not a live incident: an intraday snapshot with requested
cutoff 20:00 UTC on 2024-01-03 could return its 21:00-close session as complete.
An example wrong result is dates [2024-01-02, 2024-01-03] before 21:00.

Cause and effect
----------------
A calendar date is not sufficient to establish completion; an intraday bar may
alter momentum classification. Missing values and corrupt cache bytes likewise
must not silently become usable price evidence.

Data to reproduce
-----------------
Synthetic two-session BE/USD NYQ chart JSON and equivalent CSV, source timestamps
2024-01-02 and 2024-01-03, last scheduled close 21:00 UTC and retrieval 22:00 UTC.
No provider network is used; all values and error cases are invented fixtures.

Steps to reproduce
------------------
python -m pytest tests/market_momentum/test_market_data.py -q

How to verify fix
-----------------
The early cutoff and live retrieval tests must exclude January 3. Equivalent
source, positive boundaries and cached replay tests must still succeed. Invalid
price/volume, unordered dates, missing source, tampered snapshot and naive
cutoff tests must still fail explicitly. Logging tests must preserve outcome
and category but no source URI, secret or raw payload.

Boundary Ownership
------------------
This downstream test module owns market-history contract verification only. It
imports adapters for direct testing, not application/business or telemetry
implementation; it constructs no real network clients or financial orders.
"""
import csv
import hashlib
import json
import tempfile
import unittest
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from logging import Logger
from pathlib import Path
from typing import Any

from market_data.interface.history import (
    MAX_SESSION_GAP_DAYS,
    Bar,
    HistoryInvalid,
    HistoryStale,
    HistoryUnavailable,
)
from market_data.provider.csv_history import CsvHistoryProvider
from market_data.provider.yahoo import YahooHistoryProvider

START: date = date(2024, 1, 2)
END: date = date(2024, 1, 3)
AFTER_CLOSE: datetime = datetime(2024, 1, 3, 22, tzinfo=UTC)
BEFORE_CLOSE: datetime = datetime(2024, 1, 3, 20, tzinfo=UTC)
MARKET_CLOSE: datetime = datetime(2024, 1, 3, 21, tzinfo=UTC)
FIELDNAMES: tuple[str, ...] = (
    "symbol", "date", "currency", "exchange", "exchange_timezone",
    "adjusted_close", "raw_close", "volume", "source_url", "split_coverage",
    "split_date", "snapshot_id", "fetched_at", "closed_at",
)


def _fixture() -> dict[str, Any]:
    """Build a synthetic chart with two sessions and known current-session close.

    Returns:
        Chart mapping with known currency, identity, prices and split event.

    Usage::

        source = _fixture()
    """
    return {"chart": {"result": [{
        "meta": {
            "symbol": "BE",
            "currency": "USD",
            "exchangeName": "NYQ",
            "exchangeTimezoneName": "America/New_York",
            "currentTradingPeriod": {"regular": {"end": MARKET_CLOSE.timestamp()}},
        },
        "timestamp": [
            datetime(2024, 1, 2, 14, 30, tzinfo=UTC).timestamp(),
            datetime(2024, 1, 3, 14, 30, tzinfo=UTC).timestamp(),
        ],
        "indicators": {
            "quote": [{"close": [10.1, 11.2], "volume": [100, 200]}],
            "adjclose": [{"adjclose": [10.0, 11.0]}],
        },
        "events": {"splits": {"x": {"date": datetime(2024, 1, 2, 14, 30,
                                                   tzinfo=UTC).timestamp()}}},
    }], "error": None}}


def _transport(payload: dict[str, Any]) -> Callable[[str, float], bytes]:
    """Freeze a deterministic fake transport for original snapshot bytes.

    Args:
        payload: Synthetic chart mapping to encode exactly once.

    Returns:
        Injected callable returning the frozen bytes, without networking.

    Usage::

        transport = _transport(_fixture())
    """
    raw = json.dumps(payload).encode()

    def download(_url: str, _timeout: float) -> bytes:
        """Return the frozen response regardless of the unused fake request."""
        return raw

    return download


def _csv(path: Path, *, bad_volume: bool = False, reverse: bool = False) -> None:
    """Write equivalent authorized-export test data; optionally violate one rule.

    Args:
        path: Temporary output path.
        bad_volume: True makes first-row volume negative.
        reverse: True reverses local session ordering.

    Returns:
        None.

    Usage::

        _csv(temporary_path)
    """
    data = [
        ("BE", "2024-01-02", "USD", "NYQ", "America/New_York", "10", "10.1",
         "-1" if bad_volume else "100", "https://example.test", "unknown",
         "2024-01-02", "fixture-id", AFTER_CLOSE.isoformat(), ""),
        ("BE", "2024-01-03", "USD", "NYQ", "America/New_York", "11", "11.2",
         "200", "https://example.test", "unknown", "", "fixture-id",
         AFTER_CLOSE.isoformat(), MARKET_CLOSE.isoformat()),
    ]
    if reverse:
        data.reverse()
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(FIELDNAMES)
        writer.writerows(data)


class MarketDataContractTest(unittest.TestCase):
    """When equivalent source observations enter the port, meanings stay equal."""

    def test_equivalent_history_sources(self) -> None:
        """Scenario: Equivalent source observations retain the same market semantics.

        Given: Synthetic BE chart and CSV fixture, USD NYQ, same two complete sessions.
        When: Both adapters fetch the interval January 2-3 as of 22:00 UTC.
        Then: first.bars == second.bars.
              first.split_dates == second.split_dates.
              first.currency == "USD".
              first.exchange_timezone == second.exchange_timezone.
              first.split_coverage == second.split_coverage.
        Mechanism: Neither adapter changes quoted values or certifies unknown split coverage.
        Test Condition: Equivalent input histories must match on observations, split
        dates, exchange timezone and split coverage with native USD retained.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            csv_path = root / "prices.csv"
            _csv(csv_path)
            yahoo = YahooHistoryProvider(root / "yahoo", transport=_transport(_fixture()),
                                         clock=lambda: AFTER_CLOSE)
            first = yahoo.fetch("BE", START, END, as_of_instant=AFTER_CLOSE)
            second = CsvHistoryProvider(csv_path).fetch("BE", START, END,
                                                     as_of_instant=AFTER_CLOSE)
            self.assertEqual(first.bars, second.bars)
            self.assertEqual(first.split_dates, second.split_dates)
            self.assertEqual(first.currency, "USD")
            self.assertEqual(first.exchange_timezone, second.exchange_timezone)
            self.assertEqual(first.split_coverage, second.split_coverage)

    def test_yahoo_pence_quotes_normalize_to_pounds(self) -> None:
        """UK minor-unit quotes become GBP without altering volume or raw evidence."""
        for unit in ("GBp", "GBX", "GBP"):
            with self.subTest(unit=unit), tempfile.TemporaryDirectory() as folder:
                chart = _fixture()
                result = chart["chart"]["result"][0]
                result["meta"]["currency"] = unit
                result["indicators"]["quote"][0]["close"] = [1010, 1120]
                result["indicators"]["adjclose"][0]["adjclose"] = [1000, 1100]
                transport = _transport(chart)
                yahoo = YahooHistoryProvider(Path(folder), transport=transport,
                                             clock=lambda: AFTER_CLOSE)
                history = yahoo.fetch("BE", START, END, as_of_instant=AFTER_CLOSE)
                divisor = 1 if unit == "GBP" else 100
                self.assertEqual(history.currency, "GBP")
                self.assertEqual(history.bars[0].adjusted_close, 1000 / divisor)
                self.assertEqual(history.bars[0].raw_close, 1010 / divisor)
                self.assertEqual(history.bars[0].volume, 100)
                self.assertEqual(history.snapshot_id,
                                 hashlib.sha256(transport("", 0)).hexdigest())

    def test_csv_snapshot_lineage(self) -> None:
        """Scenario: Original export snapshot and actual byte digest remain distinct.

        Given: Synthetic prices.csv with upstream snapshot "fixture-id".
        When: CsvHistoryProvider.fetch reads it.
        Then: upstream_snapshot_id == "fixture-id".
              snapshot_id == SHA-256 of actual prices.csv.
        Mechanism: Export identity and the adapter's exact-byte fingerprint serve different roles.
        Test Condition: History records the original identifier and independently
        verifies current export bytes rather than trusting the upstream name as a hash.
        """
        with tempfile.TemporaryDirectory() as folder:
            csv_path = Path(folder) / "prices.csv"
            _csv(csv_path)
            history = CsvHistoryProvider(csv_path).fetch("BE", START, END)
            self.assertEqual(history.upstream_snapshot_id, "fixture-id")
            self.assertEqual(history.snapshot_id, hashlib.sha256(csv_path.read_bytes()).hexdigest())

    def test_intraday_cutoff_excludes_future_session(self) -> None:
        """Scenario: A close scheduled after the evaluation instant is excluded.

        Given: Synthetic BE January 3 close 21:00 UTC, snapshot retrieved at 22:00 UTC.
        When: Both adapters fetch with an evaluation instant of 20:00 UTC on January 3.
        Then: Returned dates equal [2024-01-02].
        Mechanism: The lesser retrieval/evaluation cutoff must precede the known close.
        Test Condition: Only the January 2 session enters the normalized History;
        neither source may expose the future January 3 close.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            csv_path = root / "prices.csv"
            _csv(csv_path)
            providers = [
                YahooHistoryProvider(root / "yahoo", transport=_transport(_fixture()),
                                     clock=lambda: AFTER_CLOSE),
                CsvHistoryProvider(csv_path),
            ]
            for provider in providers:
                with self.subTest(provider=type(provider).__name__):
                    history = provider.fetch("BE", START, END, as_of_instant=BEFORE_CLOSE)
                    self.assertEqual([session.date for session in history.bars], [START])

    def test_at_close_accepts_session(self) -> None:
        """Scenario: A known close exactly at the evaluation cutoff is eligible.

        Given: Synthetic BE January 3 close 21:00 UTC, retrieval at 22:00 UTC.
        When: Yahoo fetches with evaluation instant exactly 21:00 UTC.
        Then: Returned dates equal [2024-01-02, 2024-01-03].
        Mechanism: The eligibility test uses close <= cutoff, not strict inequality.
        Test Condition: Both complete local dates remain present at the inclusive cutoff.
        """
        with tempfile.TemporaryDirectory() as folder:
            provider = YahooHistoryProvider(Path(folder), transport=_transport(_fixture()),
                                            clock=lambda: AFTER_CLOSE)
            history = provider.fetch("BE", START, END, as_of_instant=MARKET_CLOSE)
            self.assertEqual([session.date for session in history.bars], [START, END])

    def test_date_only_does_not_override_retrieval_instant(self) -> None:
        """Scenario: A requested local date does not authorize live observations.

        Given: Synthetic chart retrieved January 3 at 20:00 UTC, close is 21:00 UTC.
        When: Yahoo fetches through January 3 with no explicit evaluation instant.
        Then: Returned dates equal [2024-01-02].
        Mechanism: The actual retrieval timestamp is a mandatory upper cutoff.
        Test Condition: Date-only mode excludes the incomplete January 3 session.
        """
        with tempfile.TemporaryDirectory() as folder:
            yahoo = YahooHistoryProvider(Path(folder), transport=_transport(_fixture()),
                                         clock=lambda: BEFORE_CLOSE)
            history = yahoo.fetch("BE", START, END)
            self.assertEqual([session.date for session in history.bars], [START])

    def test_cached_snapshot_replays_exact_bytes(self) -> None:
        """Scenario: Cached offline execution reproduces precisely the original snapshot.

        Given: Synthetic chart response preserved by an initial fetch at 22:00 UTC.
        When: A cache-only provider re-fetches that same request.
        Then: First and second History are exactly equal.
              SHA-256 of preserved raw file == first.snapshot_id.
        Mechanism: The request pointer retains fetch instant and checked raw digest.
        Test Condition: A later cached fetch is deterministic and uses the preserved bytes.
        """
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder)
            provider = YahooHistoryProvider(cache, transport=_transport(_fixture()),
                                            clock=lambda: AFTER_CLOSE)
            first = provider.fetch("BE", START, END)
            second = YahooHistoryProvider(cache, cache_only=True).fetch("BE", START, END)
            self.assertEqual(first, second)
            raw = (cache / f"{first.snapshot_id}.raw.json").read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), first.snapshot_id)

    def test_tampered_snapshot_is_rejected(self) -> None:
        """Scenario: Cache corruption is not treated as a valid market-history snapshot.

        Given: Synthetic Yahoo chart cached correctly, then raw file changed to b"tampered".
        When: A cache-only provider fetches the exact same request.
        Then: HistoryInvalid is raised.
        Mechanism: The source pointer's raw SHA-256 must match the file bytes.
        Test Condition: Corruption causes a typed rejection instead of an empty history.
        """
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder)
            provider = YahooHistoryProvider(cache, transport=_transport(_fixture()),
                                            clock=lambda: AFTER_CLOSE)
            first = provider.fetch("BE", START, END)
            (cache / f"{first.snapshot_id}.raw.json").write_bytes(b"tampered")
            with self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(cache, cache_only=True).fetch("BE", START, END)

    def test_invalid_price_rejected(self) -> None:
        """Scenario: Nonpositive, nonfinite or nonnumeric prices cannot enter the contract.

        Given: Synthetic one-session prices 0, NaN, infinity, -1, "12", and True.
        When: Bar is constructed with each value and volume 1.
        Then: HistoryInvalid is raised in each case.
        Mechanism: A valid adjusted close must be a finite strictly positive number.
        Test Condition: None of the six invalid values produce a Bar.
        """
        for price in (0, float("nan"), float("inf"), -1, "12", True):
            with self.subTest(price=price), self.assertRaises(HistoryInvalid):
                Bar(START, price, 1)

    def test_minimum_positive_price_and_nonnegative_volume(self) -> None:
        """Scenario: Boundary-adjacent valid prices and volumes are not falsely rejected.

        Given: Synthetic positive prices 1 and 2; volumes 0 and 1.
        When: Bar is constructed for either numeric pair.
        Then: Session adjusted close and volume equal input pair exactly.
        Mechanism: A positive price and a nonnegative integer volume are allowed.
        Test Condition: Both adjacent valid domain values are retained without coercion.
        """
        for price, volume in ((1, 0), (2, 1)):
            with self.subTest(price=price, volume=volume):
                session = Bar(START, price, volume)
                self.assertEqual((session.adjusted_close, session.volume), (price, volume))

    def test_negative_volume_rejected_by_csv(self) -> None:
        """Scenario: A CSV source containing a negative volume violates the contract.

        Given: Synthetic portable export first session volume -1.
        When: CsvHistoryProvider fetches January 2-3.
        Then: HistoryInvalid is raised.
        Mechanism: Volume is unsigned domain data, not an inferred missing observation.
        Test Condition: The entire request fails explicitly when an invalid row exists.
        """
        with tempfile.TemporaryDirectory() as folder:
            csv_path = Path(folder) / "invalid.csv"
            _csv(csv_path, bad_volume=True)
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(csv_path).fetch("BE", START, END)

    def test_unordered_csv_rejected(self) -> None:
        """Scenario: Reverse-ordered session records are not silently sorted.

        Given: Synthetic export with dates January 3 followed by January 2.
        When: CsvHistoryProvider fetches January 2-3.
        Then: HistoryInvalid is raised.
        Mechanism: Original chronological order is a mandatory source contract.
        Test Condition: Unordered source data is rejected rather than rewritten.
        """
        with tempfile.TemporaryDirectory() as folder:
            csv_path = Path(folder) / "invalid.csv"
            _csv(csv_path, reverse=True)
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(csv_path).fetch("BE", START, END)

    def test_missing_yahoo_price_rejected(self) -> None:
        """Scenario: Missing adjusted close on a completed day is not silently discarded.

        Given: Synthetic Yahoo first completed session adjusted close None.
        When: Yahoo fetches January 2-3 at 22:00 UTC.
        Then: HistoryInvalid is raised.
        Mechanism: No complete normalized session can have missing adjusted price.
        Test Condition: Missing observation fails the request rather than narrowing history.
        """
        with tempfile.TemporaryDirectory() as folder:
            malformed = _fixture()
            malformed["chart"]["result"][0]["indicators"]["adjclose"][0]["adjclose"][0] = None
            provider = YahooHistoryProvider(Path(folder), transport=_transport(malformed),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_missing_source_fails_explicitly(self) -> None:
        """Scenario: Missing source must be represented as unavailable, not no signal.

        Given: Empty temporary cache and missing CSV file.
        When: Cache-only Yahoo and CSV adapters fetch January 2-3.
        Then: HistoryUnavailable is raised for both.
        Mechanism: Both physical source boundaries fail before emitting History.
        Test Condition: Missing source yields a typed unavailable error for either adapter.
        """
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder)
            providers = [YahooHistoryProvider(cache, cache_only=True),
                         CsvHistoryProvider(cache / "missing.csv")]
            for provider in providers:
                with self.subTest(provider=type(provider).__name__), self.assertRaises(
                    HistoryUnavailable
                ):
                    provider.fetch("BE", START, END)

    def test_naive_cutoff_rejected(self) -> None:
        """Scenario: A timezone-naive evaluation cutoff is inadmissible.

        Given: Synthetic cutoff datetime(2024, 1, 3), without tzinfo.
        When: Cache-only Yahoo fetches with that explicit cutoff.
        Then: HistoryInvalid is raised.
        Mechanism: Request validation precedes any source or cache access.
        Test Condition: Naive time cannot be silently interpreted as a market timestamp.
        """
        with tempfile.TemporaryDirectory() as folder:
            provider = YahooHistoryProvider(Path(folder), cache_only=True)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END, as_of_instant=datetime(2024, 1, 3))

    def test_nonpositive_timeout_rejected(self) -> None:
        """Scenario: Zero and negative timeout cannot configure source retrieval.

        Given: Synthetic timeout seconds -1 and 0.
        When: YahooHistoryProvider is constructed with either timeout.
        Then: HistoryInvalid is raised.
        Mechanism: An adapter must bound each network operation by a positive duration.
        Test Condition: Both invalid values fail provider construction.
        """
        for timeout in (-1, 0):
            with self.subTest(timeout=timeout), self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(Path("/tmp"), timeout=timeout)

    def test_positive_timeout_accepted(self) -> None:
        """Scenario: The minimum integer positive timeout is accepted.

        Given: Synthetic timeout one second.
        When: YahooHistoryProvider is configured with that timeout.
        Then: provider.timeout == 1.
        Mechanism: The validation permits positive timeout values.
        Test Condition: Exactly one second is retained.
        """
        provider = YahooHistoryProvider(Path("/tmp"), timeout=1)
        self.assertEqual(provider.timeout, 1)



class MarketDataSourceTest(unittest.TestCase):
    """Verify the physical source boundary and sanitized operational evidence."""

    def test_source_logger_sanitizes_success(self) -> None:
        """Scenario: Physical source logging preserves evidence without leaking source data.

        Given: Synthetic Yahoo response with BE metadata and URL query parameters.
        When: Fetch succeeds with a test Logger at DEBUG.
        Then: Record outcomes == ["start", "ok"] and final operation == "snapshot_http".
              Final count is positive and duration_ms >= 0.
              Output omits "period1=", "adjusted_close", and the raw payload.
        Mechanism: Snapshot observer logs safe operation/duration/byte-count fields only.
        Test Condition: Exactly two source lifecycle records include completion facts
        while omitting the request URI and source data.
        """
        with tempfile.TemporaryDirectory() as folder:
            logger = Logger("market-data-test")
            payload = _fixture()
            provider = YahooHistoryProvider(Path(folder), transport=_transport(payload),
                                            clock=lambda: AFTER_CLOSE, logger=logger)
            with self.assertLogs(logger, level="DEBUG") as captured:
                provider.fetch("BE", START, END)
            self.assertEqual([record.outcome for record in captured.records], ["start", "ok"])
            self.assertEqual(captured.records[-1].operation, "snapshot_http")
            self.assertGreater(captured.records[-1].count, 0)
            self.assertGreaterEqual(captured.records[-1].duration_ms, 0)
            records = repr([record.__dict__ for record in captured.records])
            self.assertNotIn("period1=", records)
            self.assertNotIn("adjusted_close", records)
            self.assertNotIn(json.dumps(payload), records)

    def test_source_logger_sanitizes_expected_failure(self) -> None:
        """Scenario: A missing export logs its error category without revealing its path.

        Given: A nonexistent file named "private-user-export.csv" and test Logger.
        When: CSV fetch attempts to read it.
        Then: HistoryUnavailable is raised.
              Warning record reason_code == "HistoryUnavailable", operation == "snapshot_read".
              Log record does not contain "private-user-export.csv".
        Mechanism: The adapter emits category, not exception text or source identifier.
        Test Condition: Typed failure and one sanitized warning survive logging;
        the sensitive local path never enters record fields.
        """
        with tempfile.TemporaryDirectory() as folder:
            logger = Logger("market-data-test")
            provider = CsvHistoryProvider(Path(folder) / "private-user-export.csv", logger=logger)
            with self.assertLogs(logger, level="WARNING") as captured, self.assertRaises(
                HistoryUnavailable
            ):
                provider.fetch("BE", START, END)
            self.assertEqual(captured.records[0].reason_code, "HistoryUnavailable")
            self.assertEqual(captured.records[0].operation, "snapshot_read")
            self.assertNotIn("private-user-export.csv", repr(captured.records[0].__dict__))

    def test_chart_error_is_unavailable(self) -> None:
        """Scenario: A source-reported chart error is an unavailable observation.

        Given: Synthetic chart response with error={"code": "Not Found"}, result=None.
        When: Yahoo fetches the requested dates.
        Then: HistoryUnavailable is raised.
        Mechanism: A provider error precedes normalization and cannot produce observations.
        Test Condition: No market history is returned for a chart-level source error.
        """
        with tempfile.TemporaryDirectory() as folder:
            fixture = {"chart": {"error": {"code": "Not Found"}, "result": None}}
            provider = YahooHistoryProvider(Path(folder), transport=_transport(fixture),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryUnavailable):
                provider.fetch("BE", START, END)

    def test_chart_request_identity_mismatch(self) -> None:
        """Scenario: A response for a different security must not enter the requested history.

        Given: Synthetic Yahoo chart whose metadata symbol is ENR.DE, requested symbol BE.
        When: The Yahoo adapter fetches BE.
        Then: HistoryInvalid is raised.
        Mechanism: Exact listing identity is validated before source prices are normalized.
        Test Condition: Data for a mismatched security is explicitly rejected.
        """
        with tempfile.TemporaryDirectory() as folder:
            fixture = _fixture()
            fixture["chart"]["result"][0]["meta"]["symbol"] = "ENR.DE"
            provider = YahooHistoryProvider(Path(folder), transport=_transport(fixture),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_chart_indicator_lengths_mismatch(self) -> None:
        """Scenario: Parallel source indicators must have equal session counts.

        Given: Synthetic Yahoo JSON with two timestamps but one adjusted-close value.
        When: Yahoo fetches the two-session interval.
        Then: HistoryInvalid is raised.
        Mechanism: Array-length validation prevents wrong date-to-price pairing.
        Test Condition: Misaligned indicator arrays are rejected before any History is returned.
        """
        with tempfile.TemporaryDirectory() as folder:
            fixture = _fixture()
            fixture["chart"]["result"][0]["indicators"]["adjclose"][0]["adjclose"] = [10.0]
            provider = YahooHistoryProvider(Path(folder), transport=_transport(fixture),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_csv_missing_required_header(self) -> None:
        """Scenario: A CSV export missing required provenance columns is invalid.

        Given: Synthetic CSV with header "symbol,date,adjusted_close" and one BE row.
        When: CsvHistoryProvider attempts to fetch BE.
        Then: HistoryInvalid is raised.
        Mechanism: The v1 portable schema requires identity, price, volume and provenance.
        Test Condition: Shape alone with missing provenance cannot yield a History.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "missing-columns.csv"
            path.write_text("symbol,date,adjusted_close\nBE,2024-01-02,10\n", encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_csv_duplicate_session_rejected(self) -> None:
        """Scenario: Duplicate source session dates cannot silently enter history.

        Given: Synthetic valid two-row export with its final dated record appended again.
        When: CSV adapter fetches BE.
        Then: HistoryInvalid is raised.
        Mechanism: Ordered session dates must be strictly unique before cutoff selection.
        Test Condition: The duplicate cannot be deduplicated or silently discarded.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "duplicate.csv"
            _csv(path)
            content = path.read_text(encoding="utf-8")
            path.write_text(content + content.splitlines()[-1] + "\n", encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_csv_inconsistent_currency_rejected(self) -> None:
        """Scenario: A single listed security cannot mix currencies in one history.

        Given: Synthetic export with BE's first row USD, second row changed to EUR.
        When: CSV adapter fetches the two-session range.
        Then: HistoryInvalid is raised.
        Mechanism: Provenance identity consistency is checked across matching rows.
        Test Condition: Currency mismatch prevents the source from returning a History.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "mixed.csv"
            _csv(path)
            lines = path.read_text(encoding="utf-8").splitlines()
            lines[-1] = lines[-1].replace("USD", "EUR")
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_unexpected_source_error_redacted(self) -> None:
        """Scenario: Unexpected transport failure logs its class but not exception content.

        Given: Synthetic transport raises RuntimeError("secret-url-token").
        When: Yahoo fetches with a test logger.
        Then: RuntimeError is re-raised.
              ERROR record outcome == "error", reason_code == "RuntimeError".
              Captured error record omits "secret-url-token".
        Mechanism: Observer records exception type and duration without exception text.
        Test Condition: Unexpected failures retain original control flow; log content is safe.
        """
        def fail_transport(_source: str, _timeout: float) -> bytes:
            """Raise an unexpected transport exception with an invented secret marker."""
            raise RuntimeError("secret-url-token")

        with tempfile.TemporaryDirectory() as folder:
            logger = Logger("market-data-test")
            provider = YahooHistoryProvider(Path(folder), transport=fail_transport, logger=logger)
            with self.assertLogs(logger, level="ERROR") as captured, self.assertRaises(
                RuntimeError
            ):
                provider.fetch("BE", START, END)
            self.assertEqual(captured.records[0].outcome, "error")
            self.assertEqual(captured.records[0].reason_code, "RuntimeError")
            self.assertNotIn("secret-url-token", repr(captured.records[0].__dict__))

    def test_cached_source_logger_reports_cache_operation(self) -> None:
        """Scenario: Cached retrieval and physical network retrieval are distinct evidence.

        Given: Synthetic Yahoo snapshot preserved by an initial fetch.
        When: Cache-only Yahoo fetches the same request with a test logger.
        Then: Completion record operation == "snapshot_cache" and outcome == "ok".
        Mechanism: An existing cache pointer selects the cache rather than HTTP boundary.
        Test Condition: A successful cache hit carries an unambiguous operation label.
        """
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder)
            YahooHistoryProvider(cache, transport=_transport(_fixture()),
                                 clock=lambda: AFTER_CLOSE).fetch("BE", START, END)
            logger = Logger("market-data-test")
            provider = YahooHistoryProvider(cache, cache_only=True, logger=logger)
            with self.assertLogs(logger, level="INFO") as captured:
                provider.fetch("BE", START, END)
            self.assertEqual(captured.records[0].operation, "snapshot_cache")
            self.assertEqual(captured.records[0].outcome, "ok")


class MarketDataFreshnessTest(unittest.TestCase):
    """Verify the conservative freshness threshold at the public fetch boundary."""

    def test_latest_observation_at_freshness_limit(self) -> None:
        """Scenario: The maximum tolerated calendar-day freshness gap is accepted.

        Given: Synthetic last complete session January 3 and requested end January 10,
               exactly seven calendar days after the last observation.
        When: Both adapters fetch through that date.
        Then: Each returned last session date equals January 3.
        Mechanism: The freshness gate uses gap > MAX_SESSION_GAP_DAYS, not >=.
        Test Condition: Exactly seven days is accepted without inferring calendar closures.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            csv_path = root / "prices.csv"
            _csv(csv_path)
            providers = [
                YahooHistoryProvider(root / "yahoo", transport=_transport(_fixture()),
                                     clock=lambda: AFTER_CLOSE),
                CsvHistoryProvider(csv_path),
            ]
            for provider in providers:
                with self.subTest(provider=type(provider).__name__):
                    cutoff = END + timedelta(days=MAX_SESSION_GAP_DAYS)
                    history = provider.fetch("BE", START, cutoff)
                    self.assertEqual(history.bars[-1].date, END)

    def test_latest_observation_beyond_freshness_limit(self) -> None:
        """Scenario: A gap one day beyond the freshness limit is stale.

        Given: Synthetic last session January 3; requested end January 11,
               eight calendar days after the last observation.
        When: Both adapters request the interval ending January 11.
        Then: HistoryStale is raised by either adapter.
        Mechanism: A gap exceeding seven days cannot represent a reliable current signal.
        Test Condition: The stale cutoff is enforced by public fetch, not only an internal helper.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            csv_path = root / "prices.csv"
            _csv(csv_path)
            providers = [
                YahooHistoryProvider(root / "yahoo", transport=_transport(_fixture()),
                                     clock=lambda: AFTER_CLOSE),
                CsvHistoryProvider(csv_path),
            ]
            for provider in providers:
                with self.subTest(provider=type(provider).__name__), self.assertRaises(
                    HistoryStale
                ):
                    provider.fetch("BE", START, END + timedelta(days=MAX_SESSION_GAP_DAYS + 1))

    def test_as_of_cutoff_bounds_freshness_interval(self) -> None:
        """Scenario: The explicit as-of exchange-local date limits freshness evaluation.

        Given: Synthetic last close January 3, requested January 11,
               evaluation instant January 3 22:00 UTC.
        When: CSV fetch receives the explicit instant.
        Then: Last returned session date equals January 3.
        Mechanism: Freshness is measured against the earlier requested end and local as-of date.
        Test Condition: A historical evaluation is not falsely stale merely because end is later.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "prices.csv"
            _csv(path)
            history = CsvHistoryProvider(path).fetch(
                "BE", START, END + timedelta(days=MAX_SESSION_GAP_DAYS + 1),
                as_of_instant=AFTER_CLOSE,
            )
            self.assertEqual(history.bars[-1].date, END)
