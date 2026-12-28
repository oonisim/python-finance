"""Verify high-risk adjacent provider contract, source and snapshot failure paths.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python stdlib (csv, tempfile, unittest, datetime, hashlib, json) | yes | synthetic fixtures |
| market_data | yes | interfaces, physical data adapters and snapshot infrastructure |
| test_market_data | yes | shared synthetic market fixtures |

Call Flow
---------
HistoryInvariantTest -> immutable History and Bar contract
YahooAdjacentFailureTest -> chart adapter -> cache / transport / normalization
CsvAdjacentFailureTest -> export adapter -> cache / normalization

Pipeline / Helper Map
---------------------
_valid_history creates a portable two-session source-independent fixture.
_fixture, _transport and _csv are the existing reusable synthetic source builders.

Failure scenario
----------------
Latent defect: cached Yahoo retrieval pointer can claim a later timestamp than the
actual raw response, wrongly admitting a session closed after original retrieval.
Example: 20:00 UTC retrieval edited to 22:00 UTC for market close at 21:00 UTC.
Malformed source schema, currency and timestamps must also remain typed failures.

Cause and effect
----------------
A raw body hash alone cannot authenticate its retrieval timestamp. Metadata
fingerprints and valid data contracts prevent corrupted evidence from changing
a signal or misleading the application.

Data to reproduce
-----------------
Synthetic BE chart and export fixture, January 2 and January 3 2024. Negative
fixtures deliberately alter original metadata, JSON, CSV columns or source timestamps.
These are synthetic latent-risk regressions, not reported live provider incidents.

Steps to reproduce
------------------
python -m pytest tests/market_momentum/test_market_data_adjacent.py -q

How to verify fix
-----------------
Valid provenance and timestamp variants remain accepted; malformed or corrupted
sources produce HistoryInvalid/HistoryUnavailable and no usable market observation.

Boundary Ownership
------------------
Downstream verification only: imports portable contracts and explicit providers;
no real network client, investment logic, account or portfolio data. Fixture
helpers do not import production workflow or alter app decisions.
"""
import csv
import hashlib
import io
import json
import tempfile
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from logging import Logger
from pathlib import Path
from unittest.mock import patch
from urllib.error import URLError

from market_data.interface.history import (
    Bar,
    History,
    HistoryInvalid,
    HistoryUnavailable,
    parse_instant,
)
from market_data.lib.snapshot import atomic_write
from market_data.provider.csv_history import CsvHistoryProvider
from market_data.provider.yahoo import YahooHistoryProvider
from tests.market_momentum.test_market_data import (
    AFTER_CLOSE,
    BEFORE_CLOSE,
    END,
    MARKET_CLOSE,
    START,
    _csv,
    _fixture,
    _transport,
)


def _valid_history() -> History:
    """Build a valid provider-independent history for isolated invariant tests.

    Returns:
        Two ordered complete BE sessions with synthetic provenance.

    Usage::

        history = _valid_history()
    """
    return History(
        "BE", "USD", "NYQ", "America/New_York", "https://example.test",
        (Bar(START, 10.0, None), Bar(END, 11.0, 0, closed_at=MARKET_CLOSE)),
        (), "unknown", "unknown", "synthetic-snapshot", AFTER_CLOSE,
    )


class HistoryInvariantTest(unittest.TestCase):
    """Cover malformed and boundary-adjacent provider-independent value objects."""

    def test_nonempty_immutable_sessions_required(self) -> None:
        """Scenario: A History cannot represent an empty or mutable session collection.

        Given: Valid synthetic History with its bars replaced by () or a list.
        When: Each replacement is constructed through the dataclass contract.
        Then: HistoryInvalid is raised for each replacement.
        Mechanism: The immutable tuple and nonempty requirements precede all access.
        Test Condition: Neither empty nor mutable bars can enter application logic.
        """
        history = _valid_history()
        for bars in ((), list(history.bars)):
            with self.subTest(bars=bars), self.assertRaises(HistoryInvalid):
                replace(history, bars=bars)

    def test_history_currency_shape_invalid(self) -> None:
        """Scenario: Invalid currency representation is not normalized silently.

        Given: Synthetic valid History, currency variants "US", "usd", "EU1", "€UR".
        When: Each variant is constructed as the history currency.
        Then: HistoryInvalid is raised for all variants.
        Mechanism: Portable currency contract requires uppercase ASCII three-letter syntax.
        Test Condition: None of the four malformed currency fields is accepted.
        """
        for currency in ("US", "usd", "EU1", "€UR"):
            with self.subTest(currency=currency), self.assertRaises(HistoryInvalid):
                replace(_valid_history(), currency=currency)

    def test_history_provenance_required(self) -> None:
        """Scenario: Empty source URI, exchange or snapshot ID is inadmissible.

        Given: Synthetic History with one of those evidence fields replaced by "".
        When: The history is re-created for each missing field.
        Then: HistoryInvalid is raised in each case.
        Mechanism: Evidence identifiers cannot be omitted from a data contract.
        Test Condition: All three missing required provenance values fail validation.
        """
        for field in ("source_url", "exchange", "snapshot_id"):
            with self.subTest(field=field), self.assertRaises(HistoryInvalid):
                replace(_valid_history(), **{field: ""})

    def test_history_unknown_volume_remains_unknown(self) -> None:
        """Scenario: Missing volume is explicit rather than silently treated as zero.

        Given: Synthetic History with first-bar None and second-bar 0 volume.
        When: Both observations are examined after construction.
        Then: History bars volumes equal (None, 0); calendar and split coverage unknown.
        Mechanism: Nullable volume and independent coverage flags retain source absence.
        Test Condition: The two distinct domain states survive without coercion.
        """
        history = _valid_history()
        self.assertEqual(tuple(item.volume for item in history.bars), (None, 0))
        self.assertEqual((history.calendar_completeness, history.split_coverage),
                         ("unknown", "unknown"))

    def test_history_invalid_coverage_rejected(self) -> None:
        """Scenario: A coverage label outside the vocabulary cannot imply verification.

        Given: Synthetic History with either coverage value "complete" instead of permitted labels.
        When: The dataclass reconstructs each variant.
        Then: HistoryInvalid is raised for both coverage fields.
        Mechanism: Only "unknown" and "verified" are portable coverage semantics.
        Test Condition: Unsupported coverage assertions are explicitly rejected.
        """
        for field in ("split_coverage", "calendar_completeness"):
            with self.subTest(field=field), self.assertRaises(HistoryInvalid):
                replace(_valid_history(), **{field: "complete"})

    def test_history_invalid_timezone_rejected(self) -> None:
        """Scenario: An invalid exchange timezone cannot map session dates.

        Given: Synthetic History with exchange_timezone="Unknown/Exchange".
        When: The history is constructed.
        Then: HistoryInvalid is raised.
        Mechanism: The exchange date must be interpretable using an IANA timezone.
        Test Condition: Invalid zone names fail the immutable contract.
        """
        with self.assertRaises(HistoryInvalid):
            replace(_valid_history(), exchange_timezone="Unknown/Exchange")

    def test_history_duplicate_session_rejected(self) -> None:
        """Scenario: Duplicate completed-session dates cannot form a valid History.

        Given: Synthetic History with bars (January 2, January 2, January 3).
        When: The bars are replaced in the immutable data contract.
        Then: HistoryInvalid is raised.
        Mechanism: Session dates must be unique and strictly chronological.
        Test Condition: A duplicate session is rejected at the port, independent of adapter.
        """
        history = _valid_history()
        with self.assertRaises(HistoryInvalid):
            replace(history, bars=(history.bars[0], *history.bars))

    def test_history_inconsistent_close_rejected(self) -> None:
        """Scenario: An attested close must match its local date and not follow retrieval.

        Given: Synthetic January 3 bar with close on Jan 2 or January 3 23:00 UTC,
               while the snapshot was retrieved Jan 3 22:00 UTC.
        When: Those aware close times are inserted into the History's final bar.
        Then: HistoryInvalid is raised for both variants.
        Mechanism: Closing instant must belong to the session and precede retrieval.
        Test Condition: A mismatched or not-yet-observed close cannot be trusted.
        """
        history = _valid_history()
        for close in (MARKET_CLOSE - timedelta(days=1), AFTER_CLOSE + timedelta(hours=1)):
            with self.subTest(close=close), self.assertRaises(HistoryInvalid):
                replace(history, bars=(history.bars[0], replace(history.bars[1], closed_at=close)))

    def test_history_invalid_split_dates_rejected(self) -> None:
        """Scenario: Invalid corporate-action dates must not become portable split evidence.

        Given: Synthetic History with mutable list, non-date, duplicate or reversed split dates.
        When: Each split-date sequence is constructed.
        Then: HistoryInvalid is raised for every invalid sequence.
        Mechanism: Split dates must be an immutable ordered unique tuple of local dates.
        Test Condition: Invalid split evidence cannot validate merely because bars are valid.
        """
        for dates in ([START], ("2024-01-02",), (START, START), (END, START)):
            with self.subTest(dates=dates), self.assertRaises(HistoryInvalid):
                replace(_valid_history(), split_dates=dates)

    def test_invalid_session_date_rejected(self) -> None:
        """Scenario: A session date cannot include an ambiguous timestamp.

        Given: Synthetic Bar date parameter is datetime(2024, 1, 2), not a date.
        When: Bar is constructed with positive price and zero volume.
        Then: HistoryInvalid is raised.
        Mechanism: Exchange-local dates are distinct from instants.
        Test Condition: A datetime cannot silently be accepted as a session date.
        """
        with self.assertRaises(HistoryInvalid):
            Bar(datetime(2024, 1, 2), 10, 0)

    def test_invalid_timestamp_rejected(self) -> None:
        """Scenario: A malformed source timestamp cannot be parsed into a UTC instant.

        Given: Synthetic source timestamp "not-an-instant".
        When: parse_instant is called.
        Then: HistoryInvalid is raised.
        Mechanism: ISO-8601 parsing errors are translated into the domain failure.
        Test Condition: Invalid source timestamp is reported as typed HistoryInvalid.
        """
        with self.assertRaises(HistoryInvalid):
            parse_instant("not-an-instant")

    def test_timezone_offset_normalized(self) -> None:
        """Scenario: Equivalent explicit offset timestamps denote the same UTC instant.

        Given: Synthetic Jan 3 close 16:00 at -05:00.
        When: parse_instant normalizes it.
        Then: Parsed datetime equals January 3 at 21:00 UTC, tzinfo == UTC.
        Mechanism: Normalization preserves the instant rather than local wall-clock labels.
        Test Condition: Source timezone offset conversion is exact.
        """
        instant = parse_instant("2024-01-03T16:00:00-05:00")
        self.assertEqual(instant, MARKET_CLOSE)
        self.assertEqual(instant.tzinfo, UTC)

    def test_request_invalid_identity_rejected(self) -> None:
        """Scenario: Blank or whitespace-containing identifiers cannot make a source request.

        Given: Synthetic requested symbols "", " BE", "B E".
        When: Cache-only Yahoo fetch is invoked for each.
        Then: HistoryInvalid is raised.
        Mechanism: The public fetch validates identity before trying cache/network.
        Test Condition: None of the three malformed identities reaches source retrieval.
        """
        for symbol in ("", " BE", "B E"):
            with self.subTest(symbol=symbol), self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(Path("/tmp"), cache_only=True).fetch(symbol, START, END)

    def test_request_reverse_interval_rejected(self) -> None:
        """Scenario: A start later than the requested end is not a valid interval.

        Given: Synthetic start January 3 and end January 2.
        When: Cache-only Yahoo fetch is invoked.
        Then: HistoryInvalid is raised.
        Mechanism: Ordering of inclusive local dates is validated before source access.
        Test Condition: Reversed bounds do not become a missing-snapshot error.
        """
        with self.assertRaises(HistoryInvalid):
            YahooHistoryProvider(Path("/tmp"), cache_only=True).fetch("BE", END, START)


class YahooAdjacentFailureTest(unittest.TestCase):
    """Verify source-side malformed payloads and operational provenance failures."""

    def _assert_invalid_chart(self, fixture: dict) -> None:
        """Assert a malformed synthetic chart fails at the public provider boundary.

        Args:
            fixture: Chart result with a deliberately malformed field.

        Returns:
            None.

        Usage::

            self._assert_invalid_chart(malformed_chart)
        """
        with self.assertRaises(HistoryInvalid), tempfile.TemporaryDirectory() as folder:
            YahooHistoryProvider(
                Path(folder), transport=_transport(fixture), clock=lambda: AFTER_CLOSE
            ).fetch("BE", START, END)

    def test_cache_pointer_timestamp_tampering_rejected(self) -> None:
        """Scenario: Editing cached retrieval metadata cannot make an incomplete bar eligible.

        Given: Synthetic cached response originally retrieved before market close.
               Request pointer is altered to 22:00 UTC while evidence remains original.
        When: Cache-only Yahoo fetch reads the edited pointer.
        Then: HistoryInvalid is raised.
        Mechanism: Current pointer must match its archived fingerprinted evidence.
        Test Condition: Changing retrieval time without matching evidence is rejected.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            YahooHistoryProvider(root, transport=_transport(_fixture()),
                                 clock=lambda: BEFORE_CLOSE).fetch("BE", START, END)
            pointer = next(root.glob("*.meta.json"))
            metadata = json.loads(pointer.read_bytes())
            metadata["fetched_at"] = AFTER_CLOSE.isoformat()
            pointer.write_text(json.dumps(metadata, sort_keys=True), encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(root, cache_only=True).fetch("BE", START, END)

    def test_refresh_detects_corrupt_raw_snapshot(self) -> None:
        """Scenario: Refresh cannot leave corrupt original bytes under their valid hash.

        Given: Synthetic previously cached snapshot, raw bytes changed to b"corrupt".
        When: Refresh fetch retrieves the same original source bytes.
        Then: HistoryInvalid is raised.
        Mechanism: Preserve checks any existing content-addressed raw file before reusing it.
        Test Condition: A corrupt cached hash destination cannot be silently accepted.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            transport = _transport(_fixture())
            first = YahooHistoryProvider(root, transport=transport,
                                         clock=lambda: AFTER_CLOSE).fetch("BE", START, END)
            (root / f"{first.snapshot_id}.raw.json").write_bytes(b"corrupt")
            provider = YahooHistoryProvider(root, transport=transport, clock=lambda: AFTER_CLOSE,
                                            refresh=True)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_refresh_reuses_valid_content_addressed_bytes(self) -> None:
        """Scenario: Refresh of unchanged payload retains its raw content identity.

        Given: Synthetic Yahoo source returns identical bytes at two retrieval times.
        When: Initial fetch then refresh fetch are called.
        Then: snapshot_id values equal; refreshed fetched_at equals the second time.
        Mechanism: Content identity depends on bytes, retrieval metadata on clock evidence.
        Test Condition: Exact bytes preserve SHA while refresh records its distinct instant.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            transport = _transport(_fixture())
            first = YahooHistoryProvider(root, transport=transport,
                                         clock=lambda: AFTER_CLOSE).fetch("BE", START, END)
            later = AFTER_CLOSE + timedelta(hours=1)
            second = YahooHistoryProvider(root, transport=transport, clock=lambda: later,
                                          refresh=True).fetch("BE", START, END)
            self.assertEqual(first.snapshot_id, second.snapshot_id)
            self.assertEqual(second.fetched_at, later)

    def test_source_transport_error_is_unavailable(self) -> None:
        """Scenario: Expected chart network error becomes a typed unavailable result.

        Given: Injected chart transport raises URLError("private URL").
        When: Yahoo fetch executes the physical retrieval.
        Then: HistoryUnavailable is raised; warning reason_code == "HistoryUnavailable".
        Mechanism: The source adapter translates expected network failures and logs safe class.
        Test Condition: Network failure does not escape as URLError or successful empty history.
        """
        def fail_transport(_source: str, _timeout: float) -> bytes:
            """Raise a synthetic transport failure without network access."""
            raise URLError("private URL")

        with tempfile.TemporaryDirectory() as folder:
            logger = Logger("market-data-transport-test")
            provider = YahooHistoryProvider(Path(folder), transport=fail_transport, logger=logger)
            with self.assertLogs(logger, "WARNING") as captured, self.assertRaises(
                HistoryUnavailable
            ):
                provider.fetch("BE", START, END)
            self.assertEqual(captured.records[0].reason_code, "HistoryUnavailable")

    def test_source_nonbyte_payload_rejected(self) -> None:
        """Scenario: Source response must be original bytes rather than a decoded object.

        Given: Injected transport returns a synthetic dict, not bytes.
        When: Yahoo fetch tries to preserve original source evidence.
        Then: HistoryInvalid is raised.
        Mechanism: Raw bytes are required to compute auditable snapshot identity.
        Test Condition: Transport format violation is rejected before parsing.
        """
        with tempfile.TemporaryDirectory() as folder:
            provider = YahooHistoryProvider(Path(folder), transport=lambda _, __: {},
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_source_malformed_json_rejected(self) -> None:
        """Scenario: Invalid chart JSON/encoding is a typed history failure.

        Given: Synthetic payload b"not-json" and invalid UTF-8 b"\xff".
        When: Yahoo fetch receives each raw payload through injected transport.
        Then: HistoryInvalid is raised for each.
        Mechanism: Decoder failures cannot escape to the application as raw parse errors.
        Test Condition: Neither malformed source payload yields a History.
        """
        for payload in (b"not-json", b"\xff"):
            with tempfile.TemporaryDirectory() as folder, self.subTest(payload=payload):
                provider = YahooHistoryProvider(
                    Path(folder), transport=lambda _, __, body=payload: body,
                    clock=lambda: AFTER_CLOSE,
                )
                with self.assertRaises(HistoryInvalid):
                    provider.fetch("BE", START, END)

    def test_source_ambiguous_result_rejected(self) -> None:
        """Scenario: Multiple chart results cannot be arbitrarily selected.

        Given: Synthetic chart containing two identical result objects.
        When: Yahoo fetch receives the response.
        Then: HistoryInvalid is raised.
        Mechanism: The portable request is for exactly one listing.
        Test Condition: An ambiguous provider result is rejected before normalization.
        """
        fixture = _fixture()
        fixture["chart"]["result"] *= 2
        self._assert_invalid_chart(fixture)


    def test_source_unsupported_timezone_rejected(self) -> None:
        """Scenario: Bad chart exchange timezone cannot cause an untyped failure.

        Given: Synthetic exchangeTimezoneName="/invalid/path" or "Unknown/Exchange".
        When: Chart data is normalized for either malformed zone.
        Then: HistoryInvalid is raised.
        Mechanism: Source timezone conversion accepts only valid IANA identifiers.
        Test Condition: Both invalid-path and unknown-zone errors are typed.
        """
        for zone in ("/invalid/path", "Unknown/Exchange"):
            with self.subTest(zone=zone):
                fixture = _fixture()
                fixture["chart"]["result"][0]["meta"]["exchangeTimezoneName"] = zone
                self._assert_invalid_chart(fixture)


    def test_source_epoch_invalid(self) -> None:
        """Scenario: Invalid source epoch timestamp cannot be normalized to a session.

        Given: Synthetic chart first timestamp True or 1e30 Unix seconds.
        When: Yahoo fetch normalizes each variant.
        Then: HistoryInvalid is raised.
        Mechanism: Epoch conversion rejects boolean and out-of-range numeric values.
        Test Condition: Malformed source dates are not coerced to plausible sessions.
        """
        for stamp in (True, 1e30):
            with self.subTest(stamp=stamp):
                fixture = _fixture()
                fixture["chart"]["result"][0]["timestamp"][0] = stamp
                self._assert_invalid_chart(fixture)


    def test_source_ambiguous_indicator_arrays(self) -> None:
        """Scenario: More than one raw quote array is ambiguous.

        Given: Synthetic chart with two quote objects for one security.
        When: Yahoo normalizes the response.
        Then: HistoryInvalid is raised.
        Mechanism: Aligned indicator extraction requires exactly one quote array.
        Test Condition: Duplicate quote arrays are rejected, not arbitrarily selected.
        """
        fixture = _fixture()
        fixture["chart"]["result"][0]["indicators"]["quote"] *= 2
        self._assert_invalid_chart(fixture)


    def test_source_duplicate_local_dates_rejected(self) -> None:
        """Scenario: Duplicate chart session timestamps must not be silently deduplicated.

        Given: Synthetic two-row chart with both epochs set to Jan 2.
        When: Yahoo fetch normalizes complete sessions.
        Then: HistoryInvalid is raised.
        Mechanism: Original chart session dates must be unique and ordered.
        Test Condition: Source duplicate dates are rejected rather than merged.
        """
        fixture = _fixture()
        timestamps = fixture["chart"]["result"][0]["timestamp"]
        timestamps[1] = timestamps[0]
        self._assert_invalid_chart(fixture)


    def test_source_no_completed_session_unavailable(self) -> None:
        """Scenario: No eligible completed sessions means unavailable data.

        Given: Synthetic two-session chart requested only January 3 at 20:00 UTC.
        When: Yahoo fetch selects the requested interval.
        Then: HistoryUnavailable is raised.
        Mechanism: Out-of-interval and live observations cannot make History nonempty.
        Test Condition: A live-only interval produces an explicit unavailable error.
        """
        with tempfile.TemporaryDirectory() as folder:
            provider = YahooHistoryProvider(Path(folder), transport=_transport(_fixture()),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryUnavailable):
                provider.fetch("BE", END, END, as_of_instant=BEFORE_CLOSE)

    def test_source_observation_without_close_excluded(self) -> None:
        """Scenario: A same-day session with unknown market close is not inferred complete.

        Given: Synthetic chart missing currentTradingPeriod, retrieval January 3 at 22:00 UTC.
        When: Yahoo fetch requests both dates with no explicit cutoff.
        Then: Returned dates equal [January 2]; split and calendar coverage unknown.
        Mechanism: Known closing instant is required for a same-local-date market bar.
        Test Condition: Unknown close information excludes Jan 3 even after its expected close.
        """
        with tempfile.TemporaryDirectory() as folder:
            fixture = _fixture()
            del fixture["chart"]["result"][0]["meta"]["currentTradingPeriod"]
            provider = YahooHistoryProvider(Path(folder), transport=_transport(fixture),
                                            clock=lambda: AFTER_CLOSE)
            history = provider.fetch("BE", START, END)
            self.assertEqual([item.date for item in history.bars], [START])
            self.assertEqual((history.split_coverage, history.calendar_completeness),
                             ("unknown", "unknown"))

    def test_snapshot_write_failure_unavailable(self) -> None:
        """Scenario: Raw evidence preservation cannot succeed when cache path is a file.

        Given: Synthetic bytes and cache_dir pointing to an existing ordinary file.
        When: Yahoo fetch attempts to preserve the raw bytes.
        Then: HistoryUnavailable is raised.
        Mechanism: Cache directory creation fails physically before history normalization.
        Test Condition: A snapshot without preserved provenance cannot be returned.
        """
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder) / "not-a-directory"
            cache.write_text("occupied", encoding="utf-8")
            provider = YahooHistoryProvider(cache, transport=_transport(_fixture()),
                                            clock=lambda: AFTER_CLOSE)
            with self.assertRaises(HistoryUnavailable):
                provider.fetch("BE", START, END)

    def test_archived_evidence_tampering_rejected(self) -> None:
        """Scenario: A corrupted archived retrieval record cannot support its pointer.

        Given: Synthetic valid cache; the evidence file bytes changed to b"corrupt".
        When: Cache-only Yahoo fetch compares pointer with archive.
        Then: HistoryInvalid is raised.
        Mechanism: The matching archive filename alone does not prove unchanged bytes.
        Test Condition: Archive-content corruption invalidates cache evidence.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            YahooHistoryProvider(root, transport=_transport(_fixture()),
                                 clock=lambda: AFTER_CLOSE).fetch("BE", START, END)
            next(root.glob("*.evidence.json")).write_bytes(b"corrupt")
            with self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(root, cache_only=True).fetch("BE", START, END)

    def test_invalid_digest_path_rejected(self) -> None:
        """Scenario: A malformed digest must not be used as a cache filename.

        Given: Synthetic pointer and matching archive bytes with snapshot_id="../outside".
        When: Yahoo cache-only fetch attempts to resolve metadata.
        Then: HistoryInvalid is raised.
        Mechanism: A digest must be exactly 64 lowercase hexadecimal characters.
        Test Condition: Invalid cache filenames are rejected before raw file access.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            YahooHistoryProvider(root, transport=_transport(_fixture()),
                                 clock=lambda: AFTER_CLOSE).fetch("BE", START, END)
            pointer = next(root.glob("*.meta.json"))
            data = json.loads(pointer.read_bytes())
            data["snapshot_id"] = "../outside"
            payload = json.dumps(data, sort_keys=True).encode()
            pointer.write_bytes(payload)
            (root / f"{hashlib.sha256(payload).hexdigest()}.evidence.json").write_bytes(payload)
            with self.assertRaises(HistoryInvalid):
                YahooHistoryProvider(root, cache_only=True).fetch("BE", START, END)

    def test_default_transport_uses_http_boundary(self) -> None:
        """Scenario: The default adapter passes an encoded daily query and timeout to HTTP.

        Given: Synthetic chart bytes from a fake urllib response; injected timeout 1 second.
        When: Yahoo fetch uses its default transport and UTC clock.
        Then: urlopen called once with timeout=1 and a Yahoo chart URL containing "interval=1d".
              Returned fetched_at uses UTC, and two bars are present.
        Mechanism: Default source adapter uses urllib's request boundary and aware UTC time.
        Test Condition: Actual HTTP call shape is verified without real external network traffic.
        """
        with tempfile.TemporaryDirectory() as folder:
            raw = json.dumps(_fixture()).encode()
            with patch("market_data.provider.yahoo.urlopen", return_value=io.BytesIO(raw)) as call:
                history = YahooHistoryProvider(Path(folder), timeout=1).fetch("BE", START, END)
            call.assert_called_once()
            self.assertEqual(call.call_args.kwargs["timeout"], 1)
            request = call.call_args.args[0]
            self.assertIn("query1.finance.yahoo.com/v8/finance/chart/BE?", request.full_url)
            self.assertIn("interval=1d", request.full_url)
            self.assertEqual(history.fetched_at.tzinfo, UTC)
            self.assertEqual(len(history.bars), 2)


class CsvAdjacentFailureTest(unittest.TestCase):
    """Verify malformed export structure, source identity and raw snapshot preservation."""

    def test_duplicate_header_rejected(self) -> None:
        """Scenario: Duplicate CSV field names cannot ambiguously map portable data.

        Given: Synthetic export with its header appended another "symbol" column.
        When: CSV fetch parses the header.
        Then: HistoryInvalid is raised.
        Mechanism: Duplicate keys could silently discard earlier fields in DictReader.
        Test Condition: Duplicate field names fail the complete export request.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "duplicate-column.csv"
            _csv(path)
            lines = path.read_text(encoding="utf-8").splitlines()
            lines[0] += ",symbol"
            path.write_text("\n".join(lines), encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_inconsistent_csv_field_count_rejected(self) -> None:
        """Scenario: A row with an extra or missing field cannot form a portable record.

        Given: Synthetic valid export, with final record appended an unexpected field.
        When: CSV fetch attempts to select records.
        Then: HistoryInvalid is raised.
        Mechanism: Field-count checks reject DictReader's unlabelled surplus columns.
        Test Condition: An invalid row cannot silently shift provenance or price fields.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "extra-field.csv"
            _csv(path)
            lines = path.read_text(encoding="utf-8").splitlines()
            lines[-1] += ",unexpected"
            path.write_text("\n".join(lines), encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_invalid_csv_encoding_rejected(self) -> None:
        """Scenario: Non-UTF-8 export bytes cause a typed malformed-source failure.

        Given: Synthetic export bytes b"\xff".
        When: CSV fetch decodes portable data.
        Then: HistoryInvalid is raised.
        Mechanism: The UTF-8 source codec translates decoding failures to domain errors.
        Test Condition: Invalid bytes cannot enter History.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad.csv"
            path.write_bytes(b"\xff")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_missing_upstream_snapshot_identifier_rejected(self) -> None:
        """Scenario: A CSV export must include its original snapshot identifier.

        Given: Synthetic valid two-session export with "fixture-id" replaced by empty field.
        When: CSV fetch normalizes the export.
        Then: HistoryInvalid is raised.
        Mechanism: Current-byte fingerprint cannot replace missing upstream identity.
        Test Condition: Empty upstream snapshot identifier is invalid.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "missing-id.csv"
            _csv(path)
            content = path.read_text(encoding="utf-8").replace("fixture-id", "")
            path.write_text(content, encoding="utf-8")
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_non_numeric_csv_price_rejected(self) -> None:
        """Scenario: Malformed numeric source value produces domain error, not raw ValueError.

        Given: Synthetic valid export with first adjusted close "10" replaced by "not-a-price".
        When: CSV fetch parses the adjusted-close field.
        Then: HistoryInvalid is raised.
        Mechanism: Numeric parser error is translated at the adapter boundary.
        Test Condition: A nonnumeric price fails explicitly without returning history.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad-price.csv"
            _csv(path)
            with path.open(encoding="utf-8") as stream:
                rows = list(csv.reader(stream))
            rows[1][rows[0].index("adjusted_close")] = "not-a-price"
            with path.open("w", newline="", encoding="utf-8") as stream:
                csv.writer(stream).writerows(rows)
            with self.assertRaises(HistoryInvalid):
                CsvHistoryProvider(path).fetch("BE", START, END)

    def test_csv_request_only_live_session_unavailable(self) -> None:
        """Scenario: No completed CSV session after cutoff is unavailable.

        Given: Synthetic January 3 close scheduled 21:00 UTC; requested cutoff 20:00 UTC.
        When: CSV fetch requests January 3 only.
        Then: HistoryUnavailable is raised.
        Mechanism: Source selection excludes out-of-interval and uncompleted observations.
        Test Condition: An empty eligible session collection cannot become History.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "prices.csv"
            _csv(path)
            with self.assertRaises(HistoryUnavailable):
                CsvHistoryProvider(path).fetch("BE", END, END, as_of_instant=BEFORE_CLOSE)

    def test_csv_corrupt_snapshot_rejected(self) -> None:
        """Scenario: Content-addressed CSV preservation detects overwritten raw evidence.

        Given: Synthetic export cached once, raw snapshot replaced by b"corrupt".
        When: The same export is fetched from source again with its cache_dir.
        Then: HistoryInvalid is raised.
        Mechanism: The existing content-addressed snapshot must hash-match source bytes.
        Test Condition: Corrupt preserved evidence is never considered a reusable snapshot.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "prices.csv"
            _csv(path)
            provider = CsvHistoryProvider(path, cache_dir=root / "cache")
            history = provider.fetch("BE", START, END)
            raw = root / "cache" / f"{history.snapshot_id}.raw.csv"
            self.assertEqual(raw.read_bytes(), path.read_bytes())
            raw.write_bytes(b"corrupt")
            with self.assertRaises(HistoryInvalid):
                provider.fetch("BE", START, END)

    def test_csv_existing_raw_snapshot_is_idempotent(self) -> None:
        """Scenario: Identical export bytes may reuse an already preserved snapshot.

        Given: Synthetic two-session export, fetched once to a cache.
        When: It is fetched again to the same cache.
        Then: First and second histories equal exactly.
        Mechanism: Cache reuse validates bytes under the original hash.
        Test Condition: Repeated authorized export retrieval is reproducible.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "prices.csv"
            _csv(path)
            provider = CsvHistoryProvider(path, cache_dir=root / "cache")
            first = provider.fetch("BE", START, END)
            self.assertEqual(provider.fetch("BE", START, END), first)

    def test_csv_missing_symbol_in_existing_export(self) -> None:
        """Scenario: A valid export for one security is unavailable for another.

        Given: Synthetic BE-only CSV.
        When: CSV fetch requests ENR.DE.
        Then: HistoryUnavailable is raised.
        Mechanism: Source identity filter never substitutes another listing.
        Test Condition: Existing unrelated data cannot be returned for the requested security.
        """
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "prices.csv"
            _csv(path)
            with self.assertRaises(HistoryUnavailable):
                CsvHistoryProvider(path).fetch("ENR.DE", START, END)


class SnapshotInfrastructureTest(unittest.TestCase):
    """Verify physical filesystem failure independently of provider policy."""

    def test_atomic_write_missing_directory(self) -> None:
        """Scenario: Atomic byte publication fails if destination parent does not exist.

        Given: Temporary root without child directory "missing".
        When: atomic_write(root/"missing"/"raw.json", b"{}") is called.
        Then: OSError is raised and root directory remains empty.
        Mechanism: Temp file creation fails before any temporary path is allocated.
        Test Condition: Missing destination directory causes no partial filesystem artifact.
        """
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with self.assertRaises(OSError):
                atomic_write(root / "missing" / "raw.json", b"{}")
            self.assertEqual(list(root.iterdir()), [])
