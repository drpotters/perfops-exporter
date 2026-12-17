import json
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

# Ensure exporter module can be imported regardless of working directory
EXPORTER_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if EXPORTER_DIR not in sys.path:
    sys.path.insert(0, EXPORTER_DIR)


def _install_optional_stubs():
    """Allow unit tests to run even when influxdb-client or geopy are not installed locally."""
    try:
        import influxdb_client  # noqa: F401
    except ImportError:
        class _StubPoint:
            def __init__(self, measurement_name):
                self._name = measurement_name
                self._tags = {}
                self._fields = {}
                self._time = None
                self._write_precision = None

            def tag(self, key, value):
                self._tags[key] = value
                return self

            def field(self, key, value):
                self._fields[key] = value
                return self

            def time(self, time_val, write_precision=None):
                self._time = time_val
                self._write_precision = write_precision
                return self

            def to_line_protocol(self):
                tags = ",".join(f"{k}={v}" for k, v in sorted(self._tags.items()))
                fields = ",".join(f"{k}={v!r}" for k, v in sorted(self._fields.items()))
                return f"{self._name},{tags} {fields} {self._time}"

        class _StubWritePrecision:
            NS = "ns"

        class _StubApiException(Exception):
            def __init__(self, status=None, body=""):
                super().__init__(body)
                self.status = status
                self.body = body

        mod = types.ModuleType("influxdb_client")
        mod.InfluxDBClient = mock.MagicMock
        mod.Point = _StubPoint
        mod.WritePrecision = _StubWritePrecision
        client_mod = types.ModuleType("influxdb_client.client")
        write_mod = types.ModuleType("influxdb_client.client.write_api")
        write_mod.SYNCHRONOUS = "SYNCHRONOUS"
        rest_mod = types.ModuleType("influxdb_client.rest")
        rest_mod.ApiException = _StubApiException
        sys.modules["influxdb_client"] = mod
        sys.modules["influxdb_client.client"] = client_mod
        sys.modules["influxdb_client.client.write_api"] = write_mod
        sys.modules["influxdb_client.rest"] = rest_mod

    try:
        import geopy  # noqa: F401
    except ImportError:
        geopy_mod = types.ModuleType("geopy")
        geocoders_mod = types.ModuleType("geopy.geocoders")
        extra_mod = types.ModuleType("geopy.extra")
        rl_mod = types.ModuleType("geopy.extra.rate_limiter")

        class _StubNominatim:
            def __init__(self, *args, **kwargs):
                pass

            def geocode(self, *args, **kwargs):
                return None

        def _stub_rate_limiter(fn, **kwargs):
            return fn

        geocoders_mod.Nominatim = _StubNominatim
        rl_mod.RateLimiter = _stub_rate_limiter
        sys.modules["geopy"] = geopy_mod
        sys.modules["geopy.geocoders"] = geocoders_mod
        sys.modules["geopy.extra"] = extra_mod
        sys.modules["geopy.extra.rate_limiter"] = rl_mod


_install_optional_stubs()

# Set safe env defaults before importing perfops_exporter
os.environ.setdefault("GEO_CACHE_FILE", os.path.join(tempfile.gettempdir(), "perfops_test_geo_cache.json"))
import perfops_exporter as pe


DNS_COLUMNS = [
    "time", "continentId", "countryId", "nameServer", "node", "raw",
    "response_time", "server", "stateId", "status", "nodeIp", "city",
    "asn", "isp", "serverName", "dnssec", "protocol", "queryType", "ipVersion",
]

SAMPLE_PROVIDER_RAW = (
    "Server: ns1.example-dns.test, Host:example.com, Type: A\n"
    "216 bytes from ns1.example-dns.test: seq=0    time=5.908 ms  rtt=5.833 ms  protocol=udp  status=NOERROR\n"
    "216 bytes from ns1.example-dns.test: seq=1    time=4.913 ms  rtt=4.797 ms  protocol=udp  status=NOERROR\n"
    "--- ns1.example-dns.test dnsping statistics ---\n"
    "2 requests transmitted, 2 responses received, 0% lost, time 149.346ms\n"
    "rtt min/avg/max = 4.797/5.315/5.833\n"
)

SAMPLE_RESOLVER_RAW = (
    "Server: udp://8.8.8.8:53, Host: dnsperf.com, Type: A\n"
    "94 bytes from udp4://8.8.8.8:53: seq=0   rtt=2.222ms    protocol=udp4  status=NOERROR  records=2/0/1\n"
    "94 bytes from udp4://8.8.8.8:53: seq=1   rtt=1.111ms    protocol=udp4  status=NOERROR  records=2/0/1\n"
    "--- 8.8.8.8 dnsping statistics ---\n"
    "4 requests transmitted, 4 responses received, 0% lost, time 18.182ms\n"
    "rtt min/avg/max = 1.111/4.546/7.907 status=UP\n"
    "dnssec signatures=disabled validation=disabled status=unknown\n"
    "dnsping 0.2.15\n\n"
)

SAMPLE_TIMEOUT_RAW = (
    "Server: ns1.example-dns.test, Host: example.com, Type: A\n"
    "--- ns1.example-dns.test dnsping statistics ---\n"
    "4 requests transmitted, 0 responses received, 100% lost, time 4000.0ms\n"
)


def make_dns_row(ts_ms=1796389155000, node="12", resp=6, status=1, server="101",
                 server_name="Example DNS", state_id="5", city="Santa Clara",
                 raw=SAMPLE_PROVIDER_RAW, protocol=None, qtype=None, ip_ver=None, dnssec=None):
    return [
        ts_ms, "North America", "United States", "ns1.example-dns.test", node,
        raw, resp, server, state_id, status, "69.87.216.xxx", city,
        {"number": 6364, "name": "Atlantic.net, Inc."}, "Atlantic.net",
        server_name, dnssec, protocol, qtype, ip_ver,
    ]


class FakeResponse:
    def __init__(self, status_code=200, json_data=None, headers=None, text=""):
        self.status_code = status_code
        self._json_data = json_data or {}
        self.headers = headers or {}
        self.text = text or json.dumps(self._json_data)

    def json(self):
        return self._json_data

    def raise_for_status(self):
        if self.status_code >= 400:
            err = pe.requests.exceptions.HTTPError(f"HTTP {self.status_code}")
            err.response = self
            raise err


class TestConfigSafeguards(unittest.TestCase):
    def test_clamp_page_limit(self):
        self.assertEqual(pe.clamp_page_limit("10000", "PAGE_LIMIT"), 200)
        self.assertEqual(pe.clamp_page_limit("200", "PAGE_LIMIT"), 200)
        self.assertEqual(pe.clamp_page_limit("50", "PAGE_LIMIT"), 50)
        self.assertEqual(pe.clamp_page_limit("0", "PAGE_LIMIT"), 200)
        self.assertEqual(pe.clamp_page_limit("bad", "PAGE_LIMIT"), 200)

    def test_clamp_chunk_minutes(self):
        self.assertEqual(pe.clamp_chunk_minutes("120", "DNS_BACKFILL_CHUNK_MINUTES", 5), 60)
        self.assertEqual(pe.clamp_chunk_minutes("5", "DNS_BACKFILL_CHUNK_MINUTES", 5), 5)
        self.assertEqual(pe.clamp_chunk_minutes("0", "DNS_BACKFILL_CHUNK_MINUTES", 5), 5)

    def test_clamp_fetch_concurrency(self):
        self.assertEqual(pe.clamp_fetch_concurrency("5"), 5)
        self.assertEqual(pe.clamp_fetch_concurrency("100"), pe.MAX_FETCH_CONCURRENCY)
        self.assertEqual(pe.clamp_fetch_concurrency("0"), 1)
        self.assertEqual(pe.clamp_fetch_concurrency("bad"), 5)


class TestDnspingParserAndPoints(unittest.TestCase):
    def setUp(self):
        pe.dns_state_map = {"5": "California", "44": "Texas", "48": "Washington"}
        self.dns_col = pe.RawLogCollector(
            name="dns",
            raw_logs_url=pe.DNS_RAW_LOGS_URL,
            providers_url=pe.DNS_PROVIDERS_URL,
            bucket="perfops-dns",
            measurement="perfops_dns_logs",
            checkpoint_file=os.path.join(tempfile.gettempdir(), "test_dns_chk.json"),
            provider_filter="Example DNS",
            point_builder=pe.build_dns_point,
            page_limit=200,
            extra_params={"type": "provider"},
        )
        self.dns_col.provider_map = {"101": "Example DNS"}
        self.dns_col.filter_ids = ["101"]

    def test_parse_dnsping_provider_and_resolver_formats(self):
        p = pe.parse_dnsping_raw(SAMPLE_PROVIDER_RAW)
        self.assertAlmostEqual(p["rtt_min_ms"], 4.797)
        self.assertAlmostEqual(p["rtt_avg_ms"], 5.315)
        self.assertAlmostEqual(p["rtt_max_ms"], 5.833)
        self.assertEqual(p["packet_loss_pct"], 0.0)
        self.assertEqual(p["rcode"], "NOERROR")
        self.assertEqual(p["protocol"], "udp")
        self.assertEqual(p["query_type"], "A")

        r = pe.parse_dnsping_raw(SAMPLE_RESOLVER_RAW)
        self.assertAlmostEqual(r["rtt_avg_ms"], 4.546)
        self.assertEqual(r["rcode"], "NOERROR")
        self.assertEqual(r["protocol"], "udp")
        self.assertEqual(r["ip_version"], "ipv4")
        self.assertEqual(r["query_type"], "A")

        t = pe.parse_dnsping_raw(SAMPLE_TIMEOUT_RAW)
        self.assertEqual(t["packet_loss_pct"], 100.0)
        self.assertEqual(t["rcode"], "TIMEOUT")

    def test_build_dns_point_schema_and_exclusions(self):
        col_idx = {c: i for i, c in enumerate(DNS_COLUMNS)}
        row = make_dns_row(raw=SAMPLE_RESOLVER_RAW, protocol=None, qtype=None, ip_ver=None)
        with mock.patch.object(pe, "NETWORK_TAGS", "on"):
            pt = pe.build_dns_point(self.dns_col, row, col_idx, fallback_ns=0)

        self.assertIsNotNone(pt)
        self.assertEqual(pt._name, "perfops_dns_logs")
        self.assertEqual(pt._tags["provider_name"], "Example DNS")
        self.assertEqual(pt._tags["continent"], "North America")
        self.assertEqual(pt._tags["country"], "United States")
        self.assertEqual(pt._tags["city"], "Santa Clara")
        self.assertEqual(pt._tags["state"], "California")
        self.assertEqual(pt._tags["asn"], "6364")
        self.assertEqual(pt._tags["isp"], "Atlantic.net")
        self.assertEqual(pt._tags["name_server"], "ns1.example-dns.test")
        self.assertEqual(pt._tags["status"], "up")
        self.assertEqual(pt._tags["rcode"], "NOERROR")
        self.assertEqual(pt._tags["protocol"], "udp")
        self.assertEqual(pt._tags["ip_version"], "ipv4")
        self.assertEqual(pt._tags["query_type"], "A")
        self.assertEqual(pt._tags["dnssec"], "unknown")

        # Fields: numeric metrics + high-cardinality metadata (NOT tags)
        self.assertEqual(pt._fields["uptime"], 1.0)
        self.assertEqual(pt._fields["response_time_ms"], 6.0)
        self.assertAlmostEqual(pt._fields["rtt_avg_ms"], 4.546)
        self.assertEqual(pt._fields["packet_loss_pct"], 0.0)
        self.assertEqual(pt._fields["node_id"], "12")
        self.assertEqual(pt._fields["as_name"], "Atlantic.net, Inc.")
        self.assertAlmostEqual(pt._fields["lat"], 37.3541)  # from GEO_OVERRIDES
        self.assertAlmostEqual(pt._fields["lon"], -121.9552)

        # Ensure raw blob and nodeIp are NOT stored
        self.assertNotIn("raw", pt._fields)
        self.assertNotIn("nodeIp", pt._fields)
        self.assertNotIn("node_id", pt._tags)

        # Idempotent deterministic timestamp offset
        pt2 = pe.build_dns_point(self.dns_col, row, col_idx, fallback_ns=0)
        self.assertEqual(pt._time, pt2._time)

    def test_build_dns_point_down_probe(self):
        col_idx = {c: i for i, c in enumerate(DNS_COLUMNS)}
        row = make_dns_row(status=0, resp=None, raw=SAMPLE_TIMEOUT_RAW, state_id="0")
        with mock.patch.object(pe, "NETWORK_TAGS", "on"):
            pt = pe.build_dns_point(self.dns_col, row, col_idx, fallback_ns=0)
        self.assertEqual(pt._tags["status"], "down")
        self.assertEqual(pt._tags["rcode"], "TIMEOUT")
        self.assertEqual(pt._tags["state"], "unknown")
        self.assertEqual(pt._fields["uptime"], 0.0)
        self.assertEqual(pt._fields["packet_loss_pct"], 100.0)
        self.assertNotIn("response_time_ms", pt._fields)


class TestPaginationSplittingAndRetries(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.dns_col = pe.RawLogCollector(
            name="dns",
            raw_logs_url=pe.DNS_RAW_LOGS_URL,
            providers_url=pe.DNS_PROVIDERS_URL,
            bucket="perfops-dns",
            measurement="perfops_dns_logs",
            checkpoint_file=os.path.join(self.tmpdir.name, "dns_chk.json"),
            provider_filter="Example DNS",
            point_builder=pe.build_dns_point,
            page_limit=200,
            max_pages_per_window=10,
            chunk_minutes=5,
            extra_params={"type": "provider"},
        )
        self.dns_col.provider_map = {"101": "Example DNS"}
        self.dns_col.filter_ids = ["101"]
        pe.dns_state_map = {"5": "California"}

    def tearDown(self):
        self.tmpdir.cleanup()

    def _dns_payload(self, rows, page=1, pagelimit=200, total=None):
        body = {
            "page": page,
            "pagelimit": pagelimit,
            "type": "provider",
            "result": [{"data": [{"columns": DNS_COLUMNS, "values": rows}]}],
        }
        if total is not None:
            body["total"] = total
        return FakeResponse(200, body)

    def test_multi_page_200_cap_and_target_bucket(self):
        page1 = [make_dns_row(ts_ms=1796389100000 + i * 10, node=str(i)) for i in range(200)]
        page2 = [make_dns_row(ts_ms=1796389200000 + i * 10, node=str(200 + i)) for i in range(200)]
        page3 = [make_dns_row(ts_ms=1796389300000 + i * 10, node=str(400 + i)) for i in range(75)]

        responses = [
            self._dns_payload(page1, page=1, pagelimit=200, total=475),
            self._dns_payload(page2, page=2, pagelimit=200, total=475),
            self._dns_payload(page3, page=3, pagelimit=200, total=475),
        ]
        write_api = mock.MagicMock()

        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responses) as mock_get, \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            status, _ = self.dns_col.fetch_window(write_api, start, end)

        self.assertEqual(status, pe.FETCH_OK)
        self.assertEqual(mock_get.call_count, 3)
        # Verify type=provider and pagelimit=200 and providers=101 were sent
        first_params = mock_get.call_args_list[0].kwargs["params"]
        self.assertEqual(first_params["type"], "provider")
        self.assertEqual(first_params["pagelimit"], 200)
        self.assertEqual(first_params["providers"], "101")
        # Verify all 475 points were written to perfops-dns
        total_written = sum(len(call.kwargs["record"]) for call in write_api.write.call_args_list)
        self.assertEqual(total_written, 475)
        for call in write_api.write.call_args_list:
            self.assertEqual(call.kwargs["bucket"], "perfops-dns")

    def test_echoed_lower_pagelimit_prevents_early_stop(self):
        # Even if collector asks for 200, API echoes pagelimit=50 -> must continue to page 2!
        p1 = [make_dns_row(ts_ms=1796389100000 + i * 10, node=str(i)) for i in range(50)]
        p2 = [make_dns_row(ts_ms=1796389200000 + i * 10, node=str(50 + i)) for i in range(12)]
        responses = [
            self._dns_payload(p1, page=1, pagelimit=50, total=62),
            self._dns_payload(p2, page=2, pagelimit=50, total=62),
        ]
        write_api = mock.MagicMock()
        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responses) as mock_get, \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            status, _ = self.dns_col.fetch_window(write_api, start, end)

        self.assertEqual(status, pe.FETCH_OK)
        self.assertEqual(mock_get.call_count, 2)
        total_written = sum(len(call.kwargs["record"]) for call in write_api.write.call_args_list)
        self.assertEqual(total_written, 62)

    def test_429_retry_budget_separate_from_hard_errors(self):
        # 4 consecutive 429s followed by 200 should succeed (default API_429_MAX_RETRIES=6)
        rows = [make_dns_row(node="1")]
        responses = [
            FakeResponse(429, headers={"Retry-After": "1"}),
            FakeResponse(429, headers={"Retry-After": "1"}),
            FakeResponse(429, headers={"Retry-After": "1"}),
            FakeResponse(429, headers={"Retry-After": "1"}),
            self._dns_payload(rows, page=1, pagelimit=200, total=1),
        ]
        write_api = mock.MagicMock()
        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responses), \
             mock.patch.object(pe.time, "sleep") as mock_sleep, \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            status, _ = self.dns_col.fetch_window(write_api, start, end)

        self.assertEqual(status, pe.FETCH_OK)
        self.assertEqual(mock_sleep.call_count, 4)

    def test_adaptive_window_split_on_truncation(self):
        self.dns_col.max_pages_per_window = 1
        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 2, 0, tzinfo=timezone.utc)  # 120s

        full_page = [make_dns_row(ts_ms=int(start.timestamp() * 1000) + i * 100, node=str(i)) for i in range(200)]
        small_page_a = [make_dns_row(ts_ms=int(start.timestamp() * 1000) + i * 100, node=f"a{i}") for i in range(10)]
        small_page_b = [make_dns_row(ts_ms=int(start.timestamp() * 1000) + 60000 + i * 100, node=f"b{i}") for i in range(10)]

        # First call hits max_pages_per_window (total=500 > 200), triggering split into sub-windows
        calls = {"n": 0}
        def responder(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return self._dns_payload(full_page, page=1, pagelimit=200, total=500)
            return self._dns_payload(small_page_a, page=1, pagelimit=200, total=10)

        write_api = mock.MagicMock()
        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responder) as mock_get, \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            ok = self.dns_col.fetch_range(write_api, start, end)

        self.assertTrue(ok)
        self.assertGreater(mock_get.call_count, 2)

    def test_build_cdn_point_backward_compatibility(self):
        cdn_col = pe.RawLogCollector(
            name="cdn",
            raw_logs_url=pe.BASE_URL,
            providers_url=pe.PROVIDERS_URL,
            bucket="perfops-cdn",
            measurement="perfops_cdn_logs",
            checkpoint_file=os.path.join(self.tmpdir.name, "cdn_chk.json"),
            provider_filter="Example CDN",
            point_builder=pe.build_cdn_point,
        )
        cdn_col.provider_map = {"99": "Example CDN"}
        cols = ["timestamp", "cdnid", "continent", "country", "city", "platform",
                "httpVersion", "cache", "statusCode", "failureReason", "ttfb",
                "dnsLookupTimeMs", "tcpTimeMs", "sslTimeMs", "transferTime", "ms",
                "asn", "isp", "state"]
        col_idx = {c: i for i, c in enumerate(cols)}
        row = [1796389155000, 99, "North America", "United States", "Ashburn", "desktop",
               "h2", 1, 200, "NONE", 32.5, 4.0, 28.0, 12.0, 5.5, 38.0,
               {"number": 7922, "name": "Comcast"}, "Comcast", "Virginia"]
        with mock.patch.object(pe, "NETWORK_TAGS", "on"):
            pt = pe.build_cdn_point(cdn_col, row, col_idx, fallback_ns=0)
        self.assertEqual(pt._name, "perfops_cdn_logs")
        self.assertEqual(pt._tags["provider_name"], "Example CDN")
        self.assertEqual(pt._tags["cache_status"], "hit")
        self.assertEqual(pt._tags["asn"], "7922")
        self.assertEqual(pt._fields["ttfb_ms"], 32.5)
        self.assertEqual(pt._fields["total_latency_ms"], 38.0)

    def test_write_with_retry_no_retry_on_403(self):
        write_api = mock.MagicMock()
        write_api.write.side_effect = pe.ApiException(status=403, body="unauthorized")
        ok = pe.write_with_retry(write_api, ["pt1"], bucket="perfops-dns", log_prefix="[dns]")
        self.assertFalse(ok)
        self.assertEqual(write_api.write.call_count, 1)
        self.assertEqual(write_api.write.call_args.kwargs["bucket"], "perfops-dns")

    def test_fail_closed_provider_filter(self):
        col = pe.RawLogCollector(
            name="dns",
            raw_logs_url=pe.DNS_RAW_LOGS_URL,
            providers_url=pe.DNS_PROVIDERS_URL,
            bucket="perfops-dns",
            measurement="perfops_dns_logs",
            checkpoint_file=os.path.join(self.tmpdir.name, "fail_closed.json"),
            provider_filter="NonExistent DNS",
            point_builder=pe.build_dns_point,
        )
        prov_resp = FakeResponse(200, [{"id": 101, "name": "Example DNS"}])
        with mock.patch.object(pe.HTTP_SESSION, "get", return_value=prov_resp):
            col.load_providers()
        self.assertFalse(col.filter_ready())
        self.assertEqual(col.filter_ids, [])

    def test_interleaved_catch_up_respects_max_chunks_and_checkpoint(self):
        # Seed checkpoint 30 minutes ago, chunk=5m -> 6 chunks total; max_chunks=2 should do 2 and return True
        now = datetime.now(timezone.utc)
        self.dns_col.save_checkpoint(now - timedelta(minutes=30))
        write_api = mock.MagicMock()

        with mock.patch.object(self.dns_col, "fetch_range", return_value=True) as mock_fetch, \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            has_more = self.dns_col.catch_up(write_api, max_chunks=2)

        self.assertTrue(has_more)
        self.assertEqual(mock_fetch.call_count, 2)
        self.assertGreater(self.dns_col.load_checkpoint(), now - timedelta(minutes=25))

    def test_influx_batching_across_pages(self):
        # 3 pages x 200 rows = 600 points; with INFLUX_BATCH_SIZE=250 -> 3 writes of [250, 250, 100]
        pages = {
            1: [make_dns_row(ts_ms=1796389100000 + i * 10, node=f"p1-{i}") for i in range(200)],
            2: [make_dns_row(ts_ms=1796389200000 + i * 10, node=f"p2-{i}") for i in range(200)],
            3: [make_dns_row(ts_ms=1796389300000 + i * 10, node=f"p3-{i}") for i in range(200)],
        }

        def responder(*args, **kwargs):
            p = kwargs["params"]["page"]
            return self._dns_payload(pages[p], page=p, pagelimit=200, total=600)

        write_api = mock.MagicMock()
        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responder), \
             mock.patch.object(pe, "INFLUX_BATCH_SIZE", 250), \
             mock.patch.object(pe, "FETCH_CONCURRENCY", 4), \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            status, _ = self.dns_col.fetch_window(write_api, start, end)

        self.assertEqual(status, pe.FETCH_OK)
        batch_sizes = [len(call.kwargs["record"]) for call in write_api.write.call_args_list]
        self.assertEqual(batch_sizes, [250, 250, 100])

    def test_parallel_page_fetching_and_single_batch(self):
        # 5 pages x 200 rows = 1000 points with INFLUX_BATCH_SIZE=5000 -> 1 single InfluxDB write
        pages = {
            p: [make_dns_row(ts_ms=1796389000000 + p * 10000 + i * 10, node=f"p{p}-{i}") for i in range(200)]
            for p in range(1, 6)
        }
        requested_pages = []

        def responder(*args, **kwargs):
            p = kwargs["params"]["page"]
            requested_pages.append(p)
            return self._dns_payload(pages[p], page=p, pagelimit=200, total=1000)

        write_api = mock.MagicMock()
        start = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

        with mock.patch.object(pe.HTTP_SESSION, "get", side_effect=responder), \
             mock.patch.object(pe, "INFLUX_BATCH_SIZE", 5000), \
             mock.patch.object(pe, "FETCH_CONCURRENCY", 4), \
             mock.patch.object(pe, "BACKFILL_REQUEST_DELAY", 0):
            status, _ = self.dns_col.fetch_window(write_api, start, end)

        self.assertEqual(status, pe.FETCH_OK)
        self.assertEqual(requested_pages[0], 1)
        self.assertEqual(sorted(requested_pages), [1, 2, 3, 4, 5])
        self.assertEqual(write_api.write.call_count, 1)
        self.assertEqual(len(write_api.write.call_args.kwargs["record"]), 1000)


if __name__ == "__main__":
    unittest.main()
