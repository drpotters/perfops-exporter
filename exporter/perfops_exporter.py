import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import requests
from requests.adapters import HTTPAdapter
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException
from geopy.geocoders import Nominatim
from geopy.extra.rate_limiter import RateLimiter

# --- Helpers for configuration parsing ---------------------------------------------------
API_MAX_PAGE_LIMIT = 200          # PerfOps API hard cap on /analytics/{cdn,dns}/raw-logs
API_MAX_WINDOW_MINUTES = 60       # PerfOps API hard cap: dateTimeTo - dateTimeFrom <= 3600s
MAX_FETCH_CONCURRENCY = 16


def clamp_fetch_concurrency(raw_val, env_name="FETCH_CONCURRENCY", default_val=5):
    try:
        val = int(raw_val)
    except (TypeError, ValueError):
        print(f"WARNING: {env_name}='{raw_val}' is not an integer; using {default_val}.")
        return default_val
    if val > MAX_FETCH_CONCURRENCY:
        print(f"WARNING: {env_name}={val} exceeds max concurrency of {MAX_FETCH_CONCURRENCY}; "
              f"clamping to {MAX_FETCH_CONCURRENCY}.")
        return MAX_FETCH_CONCURRENCY
    if val < 1:
        print(f"WARNING: {env_name}={val} must be >= 1; using 1.")
        return 1
    return val


def _env_bool(name, default="off"):
    val = os.environ.get(name, default).strip().lower()
    if val in ("on", "true", "1", "yes"):
        return True
    if val in ("off", "false", "0", "no", ""):
        return False
    print(f"WARNING: {name}='{val}' is not on/off; using '{default}'.")
    return default.lower() in ("on", "true", "1", "yes")


def clamp_page_limit(raw_val, env_name):
    try:
        val = int(raw_val)
    except (TypeError, ValueError):
        print(f"WARNING: {env_name}='{raw_val}' is not an integer; using {API_MAX_PAGE_LIMIT}.")
        return API_MAX_PAGE_LIMIT
    if val > API_MAX_PAGE_LIMIT:
        print(f"WARNING: {env_name}={val} exceeds PerfOps API limit of {API_MAX_PAGE_LIMIT} "
              f"raw logs/page; clamping to {API_MAX_PAGE_LIMIT} to prevent page-1 truncation.")
        return API_MAX_PAGE_LIMIT
    if val < 1:
        print(f"WARNING: {env_name}={val} must be >= 1; using {API_MAX_PAGE_LIMIT}.")
        return API_MAX_PAGE_LIMIT
    return val


def clamp_chunk_minutes(raw_val, env_name, default_val):
    try:
        val = int(raw_val)
    except (TypeError, ValueError):
        print(f"WARNING: {env_name}='{raw_val}' is not an integer; using {default_val}.")
        return default_val
    if val > API_MAX_WINDOW_MINUTES:
        print(f"WARNING: {env_name}={val} exceeds PerfOps API max window of "
              f"{API_MAX_WINDOW_MINUTES} minutes; clamping to {API_MAX_WINDOW_MINUTES}.")
        return API_MAX_WINDOW_MINUTES
    if val < 1:
        print(f"WARNING: {env_name}={val} must be >= 1; using {default_val}.")
        return default_val
    return val


# --- Configuration -----------------------------------------------------------------------
API_KEY = os.environ.get("PERFOPS_API_KEY")
BASE_URL = "https://api.perfops.net/analytics/cdn/raw-logs"
PROVIDERS_URL = "https://api.perfops.net/analytics/cdn/provider"
DNS_RAW_LOGS_URL = "https://api.perfops.net/analytics/dns/raw-logs"
DNS_TYPE = os.environ.get("DNS_TYPE", "provider").strip().lower()
if DNS_TYPE not in ("provider", "resolver"):
    print(f"WARNING: DNS_TYPE='{DNS_TYPE}' is not provider/resolver; using 'provider'.")
    DNS_TYPE = "provider"
DNS_PROVIDERS_URL = (
    "https://api.perfops.net/analytics/dns/provider"
    if DNS_TYPE == "provider"
    else "https://api.perfops.net/analytics/dns/resolver"
)
DNS_STATES_URL = "https://api.perfops.net/analytics/dns/state"

PROVIDER_REFRESH = int(os.environ.get("PROVIDER_REFRESH", "3600"))
HEADERS = {
    "Authorization": f"{API_KEY}",
    "Content-Type": "application/json",
}
SCRAPE_INTERVAL = int(os.environ.get("SCRAPE_INTERVAL", "120"))

# Collector toggles (single pod can run CDN, DNS, or both)
CDN_ENABLED = _env_bool("CDN_ENABLED", "on")
DNS_ENABLED = _env_bool("DNS_ENABLED", "off")

# InfluxDB Configuration
INFLUXDB_URL = os.environ.get("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_TOKEN = os.environ.get("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.environ.get("INFLUXDB_ORG", "perfops")
INFLUXDB_BUCKET = os.environ.get("INFLUXDB_BUCKET", "perfops-cdn")
DNS_INFLUXDB_BUCKET = os.environ.get("DNS_INFLUXDB_BUCKET", "perfops-dns")
DNS_MEASUREMENT = os.environ.get("DNS_MEASUREMENT", "perfops_dns_logs")
INFLUX_BATCH_SIZE = int(os.environ.get("INFLUX_BATCH_SIZE", "5000"))
# Write timeout (the client default is 10s, which is what tripped during the Nov 3-4 overload)
INFLUX_TIMEOUT_MS = int(os.environ.get("INFLUX_TIMEOUT_MS", "30000"))
# Retries per batch for transient write errors (timeouts, connection refused, 429/5xx)
INFLUX_WRITE_RETRIES = int(os.environ.get("INFLUX_WRITE_RETRIES", "5"))

# --- Geocoding configuration ---
GEO_CACHE_FILE = os.environ.get("GEO_CACHE_FILE", "geo_cache.json")
GEOCODER_USER_AGENT = os.environ.get("GEOCODER_USER_AGENT", "perfops-exporter (ops@example.com)")

# --- Backfill & Pagination configuration ---
CHECKPOINT_FILE = os.environ.get("CHECKPOINT_FILE", "/data/checkpoint.json")
DNS_CHECKPOINT_FILE = os.environ.get("DNS_CHECKPOINT_FILE", "/data/dns_checkpoint.json")
MAX_BACKFILL_HOURS = int(os.environ.get("MAX_BACKFILL_HOURS", "48"))
DNS_MAX_BACKFILL_HOURS = int(os.environ.get("DNS_MAX_BACKFILL_HOURS", "168"))
RETENTION_SAFETY_MINUTES = int(os.environ.get("RETENTION_SAFETY_MINUTES", "5"))
BACKFILL_CHUNK_MINUTES = clamp_chunk_minutes(
    os.environ.get("BACKFILL_CHUNK_MINUTES", "2"), "BACKFILL_CHUNK_MINUTES", 2
)
DNS_BACKFILL_CHUNK_MINUTES = clamp_chunk_minutes(
    os.environ.get("DNS_BACKFILL_CHUNK_MINUTES", "5"), "DNS_BACKFILL_CHUNK_MINUTES", 5
)
OVERLAP_SECONDS = int(os.environ.get("OVERLAP_SECONDS", "60"))
INGEST_LAG_SECONDS = int(os.environ.get("INGEST_LAG_SECONDS", "0"))
INITIAL_BACKFILL_HOURS = int(os.environ.get("INITIAL_BACKFILL_HOURS", "0"))
DNS_INITIAL_BACKFILL_HOURS = int(os.environ.get("DNS_INITIAL_BACKFILL_HOURS", "0"))
BACKFILL_REQUEST_DELAY = float(os.environ.get("BACKFILL_REQUEST_DELAY", "0.2"))
PAGE_LIMIT = clamp_page_limit(os.environ.get("PAGE_LIMIT", str(API_MAX_PAGE_LIMIT)), "PAGE_LIMIT")
CDN_PAGE_LIMIT = clamp_page_limit(
    os.environ.get("CDN_PAGE_LIMIT", str(PAGE_LIMIT)), "CDN_PAGE_LIMIT"
)
DNS_PAGE_LIMIT = clamp_page_limit(
    os.environ.get("DNS_PAGE_LIMIT", str(API_MAX_PAGE_LIMIT)), "DNS_PAGE_LIMIT"
)
MAX_PAGES_PER_WINDOW = int(os.environ.get("MAX_PAGES_PER_WINDOW", "100"))
DNS_MAX_PAGES_PER_WINDOW = int(os.environ.get("DNS_MAX_PAGES_PER_WINDOW", "100"))
API_429_MAX_RETRIES = int(os.environ.get("API_429_MAX_RETRIES", "6"))
FETCH_CONCURRENCY = clamp_fetch_concurrency(os.environ.get("FETCH_CONCURRENCY", "5"))

# Shared HTTP session with keep-alive connection pooling sized for concurrent page fetches
HTTP_SESSION = requests.Session()
_pool_size = max(10, FETCH_CONCURRENCY * 2)
_http_adapter = HTTPAdapter(pool_connections=_pool_size, pool_maxsize=_pool_size)
HTTP_SESSION.mount("https://", _http_adapter)
HTTP_SESSION.mount("http://", _http_adapter)
# Optional cap on catch-up chunks per collector per cycle so CDN and DNS interleave cleanly
# during long backfills in a single pod. Empty = auto (5 if both enabled, else unlimited).
_raw_max_chunks = os.environ.get("MAX_CHUNKS_PER_CYCLE", "").strip()
MAX_CHUNKS_PER_CYCLE = int(_raw_max_chunks) if _raw_max_chunks else None

CDN_FILTER = os.environ.get("CDN_FILTER", "").strip()
DNS_FILTER = os.environ.get("DNS_FILTER", "").strip()

# Network diagnosis data (added 2026-11-09), from the raw-logs asn / isp / state / clientDns /
# reqSeqNumber columns. NETWORK_TAGS=on (default) or off (original schema).
#   tags   : asn, isp, state, resolver_class (isp/public/other/none/unknown),
#            resolver_remote (yes/no/anycast/unknown)
#            asn/isp/state are (nearly) determined by city, so they add few series;
#            resolver_class/resolver_remote have at most 5 and 4 values.
#   fields : as_name, resolver_asn, resolver_country, resolver_as_name, resolver_km,
#            resolver_count, req_seq   (fields, NOT tags: they would multiply raw-bucket series)
# See network-diag-runbook.md for the cardinality check after deploy.
NETWORK_TAGS = os.environ.get("NETWORK_TAGS", "on").strip().lower()
if NETWORK_TAGS not in ("on", "off"):
    print(f"WARNING: NETWORK_TAGS='{NETWORK_TAGS}' is not on/off; using 'on'.")
    NETWORK_TAGS = "on"

# Resolver ASNs counted as public DNS services (resolver_class="public")
PUBLIC_RESOLVER_ASNS = {
    15169: "Google", 13335: "Cloudflare", 19281: "Quad9", 36692: "Cisco OpenDNS",
    30607: "Cisco OpenDNS", 212772: "AdGuard", 34939: "NextDNS", 13238: "Yandex",
    23393: "Neustar UltraDNS public", 42: "PCH (Quad9)", 3356: "Level 3",
}

# --- CDN comparison collector (added 2026-11-11) ---------------------------------------
# Hourly per-CDN aggregates from /analytics/cdn/data (PerfOps' own pre-aggregated stats,
# no raw logs), written to COMPARE_BUCKET as measurement COMPARE_MEASUREMENT (perfops_cdn_cmp;
# before 2026-11-12 it was perfops_cdn_compare with no volume filter):
#   tags   provider_name, country (name, or "_all"), asn (number, or "_all")
#   fields mean_ms, median_ms, p95_ms   request time (ms = ttfb + transfer; excludes setup)
#          tcp_ms, tls_ms      connection setup AVERAGED OVER ALL REQUESTS (reused
#                              connections count as 0); tcp includes TLS.
#                              mean_ms + tcp_ms = mean time per request incl. setup (no DNS)
#                              tls / (tcp - tls) = TLS round trips per TCP round trip.
#          ttfb_ms, uptime     (country / global rows only)
# Verified 2026-11-11 against raw logs (anchor CDN, AS7922, one hour): API median 27 = median(ms) 27,
# mean 37.0 ~ 37.7, ttfb 35.5 ~ 35.6, tcptime 31.2 ~ sum(tcp)/all requests 33.4.
# Three levels per hour: country x ASN (per CDN, limited to the anchor CDN's country x ASN
# pairs), country (all CDNs, one call) and global (one call). ~8 API calls per hour.
COMPARE = os.environ.get("COMPARE", "off").strip().lower() == "on"
COMPARE_CDNS = os.environ.get("COMPARE_CDNS",
    "Cloudflare CDN,Akamai CDN,Fastly CDN,AWS CloudFront CDN,Google Cloud CDN").strip()
COMPARE_ANCHOR = os.environ.get("COMPARE_ANCHOR", "Cloudflare CDN").strip()
# ASN-level rows only for these countries (names or ISO codes, comma-separated; empty = all)
COMPARE_COUNTRIES = os.environ.get("COMPARE_COUNTRIES", "").strip()
COMPARE_BUCKET = os.environ.get("COMPARE_BUCKET", "perfops-cdn-1h")
COMPARE_LAG_MINUTES = int(os.environ.get("COMPARE_LAG_MINUTES", "30"))
COMPARE_INITIAL_HOURS = int(os.environ.get("COMPARE_INITIAL_HOURS", "24"))
COMPARE_MAX_HOURS_PER_CYCLE = int(os.environ.get("COMPARE_MAX_HOURS_PER_CYCLE", "3"))
# One-shot backfill: seconds to wait between hours, so InfluxDB can flush / compact the
# ~40k new series each hour creates (the 2026-11-11 backfill without a pause drove influxd into swap)
COMPARE_BACKFILL_PAUSE = int(os.environ.get("COMPARE_BACKFILL_PAUSE", "60"))
COMPARE_CHECKPOINT_FILE = os.environ.get("COMPARE_CHECKPOINT_FILE", "/data/compare_checkpoint.json")
# 2026-11-12: write to a new measurement, and keep country x ASN rows only for networks with at
# least COMPARE_MIN_TESTS anchor-CDN tests in that hour (0 = keep all, the old behaviour). The all-countries
# backfill wrote ~710k series to perfops_cdn_compare, mostly networks with 0-2 anchor tests, which made
# 7-day panels time out. Test counts come from perfops_cdn_net (downsample-10m-net task) in
# COMPARE_COUNT_BUCKET, so the exporter's token needs READ access to that bucket.
COMPARE_MEASUREMENT = os.environ.get("COMPARE_MEASUREMENT", "perfops_cdn_cmp")
COMPARE_MIN_TESTS = float(os.environ.get("COMPARE_MIN_TESTS", "5"))
COMPARE_COUNT_BUCKET = os.environ.get("COMPARE_COUNT_BUCKET", "perfops-cdn-10m")
# If the count query finds NO anchor-CDN networks for an hour younger than this, retry later (the net task
# may not have run yet). Older hours are written without ASN rows, with a warning.
COMPARE_COUNT_WAIT_HOURS = int(os.environ.get("COMPARE_COUNT_WAIT_HOURS", "3"))
DATA_URL = "https://api.perfops.net/analytics/cdn/data"
COUNTRIES_URL = "https://api.perfops.net/analytics/cdn/countries"
COMPARE_FUNCS = {"MEAN": "mean_ms", "MEDIAN": "median_ms", "PERCENTILE_95": "p95_ms", "TCPTIME": "tcp_ms",
                 "TLSTIME": "tls_ms", "TTFB": "ttfb_ms", "UPTIME": "uptime"}
COMPARE_ASN_FUNCS = "mean,median,percentile_95,tcptime,tlstime"
COMPARE_AGG_FUNCS = "mean,median,percentile_95,tcptime,tlstime,ttfb,uptime"

# When a window hits MAX_PAGES_PER_WINDOW it is split into smaller windows and
# re-fetched, down to this size. Below it, the truncation is logged and accepted.
MIN_SPLIT_SECONDS = int(os.environ.get("MIN_SPLIT_SECONDS", "10"))

# fetch_window() results
FETCH_OK, FETCH_TRUNCATED, FETCH_FAILED = "ok", "truncated", "failed"

# --- Geocoding ---------------------------------------------------------------------------
GEO_OVERRIDES = {
    "Ashburn|United States":     [39.0438, -77.4874],
    "Pasco|United States":       [46.2396, -119.1006],
    "Suffolk|United States":     [36.7282, -76.5836],
    "Alameda|United States":     [37.7652, -122.2416],
    "Santa Clara|United States": [37.3541, -121.9552],
    "Dnipro|Ukraine":            [48.4647, 35.0462],
    "Ain Beida|Algeria":         [35.7964, 7.3928],
}

_geolocator = Nominatim(user_agent=GEOCODER_USER_AGENT, timeout=10)
_geocode = RateLimiter(_geolocator.geocode, min_delay_seconds=1.1,
                       max_retries=2, error_wait_seconds=5)


def load_geo_cache():
    try:
        with open(GEO_CACHE_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


geo_cache = load_geo_cache()


def save_geo_cache():
    tmp = f"{GEO_CACHE_FILE}.{os.getpid()}.tmp"
    os.makedirs(os.path.dirname(os.path.abspath(tmp)), exist_ok=True)
    with open(tmp, "w") as f:
        json.dump(geo_cache, f)
    os.replace(tmp, GEO_CACHE_FILE)


def get_city_coords(city, country):
    if not city or city in ("unknown", "None", "?", ""):
        return None

    key = f"{city}|{country}"
    if key in GEO_OVERRIDES:
        return GEO_OVERRIDES[key]

    if key in geo_cache:
        return geo_cache[key]

    kwargs = {}
    if len(country) == 2 and country.isalpha():
        kwargs["country_codes"] = country.lower()
        query = city
    elif country and country != "unknown":
        query = f"{city}, {country}"
    else:
        query = city

    try:
        # Prefer populated settlements (cities, towns, villages, suburbs) so Nominatim
        # doesn't match a same-named administrative county boundary (e.g. Santa Clara County).
        loc = _geocode(query, featuretype="settlement", **kwargs)
        if loc is None:
            loc = _geocode(query, **kwargs)
    except Exception as e:
        print(f"Geocoding failed for '{query}': {e}")
        return None

    coords = [round(loc.latitude, 4), round(loc.longitude, 4)] if loc else None
    if coords is None:
        print(f"No geocoding result for '{query}' ({country})")
    geo_cache[key] = coords
    save_geo_cache()
    return coords


# --- DNS US State lookup -----------------------------------------------------------------
dns_state_map = {}
dns_states_loaded_at = 0.0


def load_dns_states():
    global dns_state_map, dns_states_loaded_at
    print("[dns] Loading DNS US states...")
    try:
        response = HTTP_SESSION.get(DNS_STATES_URL, headers=HEADERS, timeout=30)
        response.raise_for_status()
        new_map = {
            str(s.get("id")): s.get("name")
            for s in response.json()
            if s.get("id") is not None and s.get("name")
        }
        if new_map:
            dns_state_map = new_map
            dns_states_loaded_at = time.time()
        print(f"[dns] Loaded {len(dns_state_map)} US states.")
    except Exception as e:
        print(f"[dns] Warning: Could not load DNS states list: {e}")


def resolve_dns_state(state_id):
    """Map PerfOps numeric stateId ('5' -> 'California', '0'/None -> 'unknown')."""
    if state_id is None:
        return "unknown"
    sid = str(state_id).strip()
    if not sid or sid in ("0", "None", "null", "?"):
        return "unknown"
    if sid in dns_state_map:
        return _clean_tag(dns_state_map[sid])
    # If the API ever sends a non-numeric state name directly, preserve it.
    if not sid.isdigit():
        return _clean_tag(sid)
    return f"State_{sid}"


# --- Shared parsing & InfluxDB helpers ---------------------------------------------------
def parse_utc(value: str) -> datetime:
    """Accepts '2026-11-03T16:59:37Z', '2026-11-03 16:59:37' etc. Naive values are UTC."""
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def extract_timestamp(row, col_idx, fallback_ns):
    possible_cols = ['timestamp', 'datetime', 'dateTime', 'date', 'time', 'ts', 'created', 'createdAt']
    for col in possible_cols:
        if col in col_idx:
            val = row[col_idx[col]]
            if val is not None:
                if isinstance(val, (int, float)):
                    if val > 100000000000:  # ms
                        return int(val * 1000000) if isinstance(val, int) else int(val * 1000000.0)
                    else:  # s
                        return int(val * 1000000000) if isinstance(val, int) else int(val * 1000000000.0)
                elif isinstance(val, str):
                    try:
                        # Try parsing as ISO
                        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        return int(dt.timestamp() * 1000000000)
                    except ValueError:
                        try:
                            # Try YYYY-MM-DD HH:MM:SS
                            dt = datetime.strptime(val, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                            return int(dt.timestamp() * 1000000000)
                        except ValueError:
                            pass
    return fallback_ns


# --- Network diagnosis helpers ---------------------------------------------------------
_RESOLVER_KEYS = ["ip", "asn", "asnName", "country", "continent", "city", "state",
                  "latitude", "longitude"]          # list order in the raw-logs example


def _num(v):
    """int/float/numeric string -> float, else None"""
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            return None
    return None


def _clean_tag(v, maxlen=64):
    """Tag-safe string: never empty, no newlines, bounded length."""
    if v is None:
        return "unknown"
    s = " ".join(str(v).split())[:maxlen]
    return s if s and s not in ("?", "None", "null") else "unknown"


def _asn_number(v):
    """asn can be {"number": 7922, "name": "..."} or a bare number/string"""
    if isinstance(v, dict):
        v = v.get("number")
    n = _num(v)
    return int(n) if n is not None and n > 0 else None


def parse_resolvers(raw):
    """clientDns -> list of dicts. Accepts a list of dicts (keys as in the API docs) or a list
    of lists in the documented order: ip, asn, asnName, country, continent, city, state, lat, lon."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    if isinstance(raw, dict):
        raw = [raw]
    out = []
    for item in raw or []:
        if isinstance(item, dict):
            d = dict(item)
            if "lat" in d and "latitude" not in d:
                d["latitude"] = d.get("lat")
            if "lon" in d and "longitude" not in d:
                d["longitude"] = d.get("lon")
        elif isinstance(item, (list, tuple)):
            d = dict(zip(_RESOLVER_KEYS, item))
        else:
            continue
        out.append(d)
    return out


def _is_local_ip(ip):
    ip = str(ip or "")
    return (ip.startswith("127.") or ip == "::1" or ip.startswith("10.") or
            ip.startswith("192.168.") or ip.startswith("169.254.") or
            any(ip.startswith(f"172.{i}.") for i in range(16, 32)))


def pick_resolver(resolvers):
    """The resolver that faced the internet: first entry with a non-local IP and an ASN,
    else the first entry with an ASN, else the first entry."""
    for r in resolvers:
        if not _is_local_ip(r.get("ip")) and _asn_number(r.get("asn")):
            return r
    for r in resolvers:
        if _asn_number(r.get("asn")):
            return r
    return resolvers[0] if resolvers else None


def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(a)))


def add_network_info(point, get_val, country, coords):
    """Adds the network-diagnosis tags/fields (see NETWORK_TAGS) to a CDN point."""
    if NETWORK_TAGS == "off":
        return point

    asn_raw = get_val('asn')
    asn = _asn_number(asn_raw)
    as_name = asn_raw.get("name") if isinstance(asn_raw, dict) else None
    point = point.tag("asn", str(asn) if asn else "unknown") \
                 .tag("isp", _clean_tag(get_val('isp')))
    if as_name:
        point = point.field("as_name", str(as_name)[:128])

    resolvers = parse_resolvers(get_val('clientDns'))
    res = pick_resolver(resolvers)
    res_asn = _asn_number(res.get("asn")) if res else None
    res_country = _clean_tag(res.get("country")) if res else "unknown"

    # Public resolvers (Google, Cloudflare, ...) are anycast: the location the API reports for
    # them (e.g. 8.8.8.8 -> Mountain View) is not where the query was answered, so distance
    # and "remote" are meaningless for them.
    if not res:
        res_class = "none"
    elif res_asn and asn and res_asn == asn:
        res_class = "isp"                     # the probe's own ISP resolver
    elif res_asn in PUBLIC_RESOLVER_ASNS:
        res_class = "public"                  # Google, Cloudflare, Quad9, ...
    elif res_asn:
        res_class = "other"                   # a third-party / corporate resolver
    else:
        res_class = "unknown"

    if res_class == "public":
        res_remote = "anycast"
    elif res_country == "unknown" or country in ("unknown", "", "None"):
        res_remote = "unknown"
    else:
        res_remote = "no" if res_country == country else "yes"

    point = point.tag("state", _clean_tag(get_val('state'))) \
                 .tag("resolver_class", res_class) \
                 .tag("resolver_remote", res_remote)

    point = point.field("resolver_count", float(len(resolvers)))
    if res:
        if res_asn:
            point = point.field("resolver_asn", str(res_asn))
        if res_country != "unknown":
            point = point.field("resolver_country", res_country)
        name = res.get("asnName")
        if name:
            point = point.field("resolver_as_name", str(name)[:128])
        rlat, rlon = _num(res.get("latitude")), _num(res.get("longitude"))
        if (res_class != "public" and coords and rlat is not None and rlon is not None
                and not (rlat == 0 and rlon == 0)):
            point = point.field("resolver_km",
                                round(haversine_km(coords[0], coords[1], rlat, rlon), 1))

    seq = _num(get_val('reqSeqNumber'))
    if seq is not None:
        point = point.field("req_seq", seq)
    return point


# --- DNS `dnsping` raw transcript parser -------------------------------------------------
_RE_RTT_SUMMARY = re.compile(r"rtt\s+min/avg/max\s*=\s*([0-9.]+)/([0-9.]+)/([0-9.]+)")
_RE_PACKET_LOSS = re.compile(r"([0-9.]+)%\s*lost")
_RE_SEQ_RCODE = re.compile(r"seq=\d+[^\n]*?\bstatus=([A-Za-z0-9_-]+)")
_RE_PROTOCOL = re.compile(r"\bprotocol=([A-Za-z0-9]+)")
_RE_QUERY_TYPE = re.compile(r"\bType:\s*([A-Za-z0-9]+)")


def parse_dnsping_raw(raw_text):
    """Extract lightweight numeric stats and low-cardinality DNS metadata from the `raw`
    dnsping transcript without storing the ~450-byte string blob in InfluxDB."""
    out = {}
    if not isinstance(raw_text, str) or not raw_text:
        return out

    m = _RE_RTT_SUMMARY.search(raw_text)
    if m:
        out["rtt_min_ms"] = float(m.group(1))
        out["rtt_avg_ms"] = float(m.group(2))
        out["rtt_max_ms"] = float(m.group(3))

    m = _RE_PACKET_LOSS.search(raw_text)
    if m:
        out["packet_loss_pct"] = float(m.group(1))

    m = _RE_SEQ_RCODE.search(raw_text)
    if m:
        out["rcode"] = m.group(1).upper()
    elif out.get("packet_loss_pct") == 100.0:
        out["rcode"] = "TIMEOUT"

    m = _RE_PROTOCOL.search(raw_text)
    if m:
        proto = m.group(1).lower()
        if proto.endswith("4") and len(proto) > 1:
            out["protocol"] = proto[:-1]
            out["ip_version"] = "ipv4"
        elif proto.endswith("6") and len(proto) > 1:
            out["protocol"] = proto[:-1]
            out["ip_version"] = "ipv6"
        else:
            out["protocol"] = proto

    m = _RE_QUERY_TYPE.search(raw_text)
    if m:
        out["query_type"] = m.group(1).upper()

    return out


# --- Point Builders ----------------------------------------------------------------------
def _make_get_val(row, col_idx):
    def get_val(col_name, default=None):
        if col_name in col_idx:
            idx = col_idx[col_name]
            if idx < len(row):
                return row[idx]
        return default
    return get_val


def _row_offset_ns(row):
    """Deterministic sub-millisecond offset so identical-second rows don't overwrite each
    other, while re-fetching the same row produces the exact same timestamp (idempotent)."""
    row_str = json.dumps(row, sort_keys=True)
    hash_val = int(hashlib.md5(row_str.encode()).hexdigest(), 16)
    return hash_val % 1000000


def build_cdn_point(collector, row, col_idx, fallback_ns):
    get_val = _make_get_val(row, col_idx)

    cdnid = get_val('cdnid')
    if not cdnid:
        return None

    provider_name = collector.get_provider_name(cdnid)
    continent = str(get_val('continent', 'unknown'))
    country = str(get_val('country', 'unknown'))
    city = str(get_val('city', 'unknown'))
    platform = str(get_val('platform', 'unknown'))
    http_version = str(get_val('httpVersion', 'unknown'))

    cache = get_val('cache')
    # The API documents cache values 1 (hit) and -1 (miss); 0 is also treated as a miss.
    cache_status = 'hit' if cache == 1 else 'miss' if cache in (0, -1) else str(cache)
    status_code = str(get_val('statusCode', 'unknown'))
    failure_reason = str(get_val('failureReason', 'NONE'))

    point = Point(collector.measurement) \
        .tag("provider_name", provider_name) \
        .tag("continent", continent) \
        .tag("country", country) \
        .tag("city", city) \
        .tag("platform", platform) \
        .tag("httpVersion", http_version) \
        .tag("cache_status", cache_status) \
        .tag("status_code", status_code) \
        .tag("failure_reason", failure_reason)

    ttfb = get_val('ttfb')
    if isinstance(ttfb, (int, float)) and ttfb > 0:
        point = point.field("ttfb_ms", float(ttfb))

    dns = get_val('dnsLookupTimeMs')
    if isinstance(dns, (int, float)) and dns >= 0:
        point = point.field("dns_lookup_ms", float(dns))

    tcp = get_val('tcpTimeMs')
    if isinstance(tcp, (int, float)) and tcp >= 0:
        point = point.field("tcp_connect_ms", float(tcp))

    ssl = get_val('sslTimeMs')
    if isinstance(ssl, (int, float)) and ssl >= 0:
        point = point.field("ssl_handshake_ms", float(ssl))

    transfer = get_val('transferTime')
    if isinstance(transfer, (int, float)) and transfer >= 0:
        point = point.field("transfer_ms", float(transfer))

    total_ms = get_val('ms')
    if isinstance(total_ms, (int, float)) and total_ms > 0:
        point = point.field("total_latency_ms", float(total_ms))

    api_lat = get_val('latitude', get_val('lat'))
    api_lon = get_val('longitude', get_val('lon'))
    if isinstance(api_lat, (int, float)) and isinstance(api_lon, (int, float)):
        coords = [float(api_lat), float(api_lon)]
    else:
        coords = get_city_coords(city, country)

    if coords:
        point = point.field("lat", float(coords[0])).field("lon", float(coords[1]))

    point = add_network_info(point, get_val, country, coords)

    ts_ns = extract_timestamp(row, col_idx, fallback_ns)
    point = point.time(ts_ns + _row_offset_ns(row), WritePrecision.NS)
    return point


def build_dns_point(collector, row, col_idx, fallback_ns):
    """Build an InfluxDB Point from one /analytics/dns/raw-logs row.
    Columns verified against perfops-openapi-2.0.0.json & live dns_raw_logs.json:
      time, continentId, countryId, nameServer, node, raw, response_time, server,
      stateId, status, nodeIp, city, asn, isp, serverName, dnssec, protocol,
      queryType, ipVersion
    """
    get_val = _make_get_val(row, col_idx)

    server_id = get_val('server')
    server_name_col = get_val('serverName')
    if server_id is None and not server_name_col:
        return None

    provider_name = collector.get_provider_name(server_id, fallback=server_name_col)
    continent = _clean_tag(get_val('continentId'))
    country = _clean_tag(get_val('countryId'))
    city = _clean_tag(get_val('city'))
    name_server = _clean_tag(get_val('nameServer'), maxlen=128)

    status_raw = get_val('status')
    is_up = (status_raw == 1 or str(status_raw) == "1")
    if is_up:
        status_tag = "up"
    elif status_raw in (0, "0", False):
        status_tag = "down"
    else:
        status_tag = _clean_tag(status_raw)

    raw_info = parse_dnsping_raw(get_val('raw'))
    rcode = _clean_tag(raw_info.get("rcode"))
    protocol = _clean_tag(get_val('protocol') or raw_info.get("protocol")).lower()
    ip_version = _clean_tag(get_val('ipVersion') or raw_info.get("ip_version")).lower()
    query_type = _clean_tag(get_val('queryType') or raw_info.get("query_type"))
    if query_type != "unknown":
        query_type = query_type.upper()
    dnssec = _clean_tag(get_val('dnssec')).lower()

    point = Point(collector.measurement) \
        .tag("provider_name", provider_name) \
        .tag("continent", continent) \
        .tag("country", country) \
        .tag("city", city) \
        .tag("name_server", name_server) \
        .tag("status", status_tag) \
        .tag("rcode", rcode) \
        .tag("protocol", protocol) \
        .tag("ip_version", ip_version) \
        .tag("query_type", query_type) \
        .tag("dnssec", dnssec)

    if NETWORK_TAGS == "on":
        asn_raw = get_val('asn')
        asn = _asn_number(asn_raw)
        as_name = asn_raw.get("name") if isinstance(asn_raw, dict) else None
        point = point.tag("state", resolve_dns_state(get_val('stateId'))) \
                     .tag("asn", str(asn) if asn else "unknown") \
                     .tag("isp", _clean_tag(get_val('isp')))
        if as_name:
            point = point.field("as_name", str(as_name)[:128])

    point = point.field("uptime", 1.0 if is_up else 0.0)

    resp_ms = _num(get_val('response_time'))
    if resp_ms is not None and resp_ms >= 0:
        point = point.field("response_time_ms", resp_ms)

    for k in ("rtt_min_ms", "rtt_avg_ms", "rtt_max_ms"):
        v = raw_info.get(k)
        if v is not None and v >= 0:
            point = point.field(k, float(v))

    loss = raw_info.get("packet_loss_pct")
    if loss is not None and 0.0 <= loss <= 100.0:
        point = point.field("packet_loss_pct", float(loss))

    node = get_val('node')
    if node is not None and str(node).strip():
        point = point.field("node_id", str(node).strip()[:64])

    coords = get_city_coords(city, country)
    if coords:
        point = point.field("lat", float(coords[0])).field("lon", float(coords[1]))

    ts_ns = extract_timestamp(row, col_idx, fallback_ns)
    point = point.time(ts_ns + _row_offset_ns(row), WritePrecision.NS)
    return point


# --- InfluxDB Batch Writer ---------------------------------------------------------------
def write_with_retry(write_api, batch, bucket=None, log_prefix=""):
    """Write one batch, retrying transient errors with exponential backoff.
    Re-writing the same points is safe: identical series + timestamp overwrite."""
    target_bucket = bucket or INFLUXDB_BUCKET
    prefix = f"{log_prefix} " if log_prefix else ""
    for attempt in range(1, INFLUX_WRITE_RETRIES + 1):
        try:
            write_api.write(bucket=target_bucket, org=INFLUXDB_ORG, record=batch)
            return True
        except ApiException as e:
            # 4xx other than 429 (e.g. 403/404: bad token scope or missing bucket) won't fix itself
            if e.status and 400 <= e.status < 500 and e.status != 429:
                print(f"{prefix}InfluxDB write to bucket '{target_bucket}' failed "
                      f"({e.status}): {(e.body or '').strip()[:300]}")
                return False
            err = f"HTTP {e.status}"
        except Exception as e:
            err = str(e)
        if attempt == INFLUX_WRITE_RETRIES:
            print(f"{prefix}InfluxDB write to bucket '{target_bucket}' failed after "
                  f"{attempt} attempts: {err}")
            return False
        wait = min(60, 5 * 2 ** (attempt - 1))
        print(f"{prefix}InfluxDB write error (attempt {attempt}/{INFLUX_WRITE_RETRIES}): {err}. "
              f"Retrying in {wait}s...")
        time.sleep(wait)
    return False


def _parse_retry_after(header_val, default_wait=5):
    if not header_val:
        return default_wait
    try:
        return max(1, int(header_val))
    except ValueError:
        try:
            dt = parsedate_to_datetime(header_val)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return max(1, int((dt - datetime.now(timezone.utc)).total_seconds()))
        except (TypeError, ValueError):
            return default_wait


# --- Reusable Raw-Log Collector ----------------------------------------------------------
class RawLogCollector:
    """Manages provider resolution, checkpointing, 200-rows/page pagination, adaptive window
    splitting, and InfluxDB writes for one PerfOps raw-logs stream (CDN or DNS)."""

    def __init__(
        self,
        name: str,
        raw_logs_url: str,
        providers_url: str,
        bucket: str,
        measurement: str,
        checkpoint_file: str,
        provider_filter: str,
        point_builder,
        page_limit: int = API_MAX_PAGE_LIMIT,
        max_pages_per_window: int = 100,
        chunk_minutes: int = 2,
        max_backfill_hours: int = 48,
        initial_backfill_hours: int = 0,
        extra_params=None,
        fallback_prefix=None,
        on_providers_refresh=None,
    ):
        self.name = name
        self.tag = f"[{name}]"
        self.raw_logs_url = raw_logs_url
        self.providers_url = providers_url
        self.bucket = bucket
        self.measurement = measurement
        self.checkpoint_file = checkpoint_file
        self.provider_filter = (provider_filter or "").strip()
        self.point_builder = point_builder
        self.page_limit = clamp_page_limit(page_limit, f"{name.upper()}_PAGE_LIMIT")
        self.max_pages_per_window = max(1, int(max_pages_per_window))
        self.chunk_minutes = clamp_chunk_minutes(
            chunk_minutes, f"{name.upper()}_BACKFILL_CHUNK_MINUTES", 2
        )
        self.max_backfill_hours = int(max_backfill_hours)
        self.initial_backfill_hours = int(initial_backfill_hours)
        self.extra_params = dict(extra_params or {})
        self.fallback_prefix = fallback_prefix or name.upper()
        self.on_providers_refresh = on_providers_refresh

        self.provider_map = {}
        self.providers_loaded_at = 0.0
        self.filter_ids = []
        self._warned_effective_limit = False
        self.session = HTTP_SESSION

    def load_providers(self):
        print(f"{self.tag} Loading {self.name.upper()} providers...")
        try:
            response = self.session.get(self.providers_url, headers=HEADERS, timeout=30)
            response.raise_for_status()
            new_map = {
                str(p.get('id')): p.get('name') or f"Provider_{p.get('id')}"
                for p in response.json()
                if p.get('id') is not None
            }
            if new_map:
                self.provider_map = new_map
                self.providers_loaded_at = time.time()
            print(f"{self.tag} Loaded {len(self.provider_map)} {self.name.upper()} providers.")

            if self.provider_filter:
                name_to_id = {v.lower(): k for k, v in self.provider_map.items()}
                new_filter_ids = []
                for name in self.provider_filter.split(","):
                    n = name.strip().lower()
                    if n in name_to_id:
                        new_filter_ids.append(name_to_id[n])
                    elif n:
                        print(f"{self.tag} WARNING: {self.name.upper()} name '{name.strip()}' "
                              f"not found in provider list. Available: {sorted(self.provider_map.values())}")

                if new_filter_ids:
                    self.filter_ids = new_filter_ids
                    print(f"{self.tag} {self.name.upper()}_FILTER active: "
                          f"'{self.provider_filter}' -> IDs: {self.filter_ids}")
                else:
                    # Do NOT fall back to all providers: an unfiltered fetch overflows
                    # MAX_PAGES_PER_WINDOW and writes other providers' data.
                    self.filter_ids = []
                    print(f"{self.tag} ERROR: {self.name.upper()}_FILTER is set to "
                          f"'{self.provider_filter}' but no matching providers found. "
                          f"Fetching is paused until the filter resolves.")
        except Exception as e:
            print(f"{self.tag} Warning: Could not load {self.name.upper()} providers list: {e}")

        if self.on_providers_refresh:
            self.on_providers_refresh()

    def filter_ready(self):
        """False until the provider list is loaded and, if a filter is set, resolved to IDs."""
        return bool(self.provider_map) and (not self.provider_filter or bool(self.filter_ids))

    def ensure_providers(self, max_attempts=None, wait_seconds=30):
        """Load providers until filter resolves. max_attempts=None tries once."""
        attempts = 0
        while True:
            if not self.provider_map or not self.filter_ready():
                self.load_providers()
            if self.filter_ready():
                return True
            attempts += 1
            if max_attempts is None or attempts >= max_attempts:
                return False
            print(f"{self.tag} {self.name.upper()}_FILTER not resolved yet; retrying in "
                  f"{wait_seconds}s (attempt {attempts}/{max_attempts})...")
            time.sleep(wait_seconds)

    def get_provider_name(self, provider_id, fallback=None):
        if provider_id is not None and str(provider_id) in self.provider_map:
            return self.provider_map[str(provider_id)]
        if fallback and str(fallback).strip():
            return _clean_tag(fallback)
        return f"{self.fallback_prefix}_{provider_id}"

    def load_checkpoint(self):
        try:
            with open(self.checkpoint_file) as f:
                data = json.load(f)
                if "last_end_time" in data:
                    return parse_utc(data["last_end_time"])
        except (FileNotFoundError, json.JSONDecodeError, ValueError):
            pass
        return None

    def save_checkpoint(self, end_time: datetime):
        tmp = f"{self.checkpoint_file}.{os.getpid()}.tmp"
        os.makedirs(os.path.dirname(os.path.abspath(tmp)), exist_ok=True)
        with open(tmp, "w") as f:
            json.dump({"last_end_time": end_time.isoformat()}, f)
        os.replace(tmp, self.checkpoint_file)

    def _fetch_page(self, date_from: str, date_to: str, page: int):
        """Fetch a single raw-logs page using the pooled HTTP session with 429 and transient retries.
        Returns (True, body_dict) on success or (False, None) on failure."""
        params = dict(self.extra_params)
        params.update({
            "dateTimeFrom": date_from,
            "dateTimeTo": date_to,
            "page": page,
            "pagelimit": self.page_limit,
            "order": "asc",
        })
        if self.filter_ids:
            params["providers"] = ",".join(self.filter_ids)

        error_retries = 0
        rate_limit_retries = 0
        while True:
            try:
                response = self.session.get(self.raw_logs_url, headers=HEADERS, params=params, timeout=30)
                if response.status_code == 429:
                    rate_limit_retries += 1
                    if rate_limit_retries > API_429_MAX_RETRIES:
                        print(f"{self.tag} Rate limited {rate_limit_retries} times; giving up on window.")
                        return False, None
                    default_wait = min(120, 5 * rate_limit_retries)
                    retry_after = _parse_retry_after(
                        response.headers.get("Retry-After"), default_wait=default_wait
                    )
                    print(f"{self.tag} Rate limited (429, attempt {rate_limit_retries}/{API_429_MAX_RETRIES}), "
                          f"retrying after {retry_after}s...")
                    time.sleep(retry_after)
                    continue
                response.raise_for_status()
                return True, response.json()
            except requests.exceptions.RequestException as e:
                print(f"{self.tag} Error fetching data from PerfOps API: {e} | "
                      f"Body: {getattr(e.response, 'text', '')[:300]}")
                error_retries += 1
                if error_retries >= 3:
                    return False, None
                time.sleep(2 ** error_retries)

    def fetch_window(self, write_api, start_time: datetime, end_time: datetime):
        """Fetch one window and write it. Returns (status, info):
        FETCH_OK, FETCH_FAILED, or FETCH_TRUNCATED with info = (rows, min_ts_ns, max_ts_ns)
        describing what was covered before max_pages_per_window was reached."""
        date_from = start_time.strftime('%Y-%m-%d %H:%M:%S')
        date_to = end_time.strftime('%Y-%m-%d %H:%M:%S')
        fallback_ns = int(end_time.timestamp() * 1e9)

        pages_fetched = 0
        total_points = 0
        logged_missing_ts = False
        prev_page_hash = None
        min_ts_ns = None
        max_ts_ns = None
        hit_max_pages = False
        effective_limit = self.page_limit
        pending_points = []

        def flush_pending(force=False):
            while len(pending_points) >= INFLUX_BATCH_SIZE or (force and pending_points):
                batch = pending_points[:INFLUX_BATCH_SIZE]
                del pending_points[:INFLUX_BATCH_SIZE]
                if not write_with_retry(write_api, batch, bucket=self.bucket, log_prefix=self.tag):
                    return False
            return True

        def process_page_body(page_num, body):
            nonlocal pages_fetched, total_points, logged_missing_ts, prev_page_hash
            nonlocal min_ts_ns, max_ts_ns, effective_limit

            echoed_limit = body.get("pagelimit")
            if isinstance(echoed_limit, int) and echoed_limit > 0 and echoed_limit < effective_limit:
                if not self._warned_effective_limit:
                    print(f"{self.tag} NOTE: API capped pagelimit to {echoed_limit} "
                          f"(requested {self.page_limit}); adjusting pagination threshold.")
                    self._warned_effective_limit = True
                effective_limit = echoed_limit

            result_array = body.get('result', [])
            if not result_array or 'data' not in result_array[0] or not result_array[0]['data']:
                return "empty", 0

            data_block = result_array[0]['data'][0]
            columns = data_block.get('columns', [])
            values = data_block.get('values', [])
            if not columns or not values:
                return "empty", 0

            # Detect if the API is ignoring `page` and returning identical rows
            page_hash = hashlib.md5(json.dumps(values, sort_keys=True).encode()).hexdigest()
            if page_hash == prev_page_hash:
                print(f"{self.tag} WARNING: Page {page_num} returned identical data to page {page_num - 1}. "
                      f"API may be ignoring pagination parameters. Stopping early.")
                return "duplicate", 0
            prev_page_hash = page_hash

            col_idx = {name: idx for idx, name in enumerate(columns)}
            page_points = []
            for row in values:
                row_ts = extract_timestamp(row, col_idx, -1)
                if row_ts != -1:
                    min_ts_ns = row_ts if min_ts_ns is None else min(min_ts_ns, row_ts)
                    max_ts_ns = row_ts if max_ts_ns is None else max(max_ts_ns, row_ts)
                pt = self.point_builder(self, row, col_idx, fallback_ns)
                if pt:
                    page_points.append(pt)

            if not logged_missing_ts and len(page_points) > 0:
                if extract_timestamp(values[0], col_idx, -1) == -1:
                    print(f"{self.tag} Warning: No valid timestamp column found. Available columns: {columns}")
                    logged_missing_ts = True

            if page_points:
                pending_points.extend(page_points)
                total_points += len(page_points)
                pages_fetched += 1
                if not flush_pending(force=False):
                    return "write_failed", len(values)

            return "ok", len(values)

        # Page 1: fetched first to learn effective_limit and total row count
        ok, body1 = self._fetch_page(date_from, date_to, 1)
        if not ok:
            return FETCH_FAILED, None

        outcome, count1 = process_page_body(1, body1)
        if outcome == "write_failed":
            return FETCH_FAILED, None

        total_reported = body1.get("total")
        need_more = (
            outcome == "ok"
            and count1 >= effective_limit
            and not (isinstance(total_reported, int) and total_reported >= 0 and effective_limit >= total_reported)
        )

        if need_more:
            if self.max_pages_per_window == 1:
                hit_max_pages = True
            elif isinstance(total_reported, int) and total_reported > effective_limit and FETCH_CONCURRENCY > 1:
                # Parallel path: we know exact page count from page 1's `total`
                total_pages = math.ceil(total_reported / effective_limit)
                last_page = min(total_pages, self.max_pages_per_window)
                workers = min(FETCH_CONCURRENCY, last_page - 1)
                stopped_early = False
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    futures = {}
                    for p in range(2, last_page + 1):
                        if BACKFILL_REQUEST_DELAY > 0:
                            time.sleep(BACKFILL_REQUEST_DELAY)
                        futures[p] = executor.submit(self._fetch_page, date_from, date_to, p)

                    for p in range(2, last_page + 1):
                        p_ok, p_body = futures[p].result()
                        if not p_ok:
                            for rem in range(p + 1, last_page + 1):
                                futures[rem].cancel()
                            return FETCH_FAILED, None
                        p_outcome, _ = process_page_body(p, p_body)
                        if p_outcome == "write_failed":
                            for rem in range(p + 1, last_page + 1):
                                futures[rem].cancel()
                            return FETCH_FAILED, None
                        if p_outcome in ("empty", "duplicate"):
                            for rem in range(p + 1, last_page + 1):
                                futures[rem].cancel()
                            stopped_early = True
                            break

                if not stopped_early and total_pages > self.max_pages_per_window:
                    hit_max_pages = True
            else:
                # Sequential fallback (missing `total` or FETCH_CONCURRENCY=1)
                page = 2
                while page <= self.max_pages_per_window:
                    if BACKFILL_REQUEST_DELAY > 0:
                        time.sleep(BACKFILL_REQUEST_DELAY)
                    p_ok, p_body = self._fetch_page(date_from, date_to, page)
                    if not p_ok:
                        return FETCH_FAILED, None
                    p_outcome, p_count = process_page_body(page, p_body)
                    if p_outcome == "write_failed":
                        return FETCH_FAILED, None
                    if p_outcome in ("empty", "duplicate"):
                        break

                    p_total = p_body.get("total")
                    if p_count < effective_limit:
                        break
                    if isinstance(p_total, int) and p_total >= 0 and page * effective_limit >= p_total:
                        break
                    if page == self.max_pages_per_window:
                        hit_max_pages = True
                        break
                    page += 1

        # Flush any remaining buffered points (< INFLUX_BATCH_SIZE)
        if not flush_pending(force=True):
            return FETCH_FAILED, None

        ts_range_info = ""
        if min_ts_ns and max_ts_ns:
            min_dt = datetime.fromtimestamp(min_ts_ns / 1e9, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            max_dt = datetime.fromtimestamp(max_ts_ns / 1e9, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            ts_range_info = f" [actual data ts: {min_dt} .. {max_dt}]"

        print(f"{self.tag} Successfully processed {total_points} points from {date_from} to {date_to} "
              f"(pages: {pages_fetched}, bucket: {self.bucket}){ts_range_info}")
        if hit_max_pages:
            print(f"{self.tag} WARNING: Hit max_pages_per_window ({self.max_pages_per_window}) for "
                  f"{date_from} to {date_to}! Data for this window was truncated.")
            return FETCH_TRUNCATED, (total_points, min_ts_ns, max_ts_ns)
        return FETCH_OK, None

    def fetch_range(self, write_api, start_time: datetime, end_time: datetime):
        """Fetch [start_time, end_time); if the API page cap truncates it, split the
        window into smaller ones and fetch those, so no rows are dropped.
        Returns True on success, False on failure."""
        status, info = self.fetch_window(write_api, start_time, end_time)
        if status == FETCH_OK:
            return True
        if status == FETCH_FAILED:
            return False

        span = (end_time - start_time).total_seconds()
        if span < 2 * MIN_SPLIT_SECONDS:
            print(f"{self.tag} WARNING: window {start_time} to {end_time} is still truncated at "
                  f"the minimum split size ({MIN_SPLIT_SECONDS}s); accepting partial data. "
                  f"Consider raising MAX_PAGES_PER_WINDOW or lowering chunk size.")
            return True

        # Estimate how many sub-windows are needed from the density of what we got
        # (target 70% of the page cap per sub-window). Fall back to halving.
        rows, min_ts, max_ts = info
        parts = 2
        if rows and min_ts and max_ts and max_ts > min_ts:
            rate = rows / ((max_ts - min_ts) / 1e9)                 # rows per second
            capacity = self.page_limit * self.max_pages_per_window * 0.7
            parts = max(2, math.ceil(rate * span / capacity))
        parts = min(parts, int(span // MIN_SPLIT_SECONDS))
        step = math.ceil(span / parts)                              # whole seconds (API resolution)
        print(f"{self.tag} Splitting {start_time} to {end_time} into {parts} sub-windows "
              f"of ~{step}s to recover truncated rows.")

        sub_start = start_time
        while sub_start < end_time:
            sub_end = min(sub_start + timedelta(seconds=step), end_time)
            if not self.fetch_range(write_api, sub_start, sub_end):
                return False
            sub_start = sub_end
        return True

    def catch_up(self, write_api, max_chunks=0):
        """Advance checkpoint toward now. Returns True if more chunks remain (when capped by
        max_chunks), False when caught up or paused/failed."""
        if not self.filter_ready():
            print(f"{self.tag} Skipping fetch: provider list not loaded / "
                  f"{self.name.upper()}_FILTER '{self.provider_filter}' not resolved yet.")
            return False

        now = datetime.now(timezone.utc) - timedelta(seconds=INGEST_LAG_SECONDS)
        earliest = now - timedelta(hours=self.max_backfill_hours) + timedelta(minutes=RETENTION_SAFETY_MINUTES)

        checkpoint = self.load_checkpoint()

        if not checkpoint:
            start = (
                now - timedelta(hours=self.initial_backfill_hours)
                if self.initial_backfill_hours > 0
                else now - timedelta(seconds=SCRAPE_INTERVAL)
            )
        else:
            start = max(checkpoint - timedelta(seconds=OVERLAP_SECONDS), earliest)
            if checkpoint < earliest:
                print(f"{self.tag} WARNING: unrecoverable gap from {checkpoint} to {earliest}. "
                      f"Outage exceeded {self.max_backfill_hours} hours.")

        chunk_delta = timedelta(minutes=self.chunk_minutes)
        chunks_done = 0

        while start < now:
            if max_chunks and chunks_done >= max_chunks:
                return True
            end = min(start + chunk_delta, now)
            if (end - start).total_seconds() < 5:
                break

            success = self.fetch_range(write_api, start, end)
            if not success:
                print(f"{self.tag} Failed to process chunk from {start} to {end}. "
                      f"Stopping catch-up for this cycle.")
                return False

            self.save_checkpoint(end)
            start = end
            chunks_done += 1

            now = datetime.now(timezone.utc) - timedelta(seconds=INGEST_LAG_SECONDS)
            if start < now and BACKFILL_REQUEST_DELAY > 0:
                time.sleep(BACKFILL_REQUEST_DELAY)
        return False

    def refetch(self, write_api, start: datetime, end: datetime, max_window_retries=5):
        """One-shot re-fetch of [start, end). Never reads or writes the checkpoint, so it
        can run alongside the live exporter. Safe to repeat: rows get the same timestamp
        (row-hash offset) and overwrite instead of duplicating."""
        chunk = timedelta(minutes=self.chunk_minutes)
        total_windows = math.ceil((end - start) / chunk)
        done = 0
        t0 = time.time()
        cur = start
        while cur < end:
            nxt = min(cur + chunk, end)
            for attempt in range(1, max_window_retries + 1):
                if self.fetch_range(write_api, cur, nxt):
                    break
                wait = min(300, 30 * attempt)
                print(f"{self.tag} Window {cur} to {nxt} failed "
                      f"(attempt {attempt}/{max_window_retries}); retrying in {wait}s")
                time.sleep(wait)
            else:
                print(f"{self.tag} ERROR: giving up at {cur}. Resume with:\n"
                      f"  python perfops_exporter.py --target {self.name} "
                      f"--refetch-start '{cur.isoformat()}' --refetch-end '{end.isoformat()}'")
                return False
            done += 1
            if done % 30 == 0 or nxt >= end:
                rate = (nxt - start).total_seconds() / max(1.0, time.time() - t0)
                print(f"{self.tag} [refetch] {done}/{total_windows} windows done, "
                      f"now at {nxt} ({rate:.1f}x real time)")
            cur = nxt
            if cur < end and BACKFILL_REQUEST_DELAY > 0:
                time.sleep(BACKFILL_REQUEST_DELAY)
        print(f"{self.tag} [refetch] complete: {start} to {end}")
        return True

    def inspect_live(self, sample_rows=5, lookback_minutes=10):
        """Diagnostic helper: fetch provider list + 1 small raw-logs page without writing to InfluxDB."""
        self.load_providers()
        sample_providers = sorted(self.provider_map.items(), key=lambda x: x[1].lower())[:10]
        print(f"{self.tag} Total providers: {len(self.provider_map)}")
        print(f"{self.tag} Sample providers: {sample_providers or '(none)'}")
        if self.provider_filter:
            print(f"{self.tag} Active filter '{self.provider_filter}' -> IDs: {self.filter_ids}")

        now = datetime.now(timezone.utc)
        start = now - timedelta(minutes=lookback_minutes)
        params = dict(self.extra_params)
        params.update({
            "dateTimeFrom": start.strftime('%Y-%m-%d %H:%M:%S'),
            "dateTimeTo": now.strftime('%Y-%m-%d %H:%M:%S'),
            "page": 1,
            "pagelimit": min(sample_rows, self.page_limit),
            "order": "desc",
        })
        if self.filter_ids:
            params["providers"] = ",".join(self.filter_ids)

        print(f"{self.tag} Querying {self.raw_logs_url} params={params}")
        r = self.session.get(self.raw_logs_url, headers=HEADERS, params=params, timeout=30)
        r.raise_for_status()
        body = r.json()
        print(f"{self.tag} Response meta: total={body.get('total')}, pagelimit={body.get('pagelimit')}, "
              f"type={body.get('type')}")
        result_array = body.get("result", [])
        if not result_array or not result_array[0].get("data"):
            print(f"{self.tag} No raw-log rows returned for the last {lookback_minutes} minutes.")
            return True

        data_block = result_array[0]["data"][0]
        columns = data_block.get("columns", [])
        values = data_block.get("values", [])
        print(f"{self.tag} Columns ({len(columns)}): {columns}")
        print(f"{self.tag} Sample rows returned: {len(values)}")
        col_idx = {name: idx for idx, name in enumerate(columns)}
        fallback_ns = int(now.timestamp() * 1e9)
        for idx, row in enumerate(values[:2]):
            pt = self.point_builder(self, row, col_idx, fallback_ns)
            print(f"{self.tag} Sample point #{idx + 1}: {pt.to_line_protocol() if pt else None}")
        return True


# --- Default Collector Instances ---------------------------------------------------------
cdn_collector = RawLogCollector(
    name="cdn",
    raw_logs_url=BASE_URL,
    providers_url=PROVIDERS_URL,
    bucket=INFLUXDB_BUCKET,
    measurement="perfops_cdn_logs",
    checkpoint_file=CHECKPOINT_FILE,
    provider_filter=CDN_FILTER,
    point_builder=build_cdn_point,
    page_limit=CDN_PAGE_LIMIT,
    max_pages_per_window=MAX_PAGES_PER_WINDOW,
    chunk_minutes=BACKFILL_CHUNK_MINUTES,
    max_backfill_hours=MAX_BACKFILL_HOURS,
    initial_backfill_hours=INITIAL_BACKFILL_HOURS,
    fallback_prefix="CDN",
)

dns_collector = RawLogCollector(
    name="dns",
    raw_logs_url=DNS_RAW_LOGS_URL,
    providers_url=DNS_PROVIDERS_URL,
    bucket=DNS_INFLUXDB_BUCKET,
    measurement=DNS_MEASUREMENT,
    checkpoint_file=DNS_CHECKPOINT_FILE,
    provider_filter=DNS_FILTER,
    point_builder=build_dns_point,
    page_limit=DNS_PAGE_LIMIT,
    max_pages_per_window=DNS_MAX_PAGES_PER_WINDOW,
    chunk_minutes=DNS_BACKFILL_CHUNK_MINUTES,
    max_backfill_hours=DNS_MAX_BACKFILL_HOURS,
    initial_backfill_hours=DNS_INITIAL_BACKFILL_HOURS,
    extra_params={"type": DNS_TYPE},
    fallback_prefix="DNS",
    on_providers_refresh=load_dns_states,
)


# Backward-compatible wrappers used by CDN compare collector and external scripts
def get_provider_name(cdnid):
    return cdn_collector.get_provider_name(cdnid)


def load_providers():
    return cdn_collector.load_providers()


def ensure_providers(max_attempts=None, wait_seconds=30):
    return cdn_collector.ensure_providers(max_attempts=max_attempts, wait_seconds=wait_seconds)


# --- CDN comparison collector ------------------------------------------------------------
compare_countries = {}          # PerfOps country id (str) -> name
compare_country_ids = []        # COMPARE_COUNTRIES resolved to ids


def api_get(url, params, timeout=120, attempts=4):
    """GET with retry on 429 / 5xx / network errors. Returns parsed JSON or None."""
    for attempt in range(1, attempts + 1):
        try:
            r = HTTP_SESSION.get(url, headers=HEADERS, params=params, timeout=timeout)
            if r.status_code == 429 or r.status_code >= 500:
                wait = _parse_retry_after(r.headers.get("Retry-After"), default_wait=min(120, 10 * attempt))
                print(f"[compare] HTTP {r.status_code} from {url}; retry in {wait}s")
                time.sleep(wait)
                continue
            if r.status_code != 200:
                print(f"[compare] HTTP {r.status_code} from {url}: {r.text[:300]}")
                return None
            return r.json()
        except Exception as e:
            print(f"[compare] request error ({attempt}/{attempts}): {e}")
            time.sleep(min(120, 10 * attempt))
    return None


def load_compare_countries():
    global compare_countries, compare_country_ids
    data = api_get(COUNTRIES_URL, {}, timeout=30)
    if not data:
        return False
    compare_countries = {str(c["id"]): c.get("name") or str(c["id"]) for c in data}
    ids = []
    if COMPARE_COUNTRIES:
        by_name = {}
        for c in data:
            by_name[str(c.get("name", "")).lower()] = str(c["id"])
            by_name[str(c.get("iso", "")).lower()] = str(c["id"])
        for n in COMPARE_COUNTRIES.split(","):
            cid = by_name.get(n.strip().lower())
            if cid:
                ids.append(cid)
            elif n.strip():
                print(f"[compare] WARNING: country '{n.strip()}' not found")
    compare_country_ids = ids
    return True


def compare_provider_ids():
    """COMPARE_CDNS names -> PerfOps provider ids (anchor first). Unknown names are skipped."""
    name_to_id = {v.lower(): k for k, v in cdn_collector.provider_map.items()}
    names = [COMPARE_ANCHOR] + [n.strip() for n in COMPARE_CDNS.split(",")
                                if n.strip() and n.strip().lower() != COMPARE_ANCHOR.lower()]
    ids = []
    for n in names:
        pid = name_to_id.get(n.lower())
        if pid:
            ids.append(pid)
        else:
            print(f"[compare] WARNING: CDN '{n}' not in provider list")
    return ids


def _compare_rows(body):
    """{(cdnid, country_id|'_all', asn|'_all'): {field: value}} from a /cdn/data response."""
    out = {}
    for res in (body or {}).get("result", []):
        field = COMPARE_FUNCS.get(str(res.get("statFunction", "")).upper())
        if not field:
            continue
        for x in res.get("data", []):
            y = x.get("y")
            if y is None or x.get("cdnid") is None:
                continue
            key = (str(x["cdnid"]), str(x.get("country", "_all")), str(x.get("asn", "_all")))
            out.setdefault(key, {})[field] = float(y)
    return out


influx_client = None             # set in main; used for the test-count query


def anchor_tests(hour_start):
    """Anchor CDN tests per (country name, asn) in [hour_start, +1h) from perfops_cdn_net.
    Returns (dict, by_asn dict) or None if the query failed."""
    t0 = hour_start.strftime('%Y-%m-%dT%H:%M:%SZ')
    t1 = (hour_start + timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
    flux = f'''
from(bucket: "{COMPARE_COUNT_BUCKET}")
  |> range(start: {t0}, stop: {t1})
  |> filter(fn: (r) => r._measurement == "perfops_cdn_net" and r._field == "net_tests")
  |> filter(fn: (r) => r.provider_name == "{COMPARE_ANCHOR}")
  |> group(columns: ["country", "asn"])
  |> sum()
'''
    try:
        tables = influx_client.query_api().query(flux, org=INFLUXDB_ORG)
    except ApiException as e:
        print(f"[compare] test-count query on '{COMPARE_COUNT_BUCKET}' failed ({e.status}): "
              f"{(e.body or '').strip()[:300]}"
              + ("  -> the exporter token needs READ access to that bucket" if e.status in (401, 403) else ""))
        return None
    except Exception as e:
        print(f"[compare] test-count query failed: {e}")
        return None
    counts, by_asn = {}, {}
    for t in tables:
        for rec in t.records:
            c, a, v = str(rec.values.get("country")), str(rec.values.get("asn")), float(rec.get_value() or 0)
            counts[(c, a)] = counts.get((c, a), 0.0) + v
            by_asn[a] = by_asn.get(a, 0.0) + v
    return counts, by_asn


_warned_countries = set()


def keep_asn_row(country_name, asn, counts, by_asn, net_countries):
    """True if the anchor CDN had >= COMPARE_MIN_TESTS tests on this country x ASN in the hour. If PerfOps'
    country name doesn't appear in our raw data at all (spelling differs), match on the ASN alone."""
    if not net_countries:
        return False
    if country_name in net_countries:
        return counts.get((country_name, asn), 0.0) >= COMPARE_MIN_TESTS
    if country_name not in _warned_countries:
        _warned_countries.add(country_name)
        print(f"[compare] note: country '{country_name}' not in perfops_cdn_net; matching its ASNs on ASN only")
    return by_asn.get(asn, 0.0) >= COMPARE_MIN_TESTS


def compare_hour(write_api, hour_start):
    """Collect and write one hour. Returns True on success."""
    f = '%Y-%m-%d %H:%M:%S'
    base = {"dateTimeFrom": hour_start.strftime(f),
            "dateTimeTo": (hour_start + timedelta(hours=1)).strftime(f),
            "groupByTime": "hour"}
    if compare_country_ids:
        base["countries"] = ",".join(compare_country_ids)
    ids = compare_provider_ids()
    if not ids or cdn_collector.provider_map.get(ids[0], "").lower() != COMPARE_ANCHOR.lower():
        print(f"[compare] anchor CDN '{COMPARE_ANCHOR}' not resolved; skipping")
        return False

    # Anchor CDN test counts per network for this hour (skipped when COMPARE_MIN_TESTS = 0)
    counts = by_asn = None
    if COMPARE_MIN_TESTS > 0:
        res = anchor_tests(hour_start)
        if res is None:
            return False
        counts, by_asn = res
        if not counts:
            age_h = (datetime.now(timezone.utc) - hour_start).total_seconds() / 3600
            if age_h < COMPARE_COUNT_WAIT_HOURS:
                print(f"[compare] {hour_start:%Y-%m-%d %H:00}: no {COMPARE_ANCHOR} test counts yet in "
                      f"'{COMPARE_COUNT_BUCKET}'; will retry")
                return False
            print(f"[compare] WARNING {hour_start:%Y-%m-%d %H:00}: no {COMPARE_ANCHOR} test counts in "
                  f"'{COMPARE_COUNT_BUCKET}' (net task not running?); writing country/global rows only")
    net_countries = {c for c, _ in counts} if counts else set()

    rows = {}
    # 1. country x ASN, one CDN per call; competitors limited to the anchor's pairs
    anchor_pairs = None
    for pid in ids:
        body = api_get(DATA_URL, dict(base, providers=pid, groupBase="country,asn",
                                      statFunction=COMPARE_ASN_FUNCS))
        if body is None:
            return False
        r = _compare_rows(body)
        if anchor_pairs is None:
            if counts is not None:
                r = {k: v for k, v in r.items()
                     if keep_asn_row(compare_countries.get(k[1], f"C_{k[1]}"), k[2],
                                     counts, by_asn, net_countries)}
            anchor_pairs = {(k[1], k[2]) for k in r}
        else:
            r = {k: v for k, v in r.items() if (k[1], k[2]) in anchor_pairs}
        rows.update(r)
    # 2. per country and 3. global, all CDNs in one call each
    for gb in ("country", "provider"):
        body = api_get(DATA_URL, dict(base, providers=",".join(ids), groupBase=gb,
                                      statFunction=COMPARE_AGG_FUNCS))
        if body is None:
            return False
        rows.update(_compare_rows(body))

    ts = int(hour_start.timestamp() * 1e9)
    points = []
    for (cdnid, country, asn), fields in rows.items():
        p = Point(COMPARE_MEASUREMENT) \
            .tag("provider_name", get_provider_name(cdnid)) \
            .tag("country", country if country == "_all" else compare_countries.get(country, f"C_{country}")) \
            .tag("asn", asn) \
            .time(ts, WritePrecision.NS)
        for k, v in fields.items():
            p = p.field(k, v)
        points.append(p)
    for i in range(0, len(points), INFLUX_BATCH_SIZE):
        batch = points[i:i + INFLUX_BATCH_SIZE]
        if not write_with_retry(write_api, batch, bucket=COMPARE_BUCKET, log_prefix="[compare]"):
            return False
    n_asn = sum(1 for k in rows if k[2] != "_all")
    print(f"[compare] {hour_start:%Y-%m-%d %H:00} UTC: {len(points)} points "
          f"({n_asn} country x ASN, {len(ids)} CDNs, min {COMPARE_MIN_TESTS:g} anchor tests) -> {COMPARE_MEASUREMENT}")
    return True


def load_compare_checkpoint():
    try:
        with open(COMPARE_CHECKPOINT_FILE) as fh:
            return parse_utc(json.load(fh)["next_hour"])
    except Exception:
        return None


def save_compare_checkpoint(next_hour):
    try:
        tmp = f"{COMPARE_CHECKPOINT_FILE}.{os.getpid()}.tmp"
        os.makedirs(os.path.dirname(os.path.abspath(tmp)), exist_ok=True)
        with open(tmp, "w") as fh:
            json.dump({"next_hour": next_hour.isoformat()}, fh)
        os.replace(tmp, COMPARE_CHECKPOINT_FILE)
    except Exception as e:
        print(f"[compare] could not save checkpoint: {e}")


def compare_ready():
    if not cdn_collector.provider_map:
        return False
    if not compare_countries and not load_compare_countries():
        return False
    return True


def compare_catch_up(write_api):
    """Collect complete hours (older than COMPARE_LAG_MINUTES), at most
    COMPARE_MAX_HOURS_PER_CYCLE per cycle so the raw-log fetch is never held up."""
    if not compare_ready():
        print("[compare] provider / country list not loaded yet; skipping")
        return
    now = datetime.now(timezone.utc)
    last_complete = (now - timedelta(minutes=COMPARE_LAG_MINUTES)).replace(
        minute=0, second=0, microsecond=0)            # hours < last_complete are final
    nxt = load_compare_checkpoint() or last_complete - timedelta(hours=COMPARE_INITIAL_HOURS)
    done = 0
    while nxt < last_complete and done < COMPARE_MAX_HOURS_PER_CYCLE:
        if not compare_hour(write_api, nxt):
            print(f"[compare] hour {nxt} failed; will retry next cycle")
            return
        nxt += timedelta(hours=1)
        save_compare_checkpoint(nxt)
        done += 1


def compare_backfill(write_api, start, end):
    """One-shot: collect every hour in [start, end). Doesn't touch the compare checkpoint."""
    if not compare_ready():
        print("[compare] provider / country list could not be loaded")
        return False
    h = start.replace(minute=0, second=0, microsecond=0)
    print(f"[compare] backfill pacing: {COMPARE_BACKFILL_PAUSE}s between hours; ASN-level countries: "
          f"{COMPARE_COUNTRIES or 'all'}")
    while h < end:
        for attempt in range(1, 4):
            if compare_hour(write_api, h):
                break
            # InfluxDB is struggling: back off hard instead of adding load
            time.sleep(120 * attempt)
        else:
            print(f"[compare] giving up at {h}. Resume with --compare-start '{h.isoformat()}' "
                  f"--compare-end '{end.isoformat()}'")
            return False
        h += timedelta(hours=1)
        if h < end and COMPARE_BACKFILL_PAUSE > 0:
            time.sleep(COMPARE_BACKFILL_PAUSE)
    return True


# --- Main Execution ----------------------------------------------------------------------
def main():
    global influx_client
    parser = argparse.ArgumentParser(description="PerfOps CDN & DNS raw logs -> InfluxDB exporter")
    parser.add_argument("--refetch-start", help="One-shot mode: re-fetch from this UTC time (e.g. 2026-11-03T16:50:00Z), then exit")
    parser.add_argument("--refetch-end", help="One-shot mode: re-fetch up to this UTC time (exclusive)")
    parser.add_argument("--target", choices=("cdn", "dns", "both"), default="cdn",
                        help="Target collector(s) for --refetch-start/--refetch-end (default: cdn)")
    parser.add_argument("--compare-start", help="One-shot mode: collect CDN comparison hours from this UTC time, then exit")
    parser.add_argument("--compare-end", help="One-shot mode: collect CDN comparison hours up to this UTC time (exclusive)")
    parser.add_argument("--inspect-dns", action="store_true",
                        help="Diagnostic mode: query /analytics/dns/provider + 1 sample raw-logs page and exit (no InfluxDB writes)")
    parser.add_argument("--inspect-cdn", action="store_true",
                        help="Diagnostic mode: query /analytics/cdn/provider + 1 sample raw-logs page and exit (no InfluxDB writes)")
    args = parser.parse_args()
    if bool(args.refetch_start) != bool(args.refetch_end):
        parser.error("--refetch-start and --refetch-end must be used together")
    if bool(args.compare_start) != bool(args.compare_end):
        parser.error("--compare-start and --compare-end must be used together")

    if not API_KEY:
        print("Error: PERFOPS_API_KEY environment variable not set. Exiting.")
        sys.exit(1)

    if args.inspect_dns or args.inspect_cdn:
        if args.inspect_cdn:
            cdn_collector.inspect_live()
        if args.inspect_dns:
            dns_collector.inspect_live()
        sys.exit(0)

    if not INFLUXDB_TOKEN:
        print("Error: INFLUXDB_TOKEN environment variable not set. Exiting.")
        sys.exit(1)

    # Initialize InfluxDB Client
    client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG,
                            timeout=INFLUX_TIMEOUT_MS)
    write_api = client.write_api(write_options=SYNCHRONOUS)
    influx_client = client

    if args.compare_start:
        start, end = parse_utc(args.compare_start), parse_utc(args.compare_end)
        cdn_collector.ensure_providers(max_attempts=10)
        print(f"[compare] one-shot {start} to {end} -> {COMPARE_BUCKET} (CDNs: {COMPARE_CDNS})")
        try:
            ok = compare_backfill(write_api, start, end)
        finally:
            client.close()
        sys.exit(0 if ok else 1)

    if args.refetch_start:
        start, end = parse_utc(args.refetch_start), parse_utc(args.refetch_end)
        if end <= start:
            parser.error("--refetch-end must be after --refetch-start")
        targets = []
        if args.target in ("cdn", "both"):
            targets.append(cdn_collector)
        if args.target in ("dns", "both"):
            targets.append(dns_collector)

        overall_ok = True
        try:
            for col in targets:
                if not col.ensure_providers(max_attempts=10):
                    print(f"{col.tag} ERROR: provider list / {col.name.upper()}_FILTER "
                          f"'{col.provider_filter}' could not be loaded; refusing to re-fetch.")
                    overall_ok = False
                    continue
                print(f"{col.tag} Re-fetching {start} to {end} into {INFLUXDB_URL} / "
                      f"bucket: {col.bucket} (providers: {col.filter_ids or 'all'}, "
                      f"pagelimit: {col.page_limit}). Checkpoint is not touched.")
                if not col.refetch(write_api, start, end):
                    overall_ok = False
        finally:
            client.close()
        sys.exit(0 if overall_ok else 1)

    active_collectors = []
    if CDN_ENABLED:
        active_collectors.append(cdn_collector)
    if DNS_ENABLED:
        active_collectors.append(dns_collector)

    if not active_collectors and not COMPARE:
        print("Error: All collectors are disabled (CDN_ENABLED=off, DNS_ENABLED=off, COMPARE=off). Exiting.")
        client.close()
        sys.exit(1)

    # Interleave catch-up chunks automatically when both CDN and DNS run in the same pod
    max_chunks = (
        MAX_CHUNKS_PER_CYCLE
        if MAX_CHUNKS_PER_CYCLE is not None
        else (5 if len(active_collectors) > 1 else 0)
    )

    for col in active_collectors:
        col.ensure_providers()
    if COMPARE and not CDN_ENABLED:
        cdn_collector.ensure_providers()

    collector_desc = ", ".join(
        f"{c.name}->{c.bucket}(limit={c.page_limit},chunk={c.chunk_minutes}m,filter={c.provider_filter or 'all'})"
        for c in active_collectors
    ) or "none"
    print(f"Starting PerfOps to InfluxDB exporter ({INFLUXDB_URL}, org={INFLUXDB_ORG}). "
          f"Collectors: [{collector_desc}] | NETWORK_TAGS={NETWORK_TAGS} | "
          f"FETCH_CONCURRENCY={FETCH_CONCURRENCY} | "
          f"MAX_CHUNKS_PER_CYCLE={max_chunks or 'unlimited'} | "
          f"COMPARE={'on' if COMPARE else 'off'}"
          + (f" -> {COMPARE_MEASUREMENT}, min {COMPARE_MIN_TESTS:g} anchor tests/network-hour" if COMPARE else ""))

    try:
        while True:
            cycle_start = time.time()
            any_more = False

            for col in active_collectors:
                try:
                    if (not col.provider_map or not col.filter_ready()
                            or time.time() - col.providers_loaded_at > PROVIDER_REFRESH):
                        col.load_providers()
                    has_more = col.catch_up(write_api, max_chunks=max_chunks)
                    any_more = any_more or has_more
                except Exception as e:
                    print(f"{col.tag} unexpected error: {e}")

            if COMPARE:
                try:
                    if (not cdn_collector.provider_map
                            or time.time() - cdn_collector.providers_loaded_at > PROVIDER_REFRESH):
                        cdn_collector.load_providers()
                    compare_catch_up(write_api)
                except Exception as e:      # never let the comparison stop the raw-log fetch
                    print(f"[compare] unexpected error: {e}")

            elapsed = time.time() - cycle_start
            if any_more:
                sleep_for = max(1.0, BACKFILL_REQUEST_DELAY)
                print(f"Cycle took {elapsed:.1f}s (backfill continuing). Pausing {sleep_for:.1f}s.")
            else:
                sleep_for = max(5, SCRAPE_INTERVAL - elapsed)
                print(f"Cycle took {elapsed:.1f}s. Waiting for {sleep_for:.1f} seconds before next fetch.")
            time.sleep(sleep_for)
    finally:
        client.close()


if __name__ == '__main__':
    main()
