# PerfOps Exporter

PerfOps Exporter fetches **CDN** and **DNS** analytics raw logs (plus optional hourly CDN competitor aggregates) from the [PerfOps API](https://perfops.net/) and pushes them into an **InfluxDB v2** time-series database.

In a single pod, it can collect:
- **CDN Raw Logs** (`/analytics/cdn/raw-logs`) → bucket `perfops-cdn`, measurement `perfops_cdn_logs`
- **DNS Raw Logs** (`/analytics/dns/raw-logs?type=provider`) → bucket `perfops-dns`, measurement `perfops_dns_logs`
- **CDN Comparison Aggregates** (`/analytics/cdn/data`, optional `COMPARE=on`) → bucket `perfops-cdn-1h`, measurement `perfops_cdn_cmp`

*Note: This script was previously a Prometheus Exporter but has been rewritten to push data directly to InfluxDB to avoid unbounded memory usage by the script.*

## Features

- **Dual CDN + DNS raw-log ingestion** in a single container (independently toggleable via `CDN_ENABLED` / `DNS_ENABLED`) with error isolation and interleaved catch-up chunking.
- **200-logs/page API pagination safeguards**: Enforces the PerfOps API's 200 raw logs/page cap (clamping misconfigured values > 200), honors server-echoed `pagelimit` and `total`, detects duplicate pages, separates HTTP `429` rate-limit retries from hard network retries, and adaptively splits high-density windows down to `MIN_SPLIT_SECONDS`.
- **CDN metrics**: TTFB, DNS lookup, TCP connect, SSL handshake, transfer, and total latency (ms), plus cache status, HTTP status, failure reason, and network/resolver diagnostics.
- **DNS metrics**: Response time (ms), exact sub-millisecond `dnsping` RTT (`rtt_min_ms`, `rtt_avg_ms`, `rtt_max_ms`), packet loss %, availability (`uptime`), DNS RCODE (`NOERROR`, `SERVFAIL`, `TIMEOUT`, etc.), authoritative nameserver (`name_server`), protocol, IP version, query type, DNSSEC status, US state name (resolved via `/analytics/dns/state`), and ASN/ISP diagnostics — without storing the large ~450-byte `raw` text blob.
- **Shared geocoding cache** (`/data/geo_cache.json`) with city overrides and settlement-preferred Nominatim lookups.
- **Independent atomic checkpoints** (`/data/checkpoint.json` for CDN, `/data/dns_checkpoint.json` for DNS, `/data/compare_checkpoint.json` for CDN compare) and idempotent one-shot `--refetch-start/--refetch-end --target {cdn,dns,both}` support.

## Prerequisites

- Python 3.9+
- A valid [PerfOps API Key](https://perfops.net/)
- An accessible [InfluxDB v2](https://www.influxdata.com/) server or InfluxDB Cloud instance
  - Bucket `perfops-cdn` (for CDN raw logs)
  - Bucket `perfops-dns` (for DNS raw logs; ensure `INFLUXDB_TOKEN` has **Write** permission on both buckets)
- (Optional) Docker / Kubernetes cluster for containerized deployment

## InfluxDB Schemas

### CDN Raw Logs (`perfops_cdn_logs` in `perfops-cdn`)

| Data Type | Name | Description |
| :--- | :--- | :--- |
| **Measurement** | `perfops_cdn_logs` | Base CDN raw-log measurement. |
| **Tags** | `provider_name`, `continent`, `country`, `city`, `platform`, `httpVersion`, `cache_status`, `status_code`, `failure_reason`, and (when `NETWORK_TAGS=on`) `asn`, `isp`, `state`, `resolver_class`, `resolver_remote` | Indexed metadata to group and filter queries. |
| **Fields** | `ttfb_ms`, `dns_lookup_ms`, `tcp_connect_ms`, `ssl_handshake_ms`, `transfer_ms`, `total_latency_ms`, `lat`, `lon`, and (when `NETWORK_TAGS=on`) `as_name`, `resolver_asn`, `resolver_country`, `resolver_as_name`, `resolver_km`, `resolver_count`, `req_seq` | Numeric latency/geo values and high-cardinality metadata. |

### DNS Raw Logs (`perfops_dns_logs` in `perfops-dns`)

| Data Type | Name | Description |
| :--- | :--- | :--- |
| **Measurement** | `perfops_dns_logs` | Base DNS raw-log measurement. |
| **Tags** | `provider_name`, `continent`, `country`, `city`, `name_server`, `status` (`up`/`down`), `rcode`, `protocol`, `ip_version`, `query_type`, `dnssec`, and (when `NETWORK_TAGS=on`) `state`, `asn`, `isp` | Indexed metadata with bounded cardinality. |
| **Fields** | `response_time_ms`, `rtt_min_ms`, `rtt_avg_ms`, `rtt_max_ms`, `packet_loss_pct`, `uptime` (`1.0`/`0.0`), `lat`, `lon`, `node_id`, and (when `NETWORK_TAGS=on`) `as_name` | Numeric latency/loss/availability values and high-cardinality metadata (kept as fields, not tags). |

## Configuration

### Core & Shared Environment Variables

| Environment Variable | Description | Required | Default |
| :--- | :--- | :--- | :--- |
| `PERFOPS_API_KEY` | Your PerfOps API Key. | **Yes** | - |
| `INFLUXDB_TOKEN` | Your InfluxDB API Token (Write access to `INFLUXDB_BUCKET` & `DNS_INFLUXDB_BUCKET`). | **Yes** | - |
| `INFLUXDB_URL` | The URL of your InfluxDB instance. | No | `http://localhost:8086` |
| `INFLUXDB_ORG` | Your InfluxDB Organization. | No | `perfops` |
| `INFLUX_BATCH_SIZE` | Points per InfluxDB write batch. | No | `5000` |
| `INFLUX_TIMEOUT_MS` | InfluxDB write HTTP timeout in ms. | No | `30000` |
| `INFLUX_WRITE_RETRIES` | Retries for transient InfluxDB write errors. | No | `5` |
| `SCRAPE_INTERVAL` | Interval between polling cycles in seconds. | No | `120` |
| `NETWORK_TAGS` | Include ASN/ISP/state network diagnosis tags (`on`/`off`). | No | `on` |
| `MAX_CHUNKS_PER_CYCLE` | Max catch-up windows per collector per cycle (auto `5` when both CDN and DNS are enabled, else unlimited). | No | auto |
| `API_429_MAX_RETRIES` | Retry budget for HTTP `429` rate-limit responses (separate from network error retries). | No | `6` |
| `OVERLAP_SECONDS` | Overlap re-read from previous checkpoint to catch late-arriving logs. | No | `60` |
| `BACKFILL_REQUEST_DELAY` | Pause in seconds between API pages/chunks. | No | `0.2` |
| `GEO_CACHE_FILE` | Persistent city geocoding cache path. | No | `geo_cache.json` |

### CDN Collector Configuration

| Environment Variable | Description | Default |
| :--- | :--- | :--- |
| `CDN_ENABLED` | Enable/disable CDN raw-log collection (`on`/`off`). | `on` |
| `INFLUXDB_BUCKET` | Target InfluxDB bucket for CDN raw logs. | `perfops-cdn` |
| `CDN_FILTER` | Comma-separated CDN provider names (e.g. `"Cloudflare CDN,Akamai CDN"`). Fails closed if unresolved. | `""` (all) |
| `CHECKPOINT_FILE` | CDN progress checkpoint path. | `/data/checkpoint.json` |
| `PAGE_LIMIT` / `CDN_PAGE_LIMIT` | Logs per page (clamped to PerfOps API max `200`). | `200` |
| `MAX_PAGES_PER_WINDOW` | Max pages per window before adaptive splitting. | `100` |
| `BACKFILL_CHUNK_MINUTES` | Catch-up chunk size in minutes (clamped `<= 60`). | `2` |
| `MAX_BACKFILL_HOURS` | Max gap to backfill (PerfOps CDN retention is 48h). | `48` |
| `INITIAL_BACKFILL_HOURS` | Initial backfill window when no CDN checkpoint exists. | `0` |

### DNS Collector Configuration

| Environment Variable | Description | Default |
| :--- | :--- | :--- |
| `DNS_ENABLED` | Enable/disable DNS raw-log collection (`on`/`off`). | `off` (`on` in k8s template) |
| `DNS_INFLUXDB_BUCKET` | Target InfluxDB bucket for DNS raw logs. | `perfops-dns` |
| `DNS_MEASUREMENT` | InfluxDB measurement name for DNS raw logs. | `perfops_dns_logs` |
| `DNS_TYPE` | PerfOps DNS dataset type: `provider` (authoritative DNS, e.g. Cloudflare DNS) or `resolver`. | `provider` |
| `DNS_FILTER` | Comma-separated DNS provider names (e.g. `"Cloudflare DNS"`). Fails closed if unresolved. Leave empty for all providers. | `""` (all) |
| `DNS_CHECKPOINT_FILE` | DNS progress checkpoint path. | `/data/dns_checkpoint.json` |
| `DNS_PAGE_LIMIT` | Logs per page (clamped to PerfOps API max `200`). | `200` |
| `DNS_MAX_PAGES_PER_WINDOW` | Max pages per window before adaptive splitting. | `100` |
| `DNS_BACKFILL_CHUNK_MINUTES` | Catch-up chunk size in minutes (clamped `<= 60`). | `5` |
| `DNS_MAX_BACKFILL_HOURS` | Max gap to backfill (PerfOps DNS retention is 7 days = 168h). | `168` |
| `DNS_INITIAL_BACKFILL_HOURS` | Initial backfill window when no DNS checkpoint exists. | `0` |

### CDN Comparison Collector Configuration (Optional)

| Environment Variable | Description | Default |
| :--- | :--- | :--- |
| `COMPARE` | Enable/disable hourly per-CDN comparison aggregates (`on`/`off`). | `off` |
| `COMPARE_CDNS` | Comma-separated CDN provider names included in hourly comparisons. | `Cloudflare CDN,Akamai CDN,Fastly CDN,AWS CloudFront CDN,Google Cloud CDN` |
| `COMPARE_ANCHOR` | Anchor CDN used to scope country x ASN rows (must also appear in `COMPARE_CDNS`). | `Cloudflare CDN` |

## CLI Diagnostic & One-Shot Modes

```bash
# 1. Inspect live DNS providers & parse sample raw-log rows (no InfluxDB writes)
PERFOPS_API_KEY="..." DNS_FILTER="Cloudflare DNS" python3 exporter/perfops_exporter.py --inspect-dns

# 2. One-shot idempotent refetch for DNS (or cdn / both) without touching checkpoints
python3 exporter/perfops_exporter.py --target dns \
  --refetch-start "2026-12-04T12:00:00Z" --refetch-end "2026-12-04T13:00:00Z"

# 3. One-shot CDN comparison backfill
python3 exporter/perfops_exporter.py \
  --compare-start "2026-12-04T00:00:00Z" --compare-end "2026-12-04T12:00:00Z"
```

## Running Unit Tests

```bash
python3 -m unittest discover -s exporter/tests -v
```

## Running Locally

1. **Install dependencies:**
   ```bash
   cd exporter
   pip install -r requirements.txt
   ```
2. **Export environment variables and run:**
   ```bash
   export PERFOPS_API_KEY="your_perfops_api_key_here"
   export INFLUXDB_TOKEN="your_influxdb_token_here"
   export INFLUXDB_URL="http://localhost:8086"
   export INFLUXDB_ORG="perfops"
   export CDN_ENABLED="on"
   export CDN_FILTER="Cloudflare CDN"
   export DNS_ENABLED="on"
   export DNS_FILTER="Cloudflare DNS"
   python3 perfops_exporter.py
   ```

## Running with Docker

```bash
cd exporter
docker build -t perfops-exporter:latest .
docker run -d \
  -e PERFOPS_API_KEY="your_api_key_here" \
  -e INFLUXDB_TOKEN="your_influxdb_token_here" \
  -e INFLUXDB_URL="http://your-influx-server:8086" \
  -e INFLUXDB_ORG="perfops" \
  -e CDN_ENABLED="on" -e CDN_FILTER="Cloudflare CDN" \
  -e DNS_ENABLED="on" -e DNS_FILTER="Cloudflare DNS" \
  perfops-exporter:latest
```

## Kubernetes Deployment

1. **Create the Kubernetes Secret:**
   ```bash
   kubectl create secret generic perfops-secret \
     --from-literal=PERFOPS_API_KEY='your_api_key_here' \
     --from-literal=INFLUXDB_TOKEN='your_influxdb_token_here'
   ```
2. **Ensure the `perfops-dns` bucket exists** in InfluxDB and that `INFLUXDB_TOKEN` has Write permission on both `perfops-cdn` and `perfops-dns`.
3. **Apply [perfops-exporter-deployment.yaml](perfops-exporter-deployment.yaml):**
   ```bash
   kubectl apply -f perfops-exporter-deployment.yaml
   ```

## CI/CD Pipeline

The repository includes a GitHub Actions workflow (`.github/workflows/docker-build.yml`) that builds the Docker image and pushes it to `ghcr.io` whenever files under `exporter/` (or the workflow file) change.

| Tag | Description |
| --- | --- |
| `ghcr.io/drpotters/perfops-exporter:v1.2.3` | Immutable version tag — one per build. |
| `ghcr.io/drpotters/perfops-exporter:sha-<commit-sha>` | Immutable tag for the exact commit. |
| `ghcr.io/drpotters/perfops-exporter:<branch>` | Moving tag tracking the branch. |
| `ghcr.io/drpotters/perfops-exporter:latest` | Newest build from the default branch. |

## Project Structure

```text
perfops-exporter/
├── .github/
│   └── workflows/
│       └── docker-build.yml              # CI: build & push image to ghcr.io
├── exporter/
│   ├── Dockerfile                        # Multi-stage lightweight Dockerfile
│   ├── perfops_exporter.py               # Main CDN + DNS exporter script
│   ├── requirements.txt                  # Python dependencies
│   └── tests/
│       └── test_perfops_exporter.py      # Unit tests (pagination, DNS parsing, filters)
├── perfops-exporter-deployment.yaml      # Single-pod Kubernetes Deployment + PVC
└── README.md
```
