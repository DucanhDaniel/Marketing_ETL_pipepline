# Marketing ETL Pipeline

This repository contains the backend server for the Marketing ETL Pipeline project, providing a high-performance reporting API, real-time dashboard monitoring, distributed Celery task processing, and an intelligent AIMD-controlled pipeline for Facebook Ads and TikTok GMV data ingestion into Google Sheets.

---

## 🚀 Key Features

- **High Throughput & Scalability**: Proven in a production environment to process **400k+ records per day**.
- **Async Job Processing**: Utilizes **Celery** and **Redis** for handling background tasks such as generating reports and data processing.
- **AIMD Dynamic Concurrency Gate**: Controls simultaneous Facebook Graph API batch requests via Additive Increase / Multiplicative Decrease algorithm (Initial: 6, Min: 2, Max: 8), scaling up on success and halving on rate limits.
- **Distributed Rate Limit Coordinator (Redis)**: Shares real-time rate limit usage (`app_usage_pct`, `account_usage_pct`) across worker threads and processes with 60s TTL. Granularly isolates throttled accounts from healthy accounts and performs preflight checks to self-delay before hitting Facebook.
- **High Throughput Wave Execution**: `ThreadPoolExecutor` parallel wave batching replaces sequential loops, achieving **3x – 6x higher ingestion speed**.
- **Worker Resilience & Auto-Healing**: Resilient MongoDB lazy connections and Celery healthcheck pings (`celery inspect ping`) with Docker Compose healthcheck dependencies, eliminating crash loops.
- **Facebook Ads Integration**: Two-Phase Fetching Strategy (`services/facebook/daily_processor2.py`) fetching filtered insights first, then batching metadata join by ID.
- **TikTok GMV Integration**: Tracking and analysis of Gross Merchandise Value, with detailed performance tracking for Product and Creative levels (`services/gmv`).
- **Currency Exchange**: Service for handling currency conversion (`services/currency`).
- **Google Sheets Integration**: Formatted data writing, automatic schema matching, and append/overwrite modes (`services/sheet_writer` & `utils/utils.py`).
- **Monitoring Dashboard**: Web interface to track jobs, inspect live worker execution logs, and visualize API usage metrics (`/dashboard`).
- **Nginx Gatekeeper**: Reverse proxy protecting dashboard and API endpoints with HTTP Basic Auth.
- **Interactive API Documentation**: Auto-generated Swagger UI available at `/docs`.

---

## 🛠 Tech Stack

- **Framework**: [FastAPI](https://fastapi.tiangolo.com/) (ASGI) & [Uvicorn](https://www.uvicorn.org/) / [Gunicorn](https://gunicorn.org/)
- **Package & Environment Manager**: [uv](https://github.com/astral-sh/uv) (Python 3.12 pinned)
- **Database**: [MongoDB](https://www.mongodb.com/) (Job logs, task history, caching)
- **Message Broker & Distributed Cache**: [Redis](https://redis.io/) (Celery broker, rate limit state, concurrency coordination)
- **Task Queue**: [Celery](https://docs.celeryq.dev/) (Prefork workers with healthcheck probes)
- **Reverse Proxy**: [Nginx](https://nginx.org/) (Port 8011 gatekeeper with Basic Auth)
- **Containerization**: [Docker](https://www.docker.com/) & Docker Compose

---

## 🧠 Rate Limiting & Concurrency Architecture

### 1. AIMD Concurrency Gate (`services/facebook/rate_limiter/concurrency_gate.py`)
```text
                  +-----------------------------------+
                  |  Initial Concurrency: 6 (Min: 2, Max: 8)  |
                  +-----------------------------------+
                       |                           ^
     >= 20s of success |                           | Halve concurrency
     (Additive Increase|                           | + 60s cooldown
            +1 slot)   v                           | (Multiplicative Decrease)
                  +-----------------------------------+
                  |  Hard Rate Limit Error Hit        |
                  |  (Codes: 4, 17, 80000, 80004...)  |
                  +-----------------------------------+
                       |
                       | Idle > 30 mins
                       v
                  +-----------------------------------+
                  |   Reset to Initial Concurrency (6)|
                  +-----------------------------------+
```

- **Thread-safe**: Implemented with `threading.RLock()` and `threading.Condition`.
- **In-memory fallback**: If Redis is unreachable, seamlessly switches to local thread management without blocking or crashing tasks.

### 2. Rate Limit Coordinator (`services/facebook/rate_limiter/rate_limit_coordinator.py`)
- **Shared State**: Real-time tracking of usage percentages in Redis with 60s TTL (`fb:ratelimit:app:<id>:usage` and `fb:ratelimit:acc:<id>:usage`).
- **Scope Separation**:
  - **App-level lock** (Code 4 or App Usage $\ge 95\%$): Locks only the Facebook App for 300s (or 60s if $\ge 75\%$).
  - **Account-level lock** (Code 17 $\rightarrow$ 300s; Code 80000/80004 $\rightarrow$ 600s; Other codes $\rightarrow$ 180s): Locks *only* the affected ad account. Other ad accounts under the same job continue processing.
- **Preflight Throttle**: Checks locks prior to dispatching each wave batch. If throttled, sleeps proactively instead of getting penalized by Facebook.

---

## 📦 Installation & Setup

### Prerequisites
- Docker & Docker Compose
- Python 3.12+ (managed via `uv` recommended)

### 1. Clone & Environment Configuration
```bash
git clone https://github.com/DucanhDaniel/Tiktok_OpenDB_server.git
cd Tiktok_OpenDB_server
```

Create a `.env` file in the root directory:
```env
# Application & Broker
REDIS_HOST=redis
REDIS_PASSWORD=opendb_redis_123

# MongoDB
MONGO_ROOT_USER=root
MONGO_ROOT_PASSWORD=opendb_mongodb_123
MONGO_DATABASE=opendb_database
MONGO_URI="mongodb://${MONGO_ROOT_USER}:${MONGO_ROOT_PASSWORD}@mongo:27017/"
MONGO_LOCAL_URI="mongodb://${MONGO_ROOT_USER}:${MONGO_ROOT_PASSWORD}@localhost:27017/"

# Google Sheets
GOOGLE_CREDENTIALS_PATH=db-connector-v1-b12681524556.json
GOOGLE_SPREADSHEET_ID=1tIKnATQ5886Kguu8AUbZ9XVU1Xww0wa4ido5ELbh0LQ

# Facebook API
FACEBOOK_ACCESS_TOKEN=your_facebook_access_token_here
FB_APP_ID=your_fb_app_id
FB_APP_SECRET=your_fb_app_secret

# TikTok API (Optional)
TIKTOK_ACCESS_TOKEN=your_tiktok_token
```

### 2. Start Services via Docker Compose
```bash
docker compose up -d --build
```

Verify service health:
```bash
docker compose ps
```
All containers (`nginx_gatekeeper`, `tiktok_api_server`, `celery_worker`, `my-mongo-db`, `my-redis-server`) should be in `Up (healthy)` state.

### 3. Service Access Ports
- **API & Dashboard Gateway**: `http://localhost:8011`
- **Dashboard UI**: `http://localhost:8011/dashboard` (Default Auth: `admin` / `.htpasswd`)
- **Swagger Docs**: `http://localhost:8011/docs`
- **Exposed Host DBs** (for local scripts/debugging):
  - Redis: `127.0.0.1:6379`
  - MongoDB: `127.0.0.1:27017`

---

## 🧪 Running Unit Tests

The test suite validates the Concurrency Gate, Rate Limit Coordinator, Concurrent Wave Execution, Error Handlers, and Worker Resilience:

```bash
uv run python -m unittest discover -s tests/unit
```

### Test Coverage Summary
| Test Suite | Description |
| :--- | :--- |
| `test_concurrency_gate.py` | AIMD bounds, +1 growth every 20s, halving on error, cooldown, 30m idle reset, context manager, Redis sync |
| `test_rate_limit_coordinator.py` | Usage TTL 60s, App vs. Account lock scopes, error backoffs (4, 17, 80000, 613), preflight throttling, in-memory fallback |
| `test_concurrent_wave.py` | ThreadPoolExecutor wave execution, batch ordering preservation, preflight throttle self-delay |
| `test_rate_limit.py` | EnhancedBackoffHandler response rate limits, summary limits, combined priority |
| `test_worker_resilience.py` | Lazy MongoDB client, Celery ping resilience, Docker Compose healthcheck deps |

---

## 🏃 Running Real Reports

A standalone CLI runner script is included to trigger and monitor production reports:

```bash
# Run with default active accounts
python run_real_facebook_report.py

# Customize date range
python run_real_facebook_report.py --start 2026-08-01 --end 2026-09-10

# Specify destination sheet & tab
python run_real_facebook_report.py --sheet-id "1tIKnATQ5886Kguu8AUbZ9XVU1Xww0wa4ido5ELbh0LQ" --sheet-name "(FAD) Facebook Ads Data - Campaign Daily Report"

# Append to sheet instead of overwrite
python run_real_facebook_report.py --append
```

---

## 📖 API Reference

### 1. Create Report Job
* **Endpoint**: `POST /reports/create-job`
* **Content-Type**: `application/json`

#### Example Request:
```json
{
  "task_type": "facebook_daily",
  "job_id": "job_fb_001",
  "task_id": "task_fb_001",
  "access_token": "YOUR_FB_ACCESS_TOKEN",
  "start_date": "2026-08-20",
  "end_date": "2026-09-10",
  "user_email": "user@example.com",
  "spreadsheet_id": "1tIKnATQ5886Kguu8AUbZ9XVU1Xww0wa4ido5ELbh0LQ",
  "sheet_name": "(FAD) Facebook Ads Data - Campaign Daily Report",
  "template_name": "Campaign Daily Report",
  "accounts": [
    {"id": "act_336711191536685", "name": "18/9_VND_1"},
    {"id": "act_948290596967304", "name": "BM MẠNH SÁO 2"}
  ],
  "is_overwrite": true,
  "selected_fields": [
    "campaign_name",
    "spend",
    "impressions",
    "clicks",
    "cpc",
    "ctr"
  ]
}
```

### 2. Cancel Job
* **Endpoint**: `POST /reports/{job_id}/cancel`
* Sets cancellation flag in Redis (`job:{job_id}:cancel_requested`). The worker checks this flag between waves and gracefully aborts.

### 3. Dashboard API
* **Endpoint**: `GET /api/dashboard?time_range=7d`
* **Auth**: HTTP Basic Auth
* Returns aggregated job statistics, success/failure counts, and time series.

### 4. Job Logs
* **Endpoint**: `GET /api/dashboard/logs/{job_id}`
* **Auth**: HTTP Basic Auth
* Returns complete worker stdout and execution logs stored in MongoDB `task_logs`.

---

## 📋 Supported Templates

### 1. Facebook Ads (`task_type`: `facebook_daily`, `facebook_performance`, `facebook_breakdown`)
Configuration and field definitions are maintained in `services/facebook/constant.py`.

| Template Name | Task Type | Level | Strategy |
| :--- | :--- | :--- | :--- |
| `Campaign Daily Report` | `facebook_daily` | Campaign | Direct insights pagination with spend > 0 filtering |
| `Ad Daily Report` | `facebook_daily` | Ad | Two-Phase: /insights $\rightarrow$ metadata fetch for active IDs |
| `Campaign Overview Report` | `facebook_performance` | Campaign | Aggregated metrics over period |
| `Campaign Performance by AGE & GENDER` | `facebook_breakdown` | Campaign | Flattened breakdown slices |
| `Campaign Performance by Platform` | `facebook_breakdown` | Campaign | Publisher platform & placement |

### 2. TikTok GMV (`task_type`: `product`, `creative`)
| Template Name | Description |
| :--- | :--- |
| `product` | Product performance details and GMV |
| `creative` | Video creative performance details and GMV |

---

## 📊 Dashboard Guide

The dashboard provides a centralized view of all reporting jobs.

### 1. Job List
The main view provides a summary of all active and completed jobs. You can monitor the status, start time, and progress of each report generation task.

![Job List Overview](docs/images/Screenshot%202026-02-15%20160725.png)
*Figure 1: Dashboard Overview*

![Job List Details](docs/images/Screenshot%202026-02-15%20160740.png)
*Figure 2: Viewing Top user status*

![Job List Pagination](docs/images/Screenshot%202026-02-15%20160755.png)
*Figure 3: Job List*

### 2. Task Details
Clicking on a specific **Job ID** opens the detailed view. Here you can see:
*   **API Usage Charts**: Visualize the number of API calls and potential rate limits.
*   **Execution Logs**: Real-time logs from the worker process.

**API Usage Tracking:**
![API Usage Charts](docs/images/Screenshot%202026-02-15%20161017.png)

**Worker Execution Logs:**
![Worker Logs](docs/images/Screenshot%202026-02-15%20161038.png)

---

## 🗂 Project Structure

```text
Tiktok_OpenDB_server/
├── docker-compose.yml              # Services definition (api, worker, redis, mongo, nginx, autoheal)
├── Dockerfile                      # Python container build configuration
├── main.py                         # FastAPI entrypoint, routing, CORS, and middleware
├── pyproject.toml                  # Project metadata and dependencies (pinned Python 3.12)
├── run_real_facebook_report.py     # Standalone CLI runner for real data execution
│
├── models/
│   └── schemas.py                  # Pydantic schemas (CreateJobRequest, etc.)
│
├── services/
│   ├── database/                   # MongoDB client with retry and lazy init
│   ├── facebook/                   # Facebook Graph API reporting engine
│   │   ├── base_processor.py       # FacebookAdsBaseReporter with concurrent wave execution
│   │   ├── daily_processor2.py     # Two-phase daily reporter
│   │   ├── generic_processor.py    # Overview performance reporter
│   │   ├── breakdown_processor.py  # Demographic/placement breakdown reporter
│   │   ├── constant.py             # Template schemas, conversion mappings, action maps
│   │   ├── err_handler/            # Rate limit backoff & error classification
│   │   └── rate_limiter/           # [NEW] AIMD Concurrency Gate & Rate Limit Coordinator
│   │       ├── concurrency_gate.py       # Dynamic AIMD gate (2-8 slots, 20s growth, 60s cooldown)
│   │       └── rate_limit_coordinator.py # Distributed Redis rate limit coordinator & preflight
│   ├── gmv/                        # TikTok GMV tracking services
│   ├── sheet_writer/               # Google Sheets writer service
│   └── currency/                   # Currency exchange service
│
├── workers/
│   ├── tasks_modular.py            # Celery app, Celery beat, run_report_job task
│   ├── facebook_ads_worker.py      # Facebook report worker implementations
│   └── base_report_worker.py       # Base worker lifecycle and progress reporter
│
└── tests/
    └── unit/
        ├── test_concurrency_gate.py       # Tests for AIMD dynamic gate logic
        ├── test_rate_limit_coordinator.py # Tests for Redis state & lock scopes
        ├── test_concurrent_wave.py        # Tests for ThreadPool wave execution
        ├── test_rate_limit.py             # Tests for EnhancedBackoffHandler
        └── test_worker_resilience.py      # Tests for lazy DB client & Celery pings
```

---

## 🤝 Contributing & Maintenance

1. Ensure all unit tests pass before committing:
   ```bash
   uv run python -m unittest discover -s tests/unit
   ```
2. When introducing new environment dependencies, update `pyproject.toml` using `uv add <package>` to maintain lockfile integrity.
3. Test container health after Docker Compose edits:
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
