# NYC Bike Availability

Predict available Citi Bike bicycles at a chosen station, 5–60 minutes ahead.
The project includes asynchronous inference, a web UI, scheduled historical
processing and model updates, and application/container monitoring.

## Business value

A rider needs to know whether a station will have a bike when they arrive, not
only how many bikes it has now. This service combines live station inventory
with predicted arrivals and departures to help riders choose a pickup station.
For a bike-sharing operator, the same forecasts can support investigation of
supply imbalances. It is a planning estimate: maintenance and truck rebalancing
can change actual availability.

A printable service summary is in [docs/one-pager.html](docs/one-pager.html).

## Run the complete project

Install Docker with Docker Compose, clone the repository, and run:

```bash
docker compose up -d --build
```

No startup script, environment exports, downloaded training data, or initial
training is required. The repository includes a trained model and a compact
historical feature bundle. On an empty machine, initialization copies the
packaged model into the model directory; inference uses packaged features
until equally recent or newer processed history is published in ClickHouse.
Existing models are preserved. Building images takes longer on the first run.
Internet access is needed for image builds and the live Citi Bike API/map.

| Service | Address | Local login |
|---|---|---|
| Streamlit UI | http://localhost:8501 | None |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| Airflow | http://localhost:8082 | `admin` / `admin` |
| MLflow | http://localhost:5000 | None |
| Kafka UI | http://localhost:8080 | None |

These are local demonstration credentials. Optional overrides are listed in
[.env.example](.env.example); copying that file is unnecessary for default startup.

To review the project:

1. Open Streamlit, choose a station and period, and press **Request forecast**.
2. Open **Request history** to see database records, filtered by station,
   period and date range. Records usually appear within 5–10 seconds.
3. Open Grafana's provisioned dashboards for request counts, errors, predicted
   flows/availability and latency, plus container CPU, RAM and network traffic.
4. Open Airflow to inspect the processing/retraining DAGs. They start paused
   so opening the demo does not initiate a large historical download.

```bash
docker compose ps -a
docker compose logs -f inference ui
docker compose down
```

`processing`, `training`, initialization and Kafka setup containers are jobs;
exiting with code 0 is normal. `down` preserves named database volumes and
host data/model folders. Use `up -d --build` again after changing code.

## Architecture

```mermaid
flowchart TD
    User[Streamlit / Folium] -->|request ID, station, NYC time, horizon| Requests[Kafka requests]
    Requests --> Inference[Inference worker / LightGBM]
    Inference --> Answers[Kafka answers]
    Answers -->|match request ID| User
    API[Citi Bike GBFS API] -->|station catalog| User
    API -->|live bike inventory| Inference
    Bundle[Packaged model and historical features] -->|initial startup / feature fallback| Inference
    CH[(ClickHouse: published features and request history)] -->|monthly features| Inference
    Inference -->|request results| CH
    CH -->|read-only history| User
    CH --> Grafana
    Airflow[Airflow] -->|download / import / dbt| CH
    Airflow --> Training[Rolling-window training and quality gate]
    Training --> MLflow[MLflow / PostgreSQL / artifacts]
    Training --> Models[Atomic active-model pointer]
    Models -->|reload between requests| Inference
    Airflow --> PG[(PostgreSQL: orchestration metadata)]
    cAdvisor --> Prometheus --> Grafana
```

Historical trips are downloaded from the public Citi Bike archive. Raw files
are reduced to station/time counts, and dbt builds monthly activity and
weekday/time profiles in ClickHouse. Inference reads these prepared features;
it does not run dbt for each request. Airflow uses Docker jobs for processing
and training. PostgreSQL holds Airflow/MLflow metadata, and ClickHouse holds
features and prediction records.

## What the prediction means

Two LightGBM models predict arrivals and departures in five-minute bins.
The response estimates:

`available bikes = current rentable bikes + predicted arrivals − predicted departures`

Predicted availability is bounded by zero and the currently observed usable
station inventory/docks. Choose 5–60 minutes in five-minute increments. A
30-minute request at 10:12 uses full bins from 10:15 through 10:45. The UI shows
the actual interval and the live inventory observation time.

Features use only completed historical months preceding the forecast month.
If the previous month is unavailable, the newest eligible published month is
used. The initial packaged history is **October 2026**; the actual source month
and model version are visible in each result. There are no current-month trip
lags. Rebalancing and changes in serviceability are not modeled.

Each browser session has an independent reply consumer and matches its own
request IDs. The History tab is shared across visitors and displays the latest
100 matching database records. This is a small-project design without user accounts.

## Saved model evaluation

The included fixed model was trained on 2025 and validated on January, April
and July 2026: 62,150,400 station/time rows in total. The saved overall metrics
measure five-minute **trip counts**, not final bike-availability accuracy.

| Target | Model MAE | Zero baseline MAE | Model RMSE | Zero baseline RMSE |
|---|---:|---:|---:|---:|
| Arrivals | 0.2235 | 0.1711 | 0.4788 | 0.5994 |
| Departures | 0.2213 | 0.1716 | 0.4793 | 0.6003 |

RMSE improves by about 20%; MAE is worse than predicting zero. Most bins are
quiet, so a single aggregate metric is insufficient. Monthly and seasonal
reports are included in `models/lightgbm_2025/`. Availability accuracy and
sustained request throughput have not been benchmarked.

## Scheduled data updates and retraining

Enable both `update_historical_data` and `retrain_demand_models` in Airflow to
activate automation. The update DAG checks daily at 06:00 UTC, without catch-up
runs, and triggers retraining when required. The retraining DAG is otherwise
triggered on demand. A first full historical preparation can take hours;
it is separate from the immediately available packaged demo.

The workflow inspects actual stored state, repairs missing history or features,
and processes newly available months. It prefers local prepared count Parquets,
then local raw CSV/ZIP files, then downloads missing archives. Place original
Citi Bike CSV/ZIP files in `data/raw/incoming/`; keep their original month-based
filenames. For a first rolling year, feature preparation also needs the prior
month: 12 label months usually require 13 source months.

A manual update can specify `{"latest_month": "2026-10"}`. With no override,
the latest available archive is discovered. `{"smoke": true}` limits training
to two stations, 5,000 rows and five rounds; it does not promote or apply
cleanup. Historical preparation may still need substantial work.

Training selects its boosting rounds using 11 training months and the newest
month for validation, compares the candidate with the incumbent on that same
month, and refits the accepted configuration on all 12 months. Both MAE and
RMSE for both flow targets must be finite and no worse for promotion. Overlap
with the incumbent's known training/tuning period prevents an invalid
comparison. The validation score belongs to the selection fit; it is not an
independent test score for the final refit. Promotion updates an atomic model
pointer, and inference reloads between requests without a full stack restart.
MLflow retains parameters, metrics and run metadata.

## Storage and resource limits

The full training setup targets a local machine with roughly 20 GB RAM. Jobs
share a single heavy-job slot; training has a 15 GB ceiling and ClickHouse a
5 GB ceiling. These are limits, not reservations or a guarantee that every
future dataset fits. Other running services also consume memory.

Retention keeps a rolling year of label data and the earlier feature data
still needed by that window. Successfully published months release raw ZIPs,
extracted CSVs and staging tables. Cleanup keeps the active model and an
undecided candidate, removes obsolete/rejected model weights, and preserves
small tracking metadata. Request records expire after 30 days; Prometheus
keeps seven days. Named volumes hold databases, monitoring data and MLflow
artifacts; `data/` and `models/` are local bind mounts.

## Optional serving-only variant

Keep this variant for a lightweight clone-and-run demonstration without
historical collection, retraining or monitoring services:

```bash
docker compose -f compose.serving.yml up -d --build
```

It runs only Streamlit, Kafka and inference using `serving_bundle/` (about
13 MB). Live inventory still comes from the API; historical features remain
fixed at October 2026. There is no database History tab in this variant.
Stop the full stack before using it because both publish UI port 8501.
Stop this variant with `docker compose -f compose.serving.yml down`.
The default full Compose file is the version that demonstrates the grading
requirements, including database history, ETL and Grafana.

## Code and checks

| Location | Purpose |
|---|---|
| `ui/`, `inference/`, `bike_api.py` | Interface, Kafka worker, live API client |
| `pipeline/`, `processing/dbt/` | Import, prepared features, rolling training and cleanup |
| `orchestration/` | Airflow DAGs, job containers and MLflow |
| `monitoring/` | Request recorder, Grafana dashboards, Prometheus configuration |
| `serving_bundle/` | Portable trained model and fixed features |
| `models/lightgbm_2025/` | Fixed-model metadata and evaluation reports |
| `tests/` | Unit checks and opt-in integration checks |
| `experiments/` | Archived notebook and memory benchmark |

Dependencies are pinned in each service's `requirements.txt`; UI and backend
use separate environments because their Arrow requirements differ. GitHub
Actions runs backend/UI checks and validates both Compose files. Locally:

```bash
# Backend environment
pip install -r inference/requirements.txt -r processing/requirements.txt -r training/requirements.txt pytest
python -m pytest -q tests --ignore=tests/test_ui.py
# Separate UI environment
pip install -r ui/requirements.txt pytest
python -m pytest -q tests/test_ui.py
```

Optional live integration checks skip unless their documented environment
variables are enabled. Publish tests with the repository. Service events go
to Docker logs; Airflow task logs also persist in a named volume.

The project implements the advanced rubric items for broker-based inference,
scheduled database ETL, and live model updates. It also provides application
and container dashboards. It does not claim an OpenAPI service or an advanced
analytical UI. Public GitHub publication must be completed separately.
