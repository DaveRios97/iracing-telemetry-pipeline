# iRacing Telemetry & Analytics Pipeline

This repository contains a hybrid **Data Engineering (Modern Data Stack)** and **Advanced Analytics** solution built around high-frequency virtual motorsport telemetry from **iRacing**. 

It demonstrates the handling of real-time streaming data, distributed architectures, and advanced analytical proxy metrics (such as tire temperature differentials for understeer/oversteer diagnostics).

## 📘 Project Documentation

The complete technical specification, architectural decisions, data dictionaries, and implementation plan can be found in the project blueprint:

👉 **[Read the BLUEPRINT.md](BLUEPRINT.md)**

The build plan, phase by phase, with the current status of each component and the open design decisions:

👉 **[Read the ROADMAP.md](ROADMAP.md)**

## 🚀 Quick Start

This starts the backend stack (Kafka, TimescaleDB, consumer, Grafana and RustFS) and sends sample telemetry through it, so you can try the pipeline without iRacing.

### Prerequisites

- **Docker** with **Docker Compose v2** (Docker Desktop, Colima or similar).
- **Python 3.12+** to run the replayer from your machine.

### 1. Configure

Copy the template and fill in your values:

```bash
cp .env.example .env
```

| Variable | What to set |
| --- | --- |
| `KAFKA_EXTERNAL_HOST` | The LAN IP of the machine running Docker. On macOS: `ipconfig getifaddr en0` |
| `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Database name and credentials (also used by the consumer and Grafana) |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | RustFS credentials. Generate a secret with `openssl rand -hex 20` |
| `GRAFANA_ADMIN_PASSWORD` | Password for the Grafana `admin` user |

Check that Compose reads your values (no `variable is not set` warnings):

```bash
docker compose config
```

> **Set the passwords before the first start.** TimescaleDB and Grafana store their passwords in their volumes the first time they start. Changing `.env` afterwards does not change them.

### 2. Start the stack

Run every `docker compose` command from the project root, where `.env` lives:

```bash
docker compose up -d --build
```

### 3. Check that it works

```bash
docker compose ps                          # 5 containers, all "Up"
docker compose logs consumer --tail 20     # "Successfully connected to TimescaleDB"
```

Then open Grafana at <http://localhost:3000>, log in as `admin`, and go to **Connections → Data sources → TimescaleDB → Save & test**.

### 4. Send sample data (no simulator needed)

The replayer reads a sample CSV and sends it to Kafka, like the collector does live:

```bash
cd replayer
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade kafka-python   # see note below
python replay.py
deactivate
cd ..
```

Count the rows that reached the database. The sample has 36 rows:

```bash
docker compose exec timescaledb psql -U iracing -d iracing \
  -c "select count(*) from telemetry_logs;"
```

> **Note:** `replayer/requirements.txt` still pins `kafka-python==2.0.2`, which fails on Python 3.12+. Until it is updated (ROADMAP, Phase 1), install the current `kafka-python` as shown above.

### 5. Stop

```bash
docker compose down        # stop and remove the containers, keep the data
docker compose down -v     # also delete the volumes (all data)
```

### Services and ports

| Service | Port | Purpose |
| --- | --- | --- |
| Kafka | `9092` | Broker for clients outside Docker (collector, replayer) |
| Kafka | `29092` | Broker inside the Docker network (consumer) |
| TimescaleDB | `5432` | PostgreSQL with TimescaleDB |
| Grafana | `3000` | Dashboards |
| RustFS | `9000` | S3-compatible API |
| RustFS | `9001` | RustFS web console |

### Live capture with iRacing (Windows)

The collector runs on the Windows machine that runs iRacing and sends telemetry to Kafka over the LAN:

1. Copy `collector/config.example.ini` to `collector/config.ini`.
2. Set `bootstrap_server` to `<KAFKA_EXTERNAL_HOST>:9092` and `dry_run = false`.
3. Run `collector/main_collector.py`, or build `iRacingCollector.exe` with `collector/build_exe.bat` and keep `config.ini` next to the executable.

### Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| Consumer logs `password authentication failed` | The database volume was created with a different password | Use the original password in `.env`, or reset the data with `docker compose down -v` |
| The replayer or collector connects, then times out | Your LAN IP changed, so `KAFKA_EXTERNAL_HOST` is stale | Update `.env` and run `docker compose up -d kafka`. A DHCP reservation in your router avoids this |
| `No module named 'kafka.vendor.six.moves'` | `kafka-python` 2.0.2 on Python 3.12+ | `pip install --upgrade kafka-python` |
| A second copy of the repo shows the first copy's data | Compose names the project, and its volumes, after the folder | Add `COMPOSE_PROJECT_NAME=<another-name>` to that copy's `.env` |
| `variable is not set` warnings | `docker compose` was run outside the project root | Run it from the folder that has `.env` and `docker-compose.yml` |
