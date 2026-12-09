<div align="center">

<img src="assets/StreamFlowAI_Banner.svg" alt="StreamFlow AI — Project 88" width="100%" />

# 🌊 StreamFlow AI
### Enterprise Incremental Data Ingestion, Event Processing & Pipeline Recovery
**PROJECT 88 / 92 · DATA ENGINEERING & DATAOPS · CORPORATE PORTFOLIO 2027**

![Python](https://img.shields.io/badge/Python-CPU-3776AB?style=for-the-badge&logo=python&logoColor=white) ![Apache Spark](https://img.shields.io/badge/PySpark-Streaming-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white) ![SQLite](https://img.shields.io/badge/SQLite-Transactional_Sink-003B57?style=for-the-badge&logo=sqlite) ![SQL](https://img.shields.io/badge/SQL-Gold_Analytics-7C3AED?style=for-the-badge)

![Tests](https://img.shields.io/badge/Tests-34%2F34_PASS-16A34A?style=for-the-badge) ![Spark](https://img.shields.io/badge/Spark-Verified_PASS-15803D?style=for-the-badge) ![Replay](https://img.shields.io/badge/Replay-215_Skipped-2563EB?style=for-the-badge) ![FastAPI](https://img.shields.io/badge/FastAPI-4_Endpoints-009688?style=for-the-badge&logo=fastapi) ![Gradio](https://img.shields.io/badge/Gradio-5_Tabs-EA580C?style=for-the-badge)

![Former service](https://img.shields.io/badge/Former_Service-Govt_of_India-FF9933?style=for-the-badge) ![Ordnance Factories](https://img.shields.io/badge/Former_Service-Ordnance_Factories-138808?style=for-the-badge)

## 👤 Author — Narendra Nandyala

<img src="https://images.openai.com/static-rsc-4/ZdVwGmOoBaPXEub0ZgLNbB6iLiMuv-NvXBIRg4JlPQ9WlFNgfYW4EW6yjGMA5HJguTxhDLuzMCYOmhvWxENzFoNRiRlHFNmm6vr1CTIBs2saxo703xyhXRaugeNgMApaaf43PE8ScsJXTeAI0AF-d9YBJNxMa7yYwag6bwJ8tzs?purpose=inline" alt="Indian National Emblem" width="90" /> &nbsp; &nbsp; <img src="https://images.openai.com/static-rsc-4/hDqRg0U15a-dAR4w4Uxq3ScU5IajI3SW9LFUVTCiKQFW5ylN0FVDcztN3bcqtANGm9gN5qPS3qAVtpBkz9KoLH3pFp1QiMhK5ASx4lKIZW06-ckxx9ZfjhfIdu7sqwy3pqtq6lWf11F2UsYAS8BDfIG8O-gAkiYG2jZSz7WNUMs?purpose=inline" alt="Ordnance Factories insignia" width="90" />

**Former Jr Works Manager (Group-B Gazetted, Ministry of Defence, Govt of India)**  
Former Government of India / Ordnance Factories professional  
**MCA (Cyber Security) — SRM-IST, Chennai (Pursuing)**

[![Portfolio](https://img.shields.io/badge/Professional_Portfolio-2027-7C3AED?style=for-the-badge)](https://naren-profile2027.netlify.app/) [![GitHub](https://img.shields.io/badge/GitHub-narenmrkp-24292F?style=for-the-badge&logo=github)](https://github.com/narenmrkp)

</div>

> Independent portfolio project. Former government service is biographical, not an official endorsement. Historical emblem images reuse the prior approved portfolio references; their availability could not be verified in this environment.

---

## 🟣 Executive summary & business requirements

StreamFlow AI demonstrates a restartable incremental order-event pipeline with actual PySpark Structured Streaming, an atomic SQLite transactional sink, event-ID deduplication, version-aware updates, cancellation tombstones, quarantine, checkpoint recovery and SQL analytics. The Colab run on 10 December 2026 (IST) passed 34/34 automated tests, including four Spark-specific tests. All order and monetary data are synthetic.

| Business requirement | Engineering solution |
|---|---|
| Ingest new event files | PySpark file streaming, `availableNow`, `foreachBatch` |
| Prevent duplicate effects | Event ledger and committed-offset protection |
| Recover from failure | Injected exception, atomic rollback, reopen and retry |
| Preserve accurate order state | Versioned upserts, stale-event checks, tombstones |
| Isolate invalid records | Quarantine and reason codes |
| Deliver reconciled KPIs | Integer minor-unit SQL aggregation and REST APIs |

## 🔵 Architecture

```mermaid
flowchart LR
 A[Bronze JSON events] --> B[PySpark file streaming]
 B --> C[Ordered offsets / quality gate]
 C -->|Invalid| Q[Quarantine]
 C -->|Valid| D[Event ledger / versioned state]
 Q --> E[Atomic SQLite commit]
 D --> E
 E --> F[Gold SQL aggregates]
 F --> G[FastAPI]
 G --> H[Gradio]
 classDef source fill:#fde68a,stroke:#d97706,color:#171717;
 classDef process fill:#ddd6fe,stroke:#7c3aed,color:#171717;
 classDef safe fill:#bbf7d0,stroke:#15803d,color:#171717;
 classDef bad fill:#fecaca,stroke:#dc2626,color:#171717;
 class A source;
 class B,C,D process;
 class E,F,G,H safe;
 class Q bad;
```

The SQLite sink commits business state, event IDs, quarantine, audit and application checkpoint together. The core fault-injection test rolls back the incremental transaction, reopens the database and retries; the Spark-specific path separately validates restart and parity with the reference sink. A new Spark session reuses its file checkpoint and an empty restart consumes no new records.

## 🟢 Actual Colab execution metrics

| Metric | Observed result |
|---|---:|
| Source events | 1,215 |
| Unique orders | 1,120 |
| Active orders | 1,115 |
| Cancelled orders | 5 |
| Incremental inserts | 120 |
| Versioned updates | 60 |
| Stale events ignored | 15 |
| Duplicate events ignored | 10 |
| Invalid events quarantined | 5 |
| Committed replay offsets skipped | 215 |
| Final checkpoint | 1,215 |
| Synthetic active order value | 294,380.99 |
| Automated tests | **34/34 PASS** |

### 🟠 Core pipeline audit

| Batch | Received | Inserts | Updates | Cancelled | Stale | Duplicate | Invalid | Replay | Checkpoint | Sink time (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Initial | 1,000 | 1,000 | 0 | 0 | 0 | 0 | 0 | 0 | 1,000 | 0.015246 |
| Recovered incremental | 215 | 120 | 60 | 5 | 15 | 10 | 5 | 0 | 1,215 | 0.004180 |
| Replay | 215 | 0 | 0 | 0 | 0 | 0 | 0 | 215 | 1,215 | 0.000916 |

### 🔥 Actual Spark progress

| Batch | Input rows | Processed rows/sec | Batch duration (s) |
|---|---:|---:|---:|
| 0 | 1,000 | 242.84 | 4.118 |
| 1 | 215 | 267.75 | 0.803 |
| 2 — empty restart | 0 | 0 | 0.004 |

Core sink times and Spark end-to-end microbatch durations measure different operations. Neither is a production SLA.

### 🟡 Reconciled Gold analytics

| Channel | Orders | Active | Cancelled | Synthetic value |
|---|---:|---:|---:|---:|
| Direct | 280 | 279 | 1 | 71,101.87 |
| Email | 280 | 279 | 1 | 73,504.33 |
| Search | 280 | 279 | 1 | 74,462.76 |
| Social | 280 | 278 | 2 | 75,312.03 |

Independent review of the exported evidence confirmed 1,120 unique IDs, 1,115 active rows, five cancellation tombstones, and exact per-channel order counts and minor-unit revenue reconciliation with the Gold output.

## 🟩 Automated validation — 34/34 PASS

| Test | Observed result |
|---|---|
| Initial load | ✅ PASS |
| Initial checkpoint | ✅ PASS |
| Injected failure triggered | ✅ PASS |
| Atomic rollback of state | ✅ PASS |
| Atomic rollback of checkpoint | ✅ PASS |
| Atomic rollback of audit and ledger | ✅ PASS |
| Incremental inserts | ✅ PASS |
| Versioned updates | ✅ PASS |
| Cancellation tombstones | ✅ PASS |
| Stale and late events ignored | ✅ PASS |
| Event ID deduplication | ✅ PASS |
| Invalid event quarantine | ✅ PASS |
| Checkpoint resumed | ✅ PASS |
| Replay skipped all committed offsets | ✅ PASS |
| Replay state unchanged | ✅ PASS |
| Unique orders | ✅ PASS |
| Tombstones not resurrected | ✅ PASS |
| Record accounting | ✅ PASS |
| Offset gap rejected atomically | ✅ PASS |
| Independent revenue reconciliation | ✅ PASS |
| Gold reconciliation | ✅ PASS |
| Spark file stream initial ingestion | ✅ PASS |
| Spark checkpoint restart and new file | ✅ PASS |
| Spark restart without new data | ✅ PASS |
| Spark sink parity with transactional reference | ✅ PASS |
| API health | ✅ PASS |
| API summary accuracy | ✅ PASS |
| API channel filter | ✅ PASS |
| API missing key rejected | ✅ PASS |
| API invalid key rejected | ✅ PASS |
| API invalid channel rejected | ✅ PASS |
| API orders pagination limit | ✅ PASS |
| API audit | ✅ PASS |
| API invalid limit rejected | ✅ PASS |

## 🟦 REST API contracts & authentication

| Endpoint | Purpose | Results |
|---|---|---|
| `/health` | Health, Spark and checkpoint | HTTP 200 |
| `/summary?channel=Search` | Authenticated filtered summary | HTTP 200, 401, 422 |
| `/orders?limit=5` | Authenticated bounded order sample | HTTP 200, 401, 422 |
| `/audit` | Authenticated sink audit | HTTP 200, 401 |

The channel selector applies to `/summary` only; `/orders` returns a bounded cross-channel sample. Missing/invalid demo keys are rejected with HTTP 401. Unknown channels and invalid limits return HTTP 422. Demo authentication is not production IAM.

## 🟪 Application screenshots — actual Colab run

### 1. Streaming analytics

![Streaming analytics](screenshots/Project-88.1.png)

### 2. Incremental ingestion and recovery

![Incremental ingestion and recovery](screenshots/Project-88.2.png)

### 3. Actual Spark microbatch progress

![Actual Spark microbatch progress](screenshots/Project-88.3.png)

### 4. Authenticated summary — HTTP 200

![Authenticated summary — HTTP 200](screenshots/Project-88.4.png)

### 5. Invalid key — HTTP 401

![Invalid key — HTTP 401](screenshots/Project-88.5.png)

### 6. Missing key — HTTP 401

![Missing key — HTTP 401](screenshots/Project-88.6.png)

### 7. Bounded orders sample — HTTP 200

![Bounded orders sample — HTTP 200](screenshots/Project-88.7.png)

### 8. Architecture and execution summary

![Architecture and execution summary](screenshots/Project-88.8.png)

## 📦 Evidence & repository layout

[Run summary](evidence/run_summary.json) · [All tests](evidence/test_results.csv) · [Spark progress](evidence/spark_progress.json) · [Core audit](evidence/core_audit.csv) · [Spark sink audit](evidence/active_audit.csv) · [Quarantine](evidence/quarantine.csv) · [API examples](evidence/api_examples.json) · [OpenAPI contract](evidence/openapi.json) · [Gold analytics](gold/channel_kpis.csv) · [Full HTML execution report](StreamFlowAI_Execution_Report.html)

```text
README.md
assets/              # Local colorful project banner
screenshots/         # Eight actual UI screenshots
bronze/              # Two raw synthetic event batches
silver/              # Current order-state export
gold/                # Reconciled channel KPIs
evidence/            # Tests, audits, Spark progress, API examples
spark_checkpoint/    # Saved Spark checkpoint metadata (evidence only)
StreamFlowAI_Execution_Report.html
```

## 🛠️ Reproduction & source access

The original single-cell Colab notebook uses a CPU runtime, Java 17+, PySpark, SQLite, Pandas, FastAPI, HTTPX/TestClient, Matplotlib and Gradio. Authorized source access is available to recruiters on request. Run the notebook in a fresh compatible runtime, confirm the test output and open the Gradio interface. This repository is a documentation and evidence portfolio; the original notebook and `.py` source remain private.

## 🔴 Scope & limitations

- Synthetic file-based events only; no Kafka broker, external service or production cloud deployment.
- Spark microbatches collect small data to the driver for a single-node SQLite sink. No distributed sink or general exactly-once guarantee is claimed.
- Local persistence within the run directory; full notebook reruns create a new run directory. Cross-session cloud recovery is not demonstrated.
- APIs were tested using FastAPI's in-process TestClient and the Gradio UI. Temporary public UI link is not permanent hosting.
- Next steps: durable cloud storage, scalable transactional sink, orchestration, production identity, monitoring and Databricks validation.

<div align="center">

**Narendra Nandyala · Corporate Portfolio 2027**

<img src="https://capsule-render.vercel.app/api?type=waving&amp;color=gradient&amp;customColorList=12,20,24&amp;height=100&amp;section=footer" alt="Footer" width="100%" />

</div>
