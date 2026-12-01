# Company Recommendation System Design

## 1. What I found in the feed, and what I built

Before writing any RabbitMQ or database code, I went through all 2,518 lines in `data/feed.jsonl` with a small script ([`src/explore.py`](src/explore.py)) to see what kinds of problems actually show up in the feed. Quite a few things stood out.

- Descriptions are mixed between **English and Bahasa Melayu** (for example, *"Boutique hotel in Penang"* and then *"Hotel butik di Seremban"*, or *"Operating cafes and coffee shops"* and *"Mengusahakan kedai kopi dan kafe"*).
- 5 lines have cut-off JSON, and 6 lines are just `null`.
- 52 messages have messy registration numbers like `'syn-001988'` (lowercase) or `' SYN-001497 '` (extra spaces). Without cleaning those first, 2,000 companies look like 2,052 companies, and a company could end up recommending itself.
- 68 lines are exact duplicates, and 66 updates arrive out of order (an older `updatedAt` coming after a newer one).
- 8 messages are `company-struck-off` events with no `data` block at all.
- 14 timestamps have no timezone (`2026-08-14T09:00:00`), while the rest use `+08:00`.
- `natureOfBusiness` is `null` in 58 messages, `industry` in 134, and `state` in 74. State names also come in mixed casing (`JOHOR`, `johor`, `Johor`).
- Some `company-upserted` messages are missing `registrationNumber` (10), missing `updatedAt` (7), or have a string instead of a dictionary inside `data` (9).

From that, I kept the architecture fairly simple and split it into four small files under `src/`:

```mermaid
flowchart TD
    subgraph Ingest["1. Consumer Pipeline"]
        Feed["feed.jsonl / publish.py"] -->|company-events| MQ[("RabbitMQ")]
        MQ --> Seen{"message_id seen?"}
        Seen -->|yes| Dup["Skip + ack"]
        Seen -->|no| Check{"parse_event()"}
        Check -->|broken JSON / missing fields| Quar[("quarantine_events")]
        Check -->|struck-off| Soft["Mark is_struck_off = TRUE"]
        Check -->|valid upsert| Embed["Batch embed (Multilingual MiniLM)"]
        Soft --> DB[("companies + pgvector HNSW")]
        Embed -->|upsert if newer updatedAt| DB
    end

    subgraph Serve["2. Portal API"]
        Portal["OneCredit Portal"] -->|"GET /companies/{id}/similar"| API["FastAPI (src/api.py)"]
        API -->|"cosine search (<=>), active only"| DB
    end
```

- [`src/db.py`](src/db.py) sets up `pgvector`, creates three Postgres tables (`companies`, `processed_messages`, and `quarantine_events`), adds an HNSW cosine index, and holds the SQL helpers.
- [`src/embedder.py`](src/embedder.py) loads the `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384 dimensions) on CPU through `fastembed`, and builds a short text string for each company.
- [`src/consumer.py`](src/consumer.py) pulls messages from `company-events` in small batches of 32, cleans and validates each event, embeds the valid ones together in one model call, saves everything to Postgres, and sends `ack` only after `conn.commit()` succeeds.
- [`src/api.py`](src/api.py) is a small FastAPI service with `GET /health` and `GET /companies/{registration_number}/similar`.

### AI tools that I used

RabbitMQ and `pgvector` were both new to me before this assessment, so I used Google Gemini as a study tool and  assistant along the way. For example, I used it to explain how `ack`, `ON CONFLICT` upserts and vector indexes work in plain terms, break the build into small steps, and help check edge cases and tidy up my notes. I wrote and ran the scripts step by step on my machine, checked the database and API output myself, and could walk through how every file works.

## 2. Decisions and assumptions I made

### Three tables instead of one
Putting `companies` and its `vector(384)` column in the same Postgres table means a company's profile and its embedding always update together in one SQL statement.

Alongside `companies`, I added two small helper tables:

1. **`processed_messages`** stores each RabbitMQ `message_id` we have already handled. That lets the consumer skip exact duplicates before spending CPU time running the embedding model again.
2. **`quarantine_events`** stores broken messages with a short reason (like `bad_json` or `missing_registration_number`) and the raw message body. Because the registry team owns `company-events` with no extra arguments, I could not attach a RabbitMQ dead-letter exchange to their queue. Saving bad messages in Postgres means we can safely `ack` them out of the queue so they never block valid messages, without losing visibility into what went wrong.

The three tables mentioned have no foreign keys between them on purpose, since broken or duplicate messages often do not point to a valid company row.

Keeping `quarantine_events` actually paid off right away. On my first full run, 62 unique messages landed in quarantine. When I looked at why, 30 of them turned out to be real company updates where `updatedAt` was a Unix timestamp in milliseconds (like `1786671038000` on `SYN-000842`) rather than an ISO date string. Adding a few lines in `parse_timestamp()` recovered all 30 updates and brought quarantine down to the 32 genuinely broken messages (`2,410 upserts + 8 struck-off + 32 quarantined + 68 exact duplicates = 2,518`).

### Soft-deleting struck-off companies
When a `company-struck-off` event arrives, I mark `is_struck_off = TRUE` instead of deleting the row. Because 66 messages in the feed arrive out of order, deleting a struck-off company would allow an older `company-upserted` message arriving late to recreate that closed company by mistake. Keeping the row with `is_struck_off = TRUE` and its `updated_at` timestamp blocks older messages from overwriting it, while `src/api.py` filters `WHERE is_struck_off = FALSE` so closed companies never show up in recommendations.

### Micro-batching in the consumer
Calling a CPU embedding model 2,400 separate times one by one is slow. Instead, `src/consumer.py` grabs up to 32 messages at a time, filters out duplicates and broken rows, embeds all valid texts in a single `model.embed(texts)` batch call, commits once to Postgres, and only then sends `ack` for each message. If Postgres fails mid-batch, the transaction rolls back and the messages go back to RabbitMQ with `nack(requeue=True)`.

### Assumptions where the scenario was open
- **Missing timezones are Malaysia time (`+08:00`).** Every other ISO timestamp in the feed uses `+08:00`, so attaching `+08:00` to the 14 naive timestamps avoids an 8-hour offset when comparing dates.
- **Large numeric `updatedAt` values are Unix milliseconds.** Values above `1_000_000_000_000` are divided by `1000` and converted to UTC (`1786671038000` lands on 14 August 2026, matching the rest of the feed).
- **Missing `natureOfBusiness` uses a fallback instead of dropping the company.** To make sure no valid company is lost, `build_company_text()` combines `natureOfBusiness` and `industry` when available, and falls back to `industry - companyName` (or `companyName`) for the 58 records with no description. As a result, all 2,000 companies get an embedding.
- **Opening a struck-off company's own page still works.** Calling `/companies/{id}/similar` for a struck-off company returns `200` with `isStruckOff: true` and active alternatives, while never recommending struck-off companies to others. Unknown IDs return `404`, and `limit` defaults to `4` (capped between `1` and `20`).

## 3. How I tested it, and how good the recommendations are

### Automated tests
[`tests/test_system.py`](tests/test_system.py) has 12 tests (`uv run pytest -v`):

- **7 unit tests** check `parse_event()` and `build_company_text()` directly against the feed's edge cases (spaces and lowercase in IDs, state casing, cut-off JSON, `null` lines, missing timezones, Unix millisecond timestamps, `company-struck-off`, and missing description fallbacks) without needing Docker.
- **5 API integration tests** use FastAPI's `TestClient` against Postgres to check `/health`, verify `SYN-001550` returns 4 results sorted by similarity without recommending itself, check lowercase IDs (`syn-001550`), check `404` on unknown companies, and check `isStruckOff: true` on `SYN-001748`.

### Deep dive: bilingual model quality and API speed
For the optional deep dive, I wrote [`src/benchmark.py`](src/benchmark.py) to check whether switching from the README's English-only `BAAI/bge-small-en-v1.5` to `paraphrase-multilingual-MiniLM-L12-v2` actually made the recommendations better, and to measure response time.

Here is the cosine similarity on 5 English vs. Bahasa Melayu business pairs from the feed, plus 1 unrelated pair as a control:

| Pair | `bge-small-en-v1.5` (EN only) | `paraphrase-multilingual-MiniLM-L12-v2` |
| --- | --- | --- |
| Cafe (EN vs BM) | `0.834` | **`0.950`** |
| Hotel (EN vs BM) | `0.639` | **`0.748`** |
| Consulting (EN vs BM) | `0.565` | **`0.577`** |
| Pharmacy (EN vs BM) | `0.614` | **`0.826`** |
| Kindergarten (EN vs BM) | `0.584` | **`0.765`** |
| Unrelated control *(Hotel vs Rubber gloves)* | `0.406` | **`0.016`** |

The multilingual model scored higher on every EN-to-BM match (especially Pharmacy and Kindergarten), and did a much better job separating unrelated businesses (`0.016` vs `0.406` on a hotel vs. a rubber glove factory).

Looking at `SYN-001550` (*"Operating cafes and coffee shops in the Klang Valley"*) shows the difference in practice. In the README's mock from `bge-small-en-v1.5`, the fourth match was a logistics company (`Pacific Everbright Logistik PLT`). With the multilingual model, all 4 results are actual cafe and coffee shop businesses, including two written in Bahasa Melayu (*"Mengusahakan kedai kopi dan kafe di the Klang Valley"*) at `0.9738` similarity.

Across 50 sequential `/similar` API calls against Postgres (`127.0.0.1`), latency came out to:
- **Average:** `54.46 ms`
- **Median (`p50`):** `52.20 ms`
- **`p95`:** `81.05 ms`

Most of that ~52 ms is opening a new Postgres connection on each request rather than the `pgvector` HNSW query itself, which is already fast enough for page load and easy to speed up further.

## 4. Handling 10x the volume, and what's left

### What I would change for 10x volume
1. **Add a Postgres connection pool (`psycopg_pool`).** Right now `src/api.py` opens a fresh connection per request. Reusing pooled connections would cut API latency down to single-digit milliseconds and stop Postgres from running out of connections under heavy traffic.
2. **Run multiple consumer workers with push-based consumption.** Switching from `queue.get()` polling to `queue.iterator()` and running multiple consumer containers in parallel is already safe because `processed_messages` and `ON CONFLICT` upserts handle concurrency cleanly.
3. **Cache popular company pages in Redis.** Many portal users will open the same popular companies repeatedly while descriptions rarely change, so a short TTL cache (5 to 10 minutes, invalidated on update) would take most read traffic off Postgres.
4. **Tune the HNSW index and use a partial index.** At 20,000+ companies, I would tune `m`, `ef_construction`, and `hnsw.ef_search` against recall benchmarks, and add `WHERE is_struck_off = FALSE AND embedding IS NOT NULL` to the index so closed companies are skipped cleanly.
5. **Monitor queue lag and quarantine spikes.** Add basic metrics on queue depth, batch processing time, API `p95` latency, and `quarantine_events` count so a new upstream format change triggers an alert right away.

### What's left
- **Connection pooling in FastAPI** using `psycopg_pool.ConnectionPool` inside a FastAPI lifespan hook.
- **Full RabbitMQ-to-Postgres test in `pytest`** that publishes duplicate, out-of-order, and struck-off events to a test database and checks the final rows automatically.
- **Model version tracking** (an `embedding_model` column on `companies`) so upgrading the embedding model later can re-embed rows in the background without downtime.
- **Graceful shutdown** in the consumer so `SIGTERM` finishes and `ack`s the current batch cleanly on deploys.
- **Checking ranking rules with the product team**, such as whether portal users prefer a small tie-breaker boost for companies in the same state or industry.
