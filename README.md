# RelayQueue

[![CI](https://github.com/yunuskula/relayqueue/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/yunuskula/relayqueue/actions/workflows/ci.yml)

RelayQueue is a Go job queue that materializes per-sensor observation counts in a local SQLite database. A producer can retry a batch with stable event IDs. A worker can die after committing a count but before acknowledging the job. The next worker may deliver the job again, while the stored receipt keeps the count from increasing twice.

[Lease and fencing](#lease-and-fencing) · [Crash recovery](#crash-recovery) · [Measurements](#measurements) · [Run locally](#reproduce)

## Lease and fencing

~~~mermaid
flowchart LR
    ready["Eligible job"] -->|"Atomic claim increments generation"| leased["Leased job and fencing token"]
    leased -->|"Current generation and live lease"| apply["Commit unique receipt and sensor increment"]
    apply -->|"Current generation, live lease and receipt"| ack["Acknowledged"]
    leased -.->|"Lease expires before effect commit"| ready
    apply -.->|"Lease expires before acknowledgement"| ready
    leased -->|"Current generation, live lease and existing receipt"| skip["Preserve existing count"]
    skip -->|"Current generation and live lease"| ack
~~~

**Claim** uses a single `UPDATE … RETURNING` ordered by eligibility time and sequence. It moves the eligibility timestamp into the future and increments `attempts`, which doubles as the fencing generation. Expiry permits takeover, and the increment distinguishes the new claim even when the previous worker later resumes. **Apply** checks the generation and expiry inside an immediate write transaction. The worker increments the sensor count only if it inserts the job's unique receipt. **Acknowledge** is a separate guarded update that requires the receipt. [SQLite schema and operations](internal/queue/store.go) · [Architecture decisions](docs/architecture.md)

These boundaries distinguish delivery from the durable effect. An unfinished job can be delivered again when a worker drains after expiry. Each committed job ID contributes at most one increment while its receipt remains intact. An acknowledged job has a committed receipt. A committed count can be visible before acknowledgement. This guarantee covers the local SQLite effect. Remote side effects would require an idempotency protocol of their own. [Takeover test](internal/queue/store_test.go#L55) · [Receipt rollback test](internal/queue/store_test.go#L91)

### Access paths and cost

The partial `ready` index covers unfinished jobs by `(available_ms, seq)` and supports picking the earliest eligible entry without sorting the queue. ID, receipt and sensor lookups use unique indexes. In an indexed B-tree model, ingestion performs $O(B \log(J+B))$ job-index work for a batch of $B$ inputs over $J$ existing jobs. Each claim, apply and acknowledgement touches a bounded number of indexes with logarithmic tree access in their respective table sizes. Those costs exclude lock wait and commit I/O. A drain requires work for every delivery attempt, including redeliveries. SQLite's single-writer serialization still constrains all worker processes sharing the database. [Queries and indexes](internal/queue/store.go)

## Crash recovery

The harness forces worker termination at a named boundary in the real processing path, reads persisted state through the CLI before retry, then drains until completion. Its Python audit independently compares every completed job and sensor, every receipt and each sensor total against generated input. It also runs SQLite integrity and foreign-key checks. [Crash harness and independent audit](scripts/verify.py)

| Stop point | Persisted state before retry | Deliveries after recovery | Recorded kills |
|---|---|---:|---:|
| After claim | Pending, no receipt or count | 2 | 3 |
| After writing the effect, before commit | Pending, uncommitted receipt and count rolled back | 2 | 3 |
| After effect commit, before acknowledgement | Pending, receipt and count present | 2 | 3 |
| After acknowledgement | Complete, receipt and count present | 1 | 3 |

All recorded trials ended with one receipt and one observation. The negative control in a temporary source copy counted a replayed receipt again, and the takeover test rejected the resulting double count. [Raw crash and mutation records](results/local.json)

## Measurements

12 process kills across 4 boundaries. 6 load runs of 256 unique jobs each. Median drain throughput: 197.5 jobs/s with one worker, 184.0 with four.

| Worker processes | Trials | Median drain rate | Observed range |
|---:|---:|---:|---:|
| 1 | 3 | 197.5 jobs/s | 190.8–200.1 jobs/s |
| 4 | 3 | 184.0 jobs/s | 174.6–188.7 jobs/s |

Four processes gave a roughly 6.9% lower median drain rate in this sample. Each run used a fresh database and the same number of unique jobs. The clock includes worker process launch, drain and shutdown. Ingestion and the independent audit happen outside that interval. SQLite writer serialization and worker overhead are plausible contributors. The harness recorded elapsed time, so it cannot isolate their individual costs. This is a short-batch Windows sample rather than a sustained capacity measurement. [Raw trials and environment](results/local.json) · [Load harness](scripts/verify.py#L122)

The raw sample records source and dependency digests. It belongs to the implementation commit `b67973b`. The current checkout also includes later input-parsing hardening. The retained rates describe the measured revision. [Recorded source commit](https://github.com/yunuskula/relayqueue/commit/b67973b2bdd3bdcc320494526f35b870c661249e) · [Raw manifest](results/local.json)

## Reproduce

Requires Go 1.25+ and Python 3.10+ for the harness. From the checkout in Bash:

~~~sh
go run ./cmd/relayqueue -db demo.sqlite ingest < examples/observations.jsonl
go run ./cmd/relayqueue -db demo.sqlite drain
go run ./cmd/relayqueue -db demo.sqlite totals
python scripts/verify.py
~~~

The example repeats one event and prints `{"north":1,"south":1}` for a fresh database. In PowerShell, pipe `Get-Content examples/observations.jsonl` to the ingest command. To collect a separate full-size sample, run `python scripts/verify.py --full --output repeat.json`. CI exercises compact verification on Linux and Windows and runs the race detector on Linux. [Go queue tests](internal/queue/store_test.go) · [Workflow](.github/workflows/ci.yml)

| Command | Contract |
|---|---|
| `ingest` | Commits a bounded JSON Lines batch atomically. Repeated identical IDs are accepted. A conflicting sensor or a duplicate event field, including an alias by casing or JSON escaping, rejects the batch. |
| `drain` | Processes currently eligible jobs. Invoke it again after a stopped worker's lease expires. |
| `status` / `totals` | Read a consistent queue snapshot or committed per-sensor counts. Delivery attempts can exceed completed jobs. |

Flags precede the command. `-lease 10s` sets claim duration. Event IDs and sensor labels use 1–96 ASCII label characters. Ingest accepts up to 10,000 events per batch. A failed command writes a diagnostic to stderr and exits nonzero. [CLI and validation](cmd/relayqueue/main.go)

## Limits and authorship

WAL and full synchronous commits put jobs, receipts and counts in one local durability domain. The queue assumes a local filesystem and one machine clock. It has no lease renewal, daemon, multi-host coordination or retention policy. Short leases can expire while a worker is waiting on the writer lock. Process-kill recovery was exercised on a running host. Storage power-loss behavior remains unmeasured. [Architecture decisions](docs/architecture.md)

OpenAI Codex implemented the project and its verification harness for the requested engineering portfolio. The published sample was generated by the harness with synthetic observations.

[MIT License](LICENSE)
