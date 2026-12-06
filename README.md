# RelayQueue

[![CI](https://github.com/yunuskula/relayqueue/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/yunuskula/relayqueue/actions/workflows/ci.yml)

A durable Go job queue for counting sensor observations. An edge collector can resend a batch after losing a response. Independent worker processes can die and restart against the same SQLite file. The collector gives each observation a stable ID; the committed count for its sensor increases once, even when the same job is delivered again.

## Try it

Requires Go 1.25 or later. From this directory, in Bash:

```sh
go run ./cmd/relayqueue -db demo.sqlite ingest < examples/observations.jsonl
go run ./cmd/relayqueue -db demo.sqlite drain
go run ./cmd/relayqueue -db demo.sqlite totals
```

The example repeats one observation. The final command prints `{"north":1,"south":1}`. Rerun all three commands against the same file to exercise producer idempotency. In PowerShell use `Get-Content examples/observations.jsonl | go run ./cmd/relayqueue -db demo.sqlite ingest` for the first command.

## Operator contract

| Command | Behavior |
| --- | --- |
| `ingest` | Reads one JSON object per line with an event ID and sensor label. Commits the entire batch. Repeated identical events succeed. An existing ID paired with a different sensor rejects the batch. |
| `drain` | Claims currently eligible jobs until none remain. Each worker is a separate process against the same local file. Run drain again after a crashed worker's lease expires. |
| `status` | Returns a consistent snapshot of jobs, acknowledgements, receipts, observations and total deliveries. Deliveries can exceed the number of jobs. |
| `totals` | Returns committed observation counts keyed by sensor. A durable effect can be visible before its job is acknowledged. |

Place flags before the command. `-lease 10s` sets the claim duration. Labels are 1–96 ASCII characters, starting with a letter or digit and allowing dots, underscores and hyphens afterward. Input is bounded at 10,000 events per transaction. A failed command writes a diagnostic on stderr and exits nonzero.

Each line may provide the event ID and sensor field only once, including case variants and JSON-escaped spellings. A duplicate field rejects the batch before any event is written.

## Why redelivery is safe

1. **Claim.** One SQLite update selects the earliest eligible job and returns an incremented generation. The generation distinguishes a new owner from a suspended older worker.
2. **Apply.** Under a write transaction, the worker checks the lease, inserts a unique receipt for the job, and increments the sensor total only when it inserted that receipt. Both writes commit together. A redelivery with an existing receipt leaves the total intact.
3. **Acknowledge.** A separate update requires the same live generation and a committed receipt. If the worker dies between applying and acknowledging, a later owner sees the receipt and completes the job.

SQLite WAL and full synchronous commits put the queue, receipts and materialized counts in one durability domain. SQLite serializes writes, including writers in different processes. That constraint is visible in the load measurements. The separate acknowledgement deliberately exposes the failure window encountered when a worker finishes useful work before it reports completion.

| Guarantee | Implementation and verification |
| --- | --- |
| A repeated event ID is idempotent and a conflicting batch rolls back | [Enqueue transaction](internal/queue/store.go#L86) · [Replay and conflict test](internal/queue/store_test.go#L31) |
| Expired lease owners cannot apply or acknowledge work after takeover | [Claim and apply](internal/queue/store.go#L120) · [Takeover test](internal/queue/store_test.go#L55) |
| A committed receipt gates one local sensor increment | [Receipt and count transaction](internal/queue/store.go#L142) · [Rollback test](internal/queue/store_test.go#L91) · [Negative control and crash observations](results/local.json) |

## Crash evidence

The harness starts the production processing path inside a test-only child executable. The child signals a named boundary and blocks. The parent forcibly terminates it (`SIGKILL` on Unix, process termination on Windows), reopens the database and inspects state **before** allowing a retry. Recovery then goes through the shipped CLI.

| Kill boundary | Immediately after reopening | Expected final deliveries |
| --- | --- | --- |
| After claim | Incomplete job, no receipt or count | Two |
| After writing the receipt and count, before commit | Incomplete job, both uncommitted writes rolled back | Two |
| After effect commit, before acknowledgement | Incomplete job with a receipt and count | Two, one count |
| After acknowledgement | Complete job with a receipt and count | One |

The independent Python audit compares every completed job ID and sensor with the generated inputs, checks every receipt and each per-sensor count, and runs SQLite's integrity and foreign-key checks. A negative control removes the deduplication guard in a temporary source copy. The takeover regression test must detect the resulting double count. The test binary is the only entry point that can pause workers at checkpoints. [Crash harness and audit](scripts/verify.py) · [Test worker](internal/queue/store_test.go#L158)

## Measurements

12 process kills across 4 boundaries. 6 load runs of 256 unique jobs each. Median drain throughput: 197.5 jobs/s with one worker, 184.0 with four.

[Raw measurements](results/local.json) include the machine environment, per-run timings, delivery counts, crash observations and the negative control. Each load run starts with a fresh database, repeated IDs and known per-sensor totals. Timing includes worker process startup, draining and shutdown. Input generation, ingestion and the independent audit are outside the timed interval. Runs alternate configurations in a seeded shuffled order. The sample describes one host and short batches; disk speed, durability settings and competing workloads influence the result.

## Reproduce

With Go and Python 3.10+ on PATH, run from this directory:

```sh
python scripts/verify.py
```

This runs Go vet, unit and CLI tests, builds the production and test executables, performs the crash matrix, compares one- and four-process drains and exercises the negative control. For the measured workload run `python scripts/verify.py --full --output repeat.json`. CI repeats the compact experiment on Linux and Windows, retains both raw reports and runs the Go race detector on Linux.

## Limits and authorship

The single-application database must be on a local filesystem. Workers share the machine clock. Lease expiry makes a job eligible, and a running or newly invoked worker must claim it. The implementation has no lease renewal, daemon, retention policy or multi-host coordination. Long-lived deployments need a policy for job and receipt retention. Deleting receipts shortens the deduplication guarantee. Remote effects such as webhooks need their own idempotency protocol. The experiment covers abrupt process loss on a running machine; storage power-loss behavior was not measured.

OpenAI Codex implemented the project and its verification harness for the requested engineering portfolio. The published sample was generated by the harness with synthetic observations.

See the [architecture decisions](docs/architecture.md). Licensed under the [MIT License](LICENSE).
