# Architecture decisions

## One local durability domain

The jobs, receipts, and per-sensor counters live in one SQLite database. WAL lets readers observe a consistent snapshot while another process writes. Full synchronous commits prioritize crash recovery over write throughput. Keeping a broker and a separate projection database would allow independent scaling, with additional recovery work whenever commits disagree.

## Leases use a generation as a fencing token

Claim updates eligibility and increments the generation in a single statement. Apply and acknowledge both require that generation and a live lease. A suspended worker therefore cannot finish a job under an expired claim. Each process uses the database clock on the same host. Extremely short leases can expire while a worker waits for SQLite's write lock. Drain surfaces the stale lease and can be rerun with a longer lease.

## Receipt and counter share one commit

Apply checks the lease inside an immediate write transaction. Inserting the job's unique receipt and incrementing the projection commit together. A separate acknowledgement intentionally leaves a recoverable window after the effect commits. A redelivery in that window increments the delivery count and reuses the receipt. Remote calls would need their own idempotency mechanism.

## Coverage of failure boundaries

The harness forces a real process to stop after claim, before the effect commit, after the effect commit, and after acknowledgement. It compares persisted IDs and per-sensor counts against independent input data. A control that removes the receipt guard must produce a second observation and fail the takeover test. The performance run measures short batches on a single host. In that sample, write contention outweighed the benefit of four workers.
