# Qubit Rayon Batch

[![Rust CI](https://github.com/qubit-ltd/rs-rayon-batch/actions/workflows/ci.yml/badge.svg)](https://github.com/qubit-ltd/rs-rayon-batch/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://qubit-ltd.github.io/rs-rayon-batch/coverage-badge.json)](https://qubit-ltd.github.io/rs-rayon-batch/coverage/)
[![Crates.io](https://img.shields.io/crates/v/qubit-rayon-batch.svg?color=blue)](https://crates.io/crates/qubit-rayon-batch)
[![Rust](https://img.shields.io/badge/rust-1.100.1+-blue.svg?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![中文文档](https://img.shields.io/badge/文档-中文版-blue.svg)](README.zh_CN.md)

Rayon-backed batch executor implementation for the Qubit Rust libraries.

## Overview

Qubit Rayon Batch provides the CPU-bound Rayon implementation for the
`qubit-batch` API. It keeps runtime-specific dependencies out of the core batch
crate while still sharing the same result, error, and progress-reporting types.

The crate provides:

- `RayonBatchExecutor`: a Rayon-backed batch executor with a dedicated thread
  pool.
- `RayonBatchExecutorBuilder`: configuration for worker count, sequential
  execution threshold, progress reporting, thread names, and stack size.
- `RayonBatchExecutorBuildError`: build-time validation and Rayon pool errors.

The executor owns one dedicated Rayon pool and reuses it across calls. Batches
at or below `sequential_threshold`, an executor configured with one worker, or a
call made from a worker in that same pool use the sequential executor supplied
by `qubit-batch`. Larger batches are submitted through Rayon’s
`in_place_scope_fifo`. The same-pool branch is a reentrancy safeguard: nested
work runs on the current worker instead of waiting for the pool workers
occupied by its parent task.

Import core batch and progress types directly from `qubit-batch` and
`qubit-progress`; this crate exports only its Rayon-specific executor API.

## Features

- Run CPU-oriented batch work on a dedicated Rayon pool.
- Delegate small batches and same-pool nested batches to `qubit-batch`'s
  sequential executor while preserving the configured task-failure policy;
  the default policy collects all task failures.
- Keep stable task indexes for failures even when work finishes out of order.
- Capture unwinding panics from task bodies as batch failures. A panic while
  destroying a `Runnable` may propagate without a structured partial outcome;
  process-aborting panics cannot be captured. Synchronous progress-reporter
  panics propagate; panics from the automatic running reporter become a
  structured progress error.
- Reuse the `qubit-batch` core API without forcing Rayon on sequential users.

`BatchExecutor::call` runs each `Callable` through its `&mut self` call
operation (the callable equivalent of `FnMut`). Rayon calls still require the
callable, result, and error types to be `Send`; the `for_each` trait methods
retain their `Fn + Send + Sync` action bound. `BatchOutcome::succeeded_count()`
counts input tasks that completed successfully. Accepted tasks can still fail
or panic. Domain measurements such as affected database rows belong in the
application result, not in that successful input count.

Callable results retain successful values and failure details, so their result
storage is O(S + F) for S successes and F failures, plus the sizes of the
stored values and errors. The API is not a streaming result channel. When a
large logical input is split into chunks, each chunk has its own outcome and
retry boundary; a failed chunk does not provide automatic cross-chunk retry or
global failure policy. The [user guide](doc/user_guide.md) includes a bounded,
bilingual chunking example.

## Installation

```toml
[dependencies]
qubit-batch = "^0.15"
qubit-rayon-batch = "0.9"
```

## Quick Start

A service validates eight records, keeps each valid record's computed value,
and needs the original position of an invalid record.

```rust
use qubit_batch::BatchExecutor;
use qubit_rayon_batch::RayonBatchExecutor;

let executor = RayonBatchExecutor::builder()
    .thread_count(4)
    .sequential_threshold(0)
    .build()
    .expect("rayon batch executor should build");

let calls = (0..8usize).map(|value| move || {
    if value == 3 {
        Err::<usize, &'static str>("invalid record")
    } else {
        Ok(value * 2)
    }
});
let result = executor.call(calls).expect("the range has an exact length");
let outcome = result.outcome();
assert_eq!(outcome.completed_count(), 8);
assert_eq!(outcome.succeeded_count(), 7);
assert_eq!(outcome.failed_count(), 1);
assert!(!outcome.is_success());
assert_eq!(outcome.failures()[0].index(), 3);
assert_eq!(result.outputs().len(), 7);
for output in result.outputs() {
    assert_eq!(*output.value(), output.index() * 2);
}
```

`Ok(BatchCallResult)` means the batch returned a result, not that every record
passed validation. Check the outcome, consume the seven successful computed
values, and use failure index 3 to locate the invalid input record. This is an
introductory validation example; measure real CPU-bound workloads and tune the
sequential threshold for your workload. See the [English user guide](doc/user_guide.md)
for execution contracts, failure policies, result memory, and chunk retry
boundaries. It also links a
[progress and failure policy example](examples/progress_and_failure_policy.rs).
Chinese readers can use the [中文用户手册](doc/user_guide.zh_CN.md).

## Source reentrancy and termination

When a scheduler produces a lazy source, same-pool reentry from that producer
thread is detected and falls back to sequential execution. Reentry from a
Rayon worker has the same fallback. Clones share worker capacity; a blocked
source can delay another clone's batch, with no cross-batch fairness guarantee.
Independent pools have independent worker capacity. The Rayon scheduler consumes the source supplied by
`execute_with_source`, which distinguishes real exhaustion from a failure-policy
stop; accepted tokens are drained before return.

Callable small-batch and single-worker fallbacks collect outputs directly on
the caller thread; Rayon same-pool reentry uses that path too. A policy stop can
still have `completed_count == task_count`, while `Finished` can include task
failures. Use counters and failure indexes alongside termination when deciding
what to retry; see the [user guide](doc/user_guide.md).

## Testing

```bash
# Run tests with the default feature set
cargo test

# Run tests with all declared features
cargo test --all-features

# Project CI checks
./.infra/bin/ci-check.sh

# Check code coverage
./.infra/bin/coverage.sh
```

## License

Copyright (c) 2025 - 2026. Haixing Hu. All rights reserved.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the
full license text.

## Contributing

Contributions are welcome. Please follow the Rust API guidelines, keep public
API documentation and tests current, and run `./.infra/bin/align-ci.sh` to format code and
`./.infra/bin/ci-check.sh` to satisfy CI requirements before submitting a pull request.

## Author

**Haixing Hu** - *Qubit Co. Ltd.*

Repository: [https://github.com/qubit-ltd/rs-rayon-batch](https://github.com/qubit-ltd/rs-rayon-batch)
