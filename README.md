# MiniSpark

A mini implementation of Apache Spark built in C, using a multi-threaded execution engine to process data pipelines in parallel on a single node.

## Overview

MiniSpark models data processing as a directed acyclic graph (DAG) of RDDs (Resilient Distributed Datasets), where transformations are lazily evaluated and only materialized when an action (`count` or `print`) is triggered. Partitions across independent branches of the DAG are computed concurrently using a thread pool.

**Supported transformations:** `map`, `filter`, `join`, `partitionBy`

**Supported actions:** `count`, `print`

## Architecture

- **Thread pool** — spawns one worker thread per available CPU core (detected via `sched_getaffinity`), backed by a producer-consumer work queue using pthreads mutex and condition variables
- **DAG scheduler** — recursively traverses the RDD DAG and submits partition tasks to the work queue only once all their dependencies are materialized, avoiding deadlock
- **Metrics monitor** — a dedicated monitoring thread drains a separate metrics queue and writes task timing data (creation time, scheduled time, execution duration) to `metrics.log`
- **Doubly-linked list** — custom intrusive linked list used for partition data, task queues, and dependency tracking

## Build & Run

```bash
make
```

Executables for example applications are placed in `bin/`. Run the tests with:

```bash
cd tests && ./run-tests.sh
```

## Example Applications

| App | Description |
|---|---|
| `linecount` | Counts total lines across input files |
| `grep` / `grepcount` | Filters lines matching a pattern |
| `cat` | Prints all lines from input files |
| `sumjoin` | Joins two datasets on a key and sums values |
| `concurrency` | Stress-tests parallel execution |

## Key Files

| File | Description |
|---|---|
| `solution/minispark.c` | Core implementation: thread pool, DAG executor, RDD materializer |
| `solution/minispark.h` | Public types and API |
| `lib/lib.c` / `lib.h` | Mapper, filter, joiner, and partitioner functions used by applications |
| `applications/` | Example programs built on the MiniSpark API |

## Technologies

- C (C11), pthreads, POSIX
- Synchronization: mutex locks, condition variables
- Profiling: `clock_gettime` with `CLOCK_MONOTONIC`
