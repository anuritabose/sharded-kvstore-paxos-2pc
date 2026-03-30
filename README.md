# Sharded Key-Value Store (Paxos + 2PC)

Distributed key-value storage system built for CS7210 using the DSLabs framework.
The project implements fault-tolerant replication, shard reconfiguration, and
cross-shard transactions in Java.

> [!IMPORTANT]
> This repository contains course lab solution code. Keep this repository
> **private** unless your course policy explicitly allows public sharing.

## What This Project Implements

- **At-most-once semantics** for client operations.
- **Paxos-based replication** for ordered, fault-tolerant state-machine execution.
- **ShardMaster service** for shard assignment and reconfiguration.
- **Sharded KV servers** with shard transfer during group membership changes.
- **Transactional KV operations** (`MultiGet`, `MultiPut`, `Swap`) using
  two-phase commit with locking.

## Tech Stack

- Java 17
- Gradle
- DSLabs framework and model-checking test harness

## Repository Layout

- `lab/src/` - student implementations (Paxos, ShardMaster, ShardKV, KV store)
- `lab/tst/` - lab tests
- `lab/README.md` - detailed assignment specification
- `lab/REPORT.md` - report template
- `framework/` - DSLabs framework code
- `handout-files/` - handout scaffolding and materials

## Quick Start

```bash
# from repository root
make dependencies
./gradlew test
```

Run specific lab tests:

```bash
cd lab
python3 run-tests.py --lab 4 --part 1
python3 run-tests.py --lab 4 --part 2
python3 run-tests.py --lab 4 --part 3
python3 run-tests.py --lab 4 --part 4
```

## Design Notes

- Commands flow through replicated logs to preserve ordering guarantees.
- Reconfiguration is coordinated through configuration numbers and shard handoff.
- Transactional operations rely on coordinator/participant roles and lock-based
  prepare/commit phases.
- System behavior is validated with deterministic testing and model checking.

## References

- [DSLabs](https://github.com/emichael/dslabs)
- [Paxos Made Simple](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf)
- [Google Spanner Paper](https://research.google/pubs/pub39966/)

## Disclaimer

This repository is for educational purposes as part of CS7210 Distributed
Computing. Follow your institution's academic integrity and sharing policies.

