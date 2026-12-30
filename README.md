# DIDA-Trade

[![Build](https://github.com/gc292/dida-trade/actions/workflows/build.yml/badge.svg)](https://github.com/gc292/dida-trade/actions/workflows/build.yml)
![Java 22](https://img.shields.io/badge/Java-22-B54A21)
![gRPC 1.36](https://img.shields.io/badge/gRPC-1.36-176557)
![Paxos Classic / Multi / Fast](https://img.shields.io/badge/Paxos-Classic%20%2F%20Multi%20%2F%20Fast-355C91)

A replicated trading service in **Java and gRPC**. Replicas use Classic Paxos,
Multi-Paxos or Fast Paxos to agree on the order of trades. Balance reads skip
consensus while preserving the client's causal dependencies.

Developed for Distributed Applications Design at Instituto Superior Técnico, 2026/2027.

## Consensus and replication

| Mode | Configuration | Behavior |
| --- | --- | --- |
| Classic Paxos | 3 replicas, schedule A | Preparation and acceptance for each log position |
| Multi-Paxos | 3 replicas, schedule A | Reuses a prepared ballot across log positions |
| Fast Paxos | 5 replicas, schedule B | Direct acceptor voting with collision recovery |
| Reconfiguration | 7 replicas, schedule C | Multi-Paxos transfers the decided log as acceptors shift from 0–4 to 2–6 (partial support) |

Clients broadcast commands to replicas. Paxos orders only the request IDs.
Each replica executes commands in log order, waiting for missing payloads and
ignoring duplicates.

For example, after a client buys stock, it can read its balance from another
replica. The client sends the version it observed, and the replica waits until
it has applied at least that version. A concurrent trade may still be missing.

```mermaid
flowchart LR
    Client -->|command payloads| Replicas[Replicas]
    Console[Admin console] -->|ballots and debug commands| Replicas
    Replicas --> Consensus[Classic / Multi / Fast Paxos]
    Consensus --> Log[Decided log]
    Log --> Executor[Ordered execution]
    Executor --> State[Wallets, stock and order matching]
    Client -->|balance request and minimum version| State
    State -->|balance and version| Client
```

## Failure handling

The test suite includes scenarios with real gRPC processes. Three examples show
how replicas handle failures and delayed messages.

- [Consensus retries](server/src/test/java/didatrade/server/ConsensusRegressionTest.java) freeze two replicas, submit a duplicate request and restore quorum.
- [Fast Paxos recovery](server/src/test/java/didatrade/server/FastRecoveryLoopTest.java) checks how replicas handle collisions, missing payloads and out-of-order decisions.
- [State transfer](server/src/test/java/didatrade/server/StateTransferRegressionTest.java) checks that replicas catch up when acceptor membership changes.

## Run locally

On Linux x86-64 or WSL with Java 22 and Maven, run `mvn clean install` to build
all modules and run the tests. The [running guide](docs/running.md) includes
tool installation, other Paxos modes and fault injection.

For a three-replica Classic Paxos session, run each command in its own terminal
from the repository root:

```bash
bash scripts/run.sh s0
bash scripts/run.sh s1
bash scripts/run.sh s2
bash scripts/run.sh cliente
```

In the client:

```text
add 20 100 100
add 21 100 100
sell 20 50
buy 21 50
balance 20
balance 21
```

On a fresh cluster, the trade moves 50 units of stock from user 20 to user 21.
The seller's balance rises to **150** and the buyer's falls to **50**.

## Modules

| Module | Responsibility |
| --- | --- |
| `app` | Client commands, request identities and causal dependencies |
| `server` | Consensus coordinators, replicated log, learning and execution |
| `core` | Wallets, stock and FIFO order matching |
| `configs` | Membership schedules, leaders and quorum rules |
| `contract` | Protobuf messages and gRPC interfaces |
| `console` | Ballot changes and crash, freeze and delay controls |
| `util` | RPC collectors and asynchronous delivery helpers |

## Limits

State is held in memory; a process restart does not recover its previous state.
There are no checkpoints or log compaction. Schedule C uses Multi-Paxos throughout:
mixed Fast/conventional reconfiguration and retirement of historical quorums are
not implemented. State transfers resend complete prefixes.

Leader changes in Classic and Multi are requested through the console. The
implementation assumes non-Byzantine peers, stable request identities and
available quorums.
The [running guide](docs/running.md#known-limitations) records the remaining domain
and transport limitations.
