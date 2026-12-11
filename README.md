# DIDA-Trade

[![Build](https://github.com/gc292/dida-trade/actions/workflows/build.yml/badge.svg)](https://github.com/gc292/dida-trade/actions/workflows/build.yml)

A replicated trading service built in Java with gRPC. Multiple clients submit buy
and sell orders to a set of replicas, which use Paxos to agree on the order of
execution. The project implements Classic Paxos, Multi-Paxos and Fast Paxos, plus
causal balance reads and a partial implementation of dynamic membership.

Developed for Distributed Applications Design at Instituto Superior Técnico,
2026/2027.

## Consensus and replication

| Mode | Configuration | Behavior |
| --- | --- | --- |
| Classic Paxos | 3 replicas, schedule A | Preparation and acceptance for each log position |
| Multi-Paxos | 3 replicas, schedule A | Reuses a prepared ballot across log positions |
| Fast Paxos | 5 replicas, schedule B | Direct acceptor voting with collision recovery |
| Reconfiguration | 7 replicas, schedule C | Changes acceptor membership and transfers the decided log using Multi-Paxos |

Clients broadcast command payloads; consensus orders their request IDs. Replicas
execute the contiguous decided prefix, wait for missing payloads and deduplicate
repeated requests. A `balance` read carries the client's observed version and
waits for that dependency locally, without entering consensus.

```mermaid
flowchart LR
    Client -->|command payloads| Replicas[Replicas]
    Console[Admin console] -->|ballots and debug commands| Replicas
    Replicas --> Consensus[Classic / Multi / Fast Paxos]
    Consensus --> Log[Decided log]
    Log --> Executor[Ordered execution]
    Executor --> State[Wallets, stock and order matching]
    State -->|balance and version| Client
```

## Build and run

The supplied setup targets Linux x86-64, including WSL. It installs Java 22,
Maven 3.8.4 and Protobuf 3.12.0 into a gitignored `dev_env/` directory.

```bash
git clone git@github.com:gc292/dida-trade.git
cd dida-trade
bash scripts/setup_env.sh
source dev_env/env.sh
mvn clean install
```

With Java 22 and Maven already installed, run `mvn clean install` directly. Maven
fetches the Linux x86-64 Protobuf and gRPC generators configured in `contract/`.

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

See the [running guide](docs/running.md) for Multi-Paxos, Fast Paxos,
reconfiguration, administrative ballots and fault injection. Replicas use
base port + replica ID; the shortcuts use ports 9000 through 9002.

## Code and tests

| Module | Responsibility |
| --- | --- |
| `app` | Client commands, request identities and causal dependencies |
| `server` | Consensus coordinators, replicated log, learning and execution |
| `core` | Wallets, stock and FIFO order matching |
| `configs` | Membership schedules, leaders and quorum rules |
| `contract` | Protobuf messages and gRPC interfaces |
| `console` | Ballot changes and crash, freeze and delay controls |
| `util` | RPC collectors and asynchronous delivery helpers |

`mvn clean install` runs the full reactor and its tests. The suite covers
consensus recovery, collision handling, duplicate delivery, causal reads and
state transfer, including real gRPC and fault-injection scenarios. GitHub Actions
runs the same build on Linux with Java 22.

## Limits

State is held in memory; a process restart does not recover its previous state.
There are no checkpoints or log compaction. Schedule C uses Multi-Paxos throughout:
mixed Fast/conventional reconfiguration and retirement of historical quorums are
not implemented. State transfers resend complete prefixes.

Leader changes in Classic and Multi are requested through the console. The
implementation assumes non-Byzantine peers, stable request identities and
available quorums. It has not been benchmarked for throughput or latency.
The [running guide](docs/running.md#known-limitations) records the remaining domain
and transport limitations.

## Authors

Guilherme Caria, Filipe Mesquita and Sarthak Joshi. The Git history includes the
original course code and subsequent contributions.
