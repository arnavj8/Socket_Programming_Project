# Distributed Mutual Exclusion Using Ricart–Agrawala Algorithm

![Language](https://img.shields.io/badge/Language-C-blue) ![Platform](https://img.shields.io/badge/Platform-Linux-orange) ![Protocol](https://img.shields.io/badge/Protocol-TCP-green)

## Overview

A distributed systems project implementing the Ricart–Agrawala mutual exclusion algorithm using C, TCP socket programming, POSIX threads and Lamport logical clocks. Each peer acts as an independent distributed node and coordinates access to a critical section without a central coordinator. The critical section appends messages to a shared text file.

## Features

- Peer-to-peer communication through TCP sockets (IPv4).
- Multithreaded message reception and interactive command processing.
- Lamport logical clocks and timestamp-based request ordering.
- Node ID as a tie-breaker for equal request timestamps.
- Deferred replies and permission-based critical section entry.
- Normal message broadcasting independent of critical section requests.
- Shared-resource logging and logical clock status display.
- Support for 2–10 nodes with a fixed, consistently configured membership.

## Architecture

```mermaid
graph TD
    A[Node 1] <-->|TCP| B[Node 2]
    B <-->|TCP| C[Node 3]
    C <-->|TCP| A
    A -.-> F[Shared resource file]
    B -.-> F
    C -.-> F
```

Every pair of nodes maintains a bidirectional TCP connection. The lower-ID node initiates the connection to the higher-ID node. Each node runs an application thread and a receiver thread per remote peer. Mutexes protect local protocol state and socket writes; a condition variable lets the application wait for permissions without busy waiting.

## Algorithm

1. A requesting node increments its Lamport clock and records the request timestamp.
2. It sends a `REQUEST` to every other node.
3. A receiving node updates its logical clock using `L = max(L, received_timestamp) + 1`.
4. It defers its reply if it is inside the critical section or has an outstanding request with higher priority. Otherwise, it sends a `REPLY` immediately.
5. Requests are ordered lexicographically by `(timestamp, node_id)`; smaller values have higher priority.
6. The requester enters the critical section only after receiving one reply from every other node.
7. It appends its message to the resource file, holds the critical section for five seconds to demonstrate contention, then exits and sends all deferred replies.

The algorithm uses `REQUEST` and `REPLY` for mutual exclusion; a separate `RELEASE` packet is not required. `CHAT` is used for ordinary broadcasts.

### Message types

| Type | Purpose |
| --- | --- |
| `CHAT` | Send a normal message to all other nodes without entering the critical section. |
| `REQUEST` | Ask peers for permission to enter the critical section. |
| `REPLY` | Grant permission immediately or after a deferred request is released. |

## Repository structure

```text
Socket_Programming_Project/
├── ricart_agarwala.c      # Main C source code
├── shared_resource.txt   # Resource log
├── peer1                 # Existing peer build artifact
├── peer2                 # Existing peer build artifact
├── peer3                 # Existing peer build artifact
└── .vscode/              # Editor configuration
```

## Requirements

- Linux or Ubuntu
- GCC compiler with POSIX thread support
- Git (for cloning)
- Multiple terminals or Linux machines connected over a reachable network

On Ubuntu, install the required tools if needed:

```bash
sudo apt update
sudo apt install build-essential git
```

## Installation and compilation

```bash
git clone https://github.com/arnavj8/Socket_Programming_Project.git
cd Socket_Programming_Project
gcc -Wall -Wextra ricart_agarwala.c -o peer -pthread
```

## Running three nodes on one machine

Open three terminals in the same project directory. Run `./peer` in each terminal and enter the following configuration when prompted. Start and configure all three nodes before issuing commands.

### Terminal 1 — Node 1

```text
Enter Node ID and Port: 1 5001
Enter number of other nodes: 2
Enter Peer ID, IP and Port: 2 127.0.0.1 5002
Enter Peer ID, IP and Port: 3 127.0.0.1 5003
```

### Terminal 2 — Node 2

```text
Enter Node ID and Port: 2 5002
Enter number of other nodes: 2
Enter Peer ID, IP and Port: 1 127.0.0.1 5001
Enter Peer ID, IP and Port: 3 127.0.0.1 5003
```

### Terminal 3 — Node 3

```text
Enter Node ID and Port: 3 5003
Enter number of other nodes: 2
Enter Peer ID, IP and Port: 1 127.0.0.1 5001
Enter Peer ID, IP and Port: 2 127.0.0.1 5002
```

## Available commands

| Command | Description |
| --- | --- |
| `broadcast Hello everyone` | Send a message to all peers without writing to the shared file. |
| `request Hello from Node 1` | Obtain permission, enter the critical section and append the message to the file. |
| `status` | Display the local Lamport clock. |
| `quit` | Terminate the node and close its connections. |

## Demonstrating mutual exclusion

Issue a `request` command on Node 1, then issue another on Node 2 while Node 1 is inside the critical section. Node 2 must wait for permission until Node 1 exits. To test competing requests, issue requests on multiple nodes close together; their timestamp and ID determine priority.

Inspect the resource file in a separate terminal:

```bash
cat shared_resource.txt
```

Illustrative file contents (actual timestamps depend on execution):

```text
Node 1 | Timestamp: 1 | Message: Hello from Node 1
Node 2 | Timestamp: 3 | Message: Hello from Node 2
```

## Running on multiple physical machines

Use each machine's reachable IPv4 address instead of `127.0.0.1`. Find local addresses using `hostname -I`. Ensure the selected TCP ports are reachable and permitted by the firewall. Register all other participating nodes on every machine.

**Important:** A local file with the same name on different machines is not a genuinely shared resource. For a common log, mount a shared filesystem (such as NFS) on each machine and pass its file path as an argument:

```bash
./peer /mnt/shared/shared_resource.txt
```

The shared filesystem must already be configured and writable by all peers. On one machine, running from the same directory uses the same default file automatically.

## Complexity

For `N` participating nodes:

| Metric | Complexity |
| --- | --- |
| REQUEST messages per critical section entry | N − 1 |
| REPLY messages per critical section entry | N − 1 |
| Total mutual exclusion messages | 2(N − 1) |
| Per-node peer state | O(N) |
| TCP connections across the network | N(N − 1)/2 |

These counts exclude connection setup and ordinary chat traffic.

## Limitations

- All peers must be configured consistently and remain connected; the implementation does not provide crash recovery or dynamic membership.
- Connection attempts retry until the expected peers become available.
- A disconnected peer can cause the remaining nodes to stop processing commands; restart the group for another demonstration.
- Communication is not authenticated or encrypted; use a trusted lab network.
- Distributed mutual exclusion controls entry to the critical section but does not itself synchronize independent local files.

## Academic context

Distributed Systems and Networks (DSN) Project Under **Dr. Mohit Gupta** — Department of Computer Science and Engineering, LNMIIT, Jaipur.

## Reference

G. Ricart and A. K. Agrawala, *An Optimal Algorithm for Mutual Exclusion in Computer Networks*, Communications of the ACM, 24(1), 9–17, 1981. [DOI: 10.1145/358527.358537](https://doi.org/10.1145/358527.358537).
