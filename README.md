# Raft Consensus Algorithm Implementation in Python

A clear, modular, and simulated implementation of the **Raft Consensus Algorithm**, designed for educational purposes and understanding distributed systems. This project implements leader election, log replication, and safety mechanisms with local persistence.

## 🚀 Features

* **Leader Election:** Nodes transition between Follower, Candidate, and Leader states based on randomized election timeouts.
* **Log Replication:** The leader synchronizes client commands across the cluster using `AppendEntries` RPCs.
* **Persistence:** Node state (`current_term`, `voted_for`, and `log`) is persisted to JSON files, allowing recovery after crashes.
* **Safety:** Implements consistency checks, log matching property, and majority-based commit logic.
* **Simulation Environment:** A built-in cluster simulator to demonstrate real-time consensus and fault tolerance.

---

## 🏗️ Architecture

The project is divided into several logical components:

| Component | Description |
| --- | --- |
| `Node` | The core class managing state transitions, RPC handlers, and timers. |
| `RPC` | Definition of `RequestVote` and `AppendEntries` message structures. |
| `LogEntry` | Represents individual commands stored in the replicated log. |
| `Timers` | Threaded timers for election timeouts and leader heartbeats. |
| `Storage` | Logic for persisting state to local JSON files (`node_x_state.json`). |

---

## 🛠️ Installation

1. **Clone the repository:**
```bash
git clone https://github.com/yourusername/raft-python.git
cd raft-python

```


2. **No external dependencies required:**
This project uses only the Python Standard Library (`threading`, `json`, `time`, `random`).

---

## 🚦 Usage

To run the simulated cluster and see Raft in action:

```bash
python main.py

```

### What happens in the simulation?

1. **Bootstrap:** 3 nodes are initialized as Followers.
2. **Election:** Nodes time out and compete to become the Leader.
3. **Command Submission:** A client command (e.g., `SET x 42`) is submitted to the Leader.
4. **Replication:** The Leader replicates the command to all Followers.
5. **Persistence:** Each node saves its state to a `.json` file.
6. **Log Inspection:** The final logs of all nodes are printed to verify consistency.

---

## 💾 Persistence Format

The state is saved in the following JSON format for each node:

```json
{
    "current_term": 1,
    "voted_for": 1,
    "log": [
        {"term": 1, "command": "SET x 42"}
    ]
}

```

---

## 📚 References

* [The Raft Paper (In Search of an Understandable Consensus Algorithm)](https://raft.github.io/raft.pdf)
* [Raft.github.io](https://raft.github.io/) - Visualizations and resources.

---

## 📄 License

Distributed under the MIT License. See `LICENSE` for more information.
