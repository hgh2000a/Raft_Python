import time
from node import Node
from state import Role


def create_cluster(num_nodes: int):
    cluster = {}
    for i in range(num_nodes):
        cluster[i] = None

    nodes = {}
    for i in range(num_nodes):
        peer_ids = [pid for pid in cluster.keys() if pid != i]
        nodes[i] = Node(node_id=i, peer_ids=peer_ids, cluster=cluster)
        cluster[i] = nodes[i]

    return nodes


def start_cluster(nodes):
    for node in nodes.values():
        node.start()


def find_leader(nodes):
    for _ in range(20):
        for node in nodes.values():
            if node.role == Role.LEADER:
                return node
        time.sleep(0.5)
    return None


if __name__ == "__main__":
    nodes = create_cluster(3)

    start_cluster(nodes)

    time.sleep(5)

    leader = find_leader(nodes)
    if leader:
        print(f"\n[MAIN] Leader found: Node {leader.node_id}\n")
    else:
        print("\n[MAIN] No leader elected\n")
        exit(1)

    command = "SET x 42"
    success = leader.submit_command(command)
    if success:
        print(f"[MAIN] Command '{command}' submitted to leader Node {leader.node_id}")
    else:
        print(f"[MAIN] Command '{command}' rejected by Node {leader.node_id}")

    time.sleep(5)

    for node_id, node in nodes.items():
        print(f"\n[MAIN] Node {node_id} log:")
        for entry in node.log:
            print(f"  {entry}")

    for node in nodes.values():
        node.stop()



