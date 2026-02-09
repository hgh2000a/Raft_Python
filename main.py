import time
from node import Node
from state import Role

# ============================
# ایجاد cluster شبیه‌سازی شده
# ============================
def create_cluster(num_nodes: int):
    cluster = {}
    for i in range(num_nodes):
        cluster[i] = None  # placeholder

    nodes = {}
    for i in range(num_nodes):
        peer_ids = [pid for pid in cluster.keys() if pid != i]
        nodes[i] = Node(node_id=i, peer_ids=peer_ids, cluster=cluster)
        cluster[i] = nodes[i]

    return nodes

# ============================
# شروع cluster
# ============================
def start_cluster(nodes):
    for node in nodes.values():
        node.start()

# ============================
# پیدا کردن leader
# ============================
def find_leader(nodes):
    for _ in range(20):
        for node in nodes.values():
            if node.role == Role.LEADER:
                return node
        time.sleep(0.5)
    return None

# ============================
# سناریو تست
# ============================
if __name__ == "__main__":
    # ساخت cluster با 3 نود
    nodes = create_cluster(3)

    # استارت همه نودها
    start_cluster(nodes)

    # کمی صبر تا انتخابات انجام بشه
    time.sleep(5)

    # پیدا کردن leader
    leader = find_leader(nodes)
    if leader:
        print(f"\n[MAIN] Leader found: Node {leader.node_id}\n")
    else:
        print("\n[MAIN] No leader elected\n")
        exit(1)

    # ارسال دستور به leader
    command = "SET x 42"
    success = leader.submit_command(command)
    if success:
        print(f"[MAIN] Command '{command}' submitted to leader Node {leader.node_id}")
    else:
        print(f"[MAIN] Command '{command}' rejected by Node {leader.node_id}")

    # صبر برای replicate شدن و commit شدن
    time.sleep(5)

    # نمایش لاگ همه نودها
    for node_id, node in nodes.items():
        print(f"\n[MAIN] Node {node_id} log:")
        for entry in node.log:
            print(f"  {entry}")

    # توقف cluster
    for node in nodes.values():
        node.stop()
