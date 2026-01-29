import time
from node import Node

def main():
    node_ids = [1, 2, 3]
    nodes = {}

    # ساخت نودها بدون cluster
    for nid in node_ids:
        nodes[nid] = None

    # حالا cluster رو تزریق می‌کنیم
    for nid in node_ids:
        peers = [pid for pid in node_ids if pid != nid]
        nodes[nid] = Node(nid, peers, nodes)

    # استارت همه نودها
    for node in nodes.values():
        node.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping nodes...")
        for node in nodes.values():
            node.stop()

if __name__ == "__main__":
    main()
