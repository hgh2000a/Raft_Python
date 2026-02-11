import json
import os
import threading
from state import Role
from log import LogEntry
from timers import ElectionTimer, RepeatedTimer
from config import HEARTBEAT_INTERVAL
from rpc import (
    RequestVote,
    RequestVoteResponse,
    AppendEntries,
    AppendEntriesResponse
)


class Node:
    """پیاده‌سازی گره (Node) در الگوریتم اجماع Raft.

    این کلاس یک گره کامل در خوشه Raft را پیاده‌سازی می‌کند که شامل:
    - انتخاب رهبر (Leader Election)
    - تکثیر لاگ (Log Replication)
    - مدیریت حالت‌های پایدار و ناپایدار
    - تایمرها و همزمانی

    Attributes
    ----------
    node_id : int
        شناسه یکتای این گره در خوشه.
    peer_ids : list[int]
        لیست شناسه‌های سایر گره‌های خوشه.
    cluster : dict
        دیکشنری نگاشت شناسه گره به شیء گره (برای شبیه‌سازی شبکه).
    current_term : int
        آخرین شماره دوره (term) مشاهده‌شده توسط گره.
    voted_for : Optional[int]
        شناسه گره‌ای که در دوره جاری به آن رأی داده شده است.
    log : list[LogEntry]
        لیست ورودی‌های لاگ (log entries).
    commit_index : int
        اندیس آخرین ورودی لاگ که commit شده است.
    last_applied : int
        اندیس آخرین ورودی لاگ که روی state machine اجرا شده است.
    role : Role
        نقش فعلی گره (Follower, Candidate, یا Leader).
    next_index : dict[int, int]
        (فقط برای رهبر) برای هر فالوور، اندیس بعدی که باید ارسال شود.
    match_index : dict[int, int]
        (فقط برای رهبر) برای هر فالوور، آخرین اندیس تأییدشده.
    election_timer : ElectionTimer
        تایمر انتخابات برای timeout شدن و شروع انتخابات جدید.
    heartbeat_timer : RepeatedTimer
        تایمر تکراری برای ارسال heartbeat (فقط برای رهبر).
    lock : threading.Lock
        قفل برای همزمانی دسترسی به state گره.
    votes_received : int
        تعداد رأی‌های دریافتی در انتخابات جاری.

    Methods
    -------
    start()
        راه‌اندازی گره به عنوان فالوور.
    stop()
        توقف تمیز گره و تایمرهایش.
    become_follower(term: int)
        تبدیل گره به حالت فالوور.
    become_candidate()
        تبدیل گره به حالت کاندیدا و شروع انتخابات.
    become_leader()
        تبدیل گره به حالت رهبر.
    submit_command(command: str) -> bool
        ثبت دستور جدید از سمت کلاینت (فقط توسط رهبر).

    Examples
    --------
    >>> # ایجاد یک خوشه ۳ گره‌ای
    >>> cluster = {}
    >>> nodes = []
    >>>
    >>> for i in range(3):
    ...     node = Node(node_id=i, peer_ids=[j for j in range(3) if j != i], cluster=cluster)
    ...     cluster[i] = node
    ...     nodes.append(node)
    >>>
    >>> # شروع همه گره‌ها
    >>> for node in nodes:
    ...     node.start()
    >>>
    >>> # ارسال یک دستور به رهبر
    >>> leader = next(node for node in nodes if node.role == Role.LEADER)
    >>> leader.submit_command("SET x 42")

    Notes
    -----
    - گره‌ها پس از راه‌اندازی به صورت خودکار شروع به کار می‌کنند.
    - حالت‌های پایدار (current_term, voted_for, log) روی دیسک ذخیره می‌شوند.
    - در صورت crash و restart، state از دیسک بازیابی می‌شود.
    - پیام‌های RPC به صورت شبیه‌سازی شده با فراخوانی مستقیم متدها ارسال می‌شوند.
    """
    def __init__(self, node_id: int, peer_ids: list[int], cluster: dict):
        self.node_id = node_id
        self.peer_ids = peer_ids
        self.cluster = cluster

        # --------------------
        # Persistent state
        # --------------------
        self.current_term = 0
        self.voted_for = None
        self.log: list[LogEntry] = []
        self.load_state()

        # --------------------
        # Volatile state
        # --------------------
        self.commit_index = -1
        self.last_applied = -1

        # --------------------
        # Leader state
        # --------------------
        self.next_index = {}
        self.match_index = {}

        # --------------------
        # Role
        # --------------------
        self.role = Role.FOLLOWER

        # --------------------
        # Timers
        # --------------------
        self.election_timer = ElectionTimer(self.on_election_timeout)
        self.heartbeat_timer = RepeatedTimer(
            HEARTBEAT_INTERVAL, self.send_heartbeat
        )

        # --------------------
        # Concurrency
        # --------------------
        self.lock = threading.Lock()

        # --------------------
        # Election state
        # --------------------
        self.votes_received = 0

        # ============================
        # Persistence Methods
        # ============================

    def get_state_filename(self):
        return f"node_{self.node_id}_state.json"

    def save_state(self):
        data = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [{"term": e.term, "command": e.command} for e in self.log]
        }

        with open(self.get_state_filename(), "w") as f:
            json.dump(data, f, indent=4)

    def load_state(self):
        filename = self.get_state_filename()
        if os.path.exists(filename):
            with open(filename, "r") as f:
                data = json.load(f)

            self.current_term = data.get("current_term", 0)
            self.voted_for = data.get("voted_for", None)

            raw_log = data.get("log", [])
            self.log = [LogEntry(e["term"], e["command"]) for e in raw_log]

            print(
                f"[Node {self.node_id}] State loaded from disk (Term: {self.current_term}, Log Size: {len(self.log)})")
        else:
            print(f"[Node {self.node_id}] No saved state found. Starting fresh.")

    # ======================================================
    # Lifecycle
    # ======================================================

    def start(self):
        print(f"[Node {self.node_id}] Starting as FOLLOWER")
        self.election_timer.start()

    def stop(self):
        self.election_timer.stop()
        self.heartbeat_timer.stop()

    # ======================================================
    # Role transitions
    # ======================================================

    def become_follower(self, term: int):
        self.role = Role.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.save_state()
        self.votes_received = 0
        self.heartbeat_timer.stop()
        self.election_timer.reset()
        print(f"[Node {self.node_id}] Became FOLLOWER (term={term})")

    def become_candidate(self):
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.save_state()
        self.votes_received = 1
        print(f"[Node {self.node_id}] Became CANDIDATE (term={self.current_term})")
        self.election_timer.reset()
        self.send_request_votes()

    def become_leader(self):
        self.role = Role.LEADER
        print(f"[Node {self.node_id}] Became LEADER (term={self.current_term})")
        self.election_timer.stop()
        self.init_leader_state()
        self.heartbeat_timer.start()

    # ======================================================
    # Election
    # ======================================================

    def on_election_timeout(self):
        with self.lock:
            if self.role != Role.LEADER:
                self.become_candidate()

    def send_request_votes(self):
        last_log_index = len(self.log) - 1
        last_log_term = (
            self.log[last_log_index].term if last_log_index >= 0 else 0
        )

        for peer_id in self.peer_ids:
            peer = self.cluster.get(peer_id)
            if peer:
                rv = RequestVote(
                    term=self.current_term,
                    candidate_id=self.node_id,
                    last_log_index=last_log_index,
                    last_log_term=last_log_term
                )
                threading.Thread(
                    target=self._send_request_vote_to_peer,
                    args=(peer, rv),
                    daemon=True
                ).start()

    def _send_request_vote_to_peer(self, peer, rv: RequestVote):
        response = peer.on_request_vote(rv)
        self.on_request_vote_response(response)

    def on_request_vote(self, rv: RequestVote) -> RequestVoteResponse:
        with self.lock:
            if rv.term < self.current_term:
                return RequestVoteResponse(self.current_term, False)

            if rv.term > self.current_term:
                self.become_follower(rv.term)

            if self.voted_for in (None, rv.candidate_id):
                if self.is_candidate_log_up_to_date(rv):
                    self.voted_for = rv.candidate_id
                    self.save_state()
                    self.election_timer.reset()
                    return RequestVoteResponse(self.current_term, True)

            return RequestVoteResponse(self.current_term, False)

    def on_request_vote_response(self, response: RequestVoteResponse):
        with self.lock:
            if response.term > self.current_term:
                self.become_follower(response.term)
                return

            if self.role != Role.CANDIDATE:
                return

            if response.vote_granted:
                self.votes_received += 1
                if self.votes_received > (len(self.peer_ids) + 1) // 2:
                    self.become_leader()

    def is_candidate_log_up_to_date(self, rv: RequestVote) -> bool:
        last_index = len(self.log) - 1
        last_term = self.log[last_index].term if last_index >= 0 else 0

        if rv.last_log_term > last_term:
            return True

        if rv.last_log_term == last_term and rv.last_log_index >= last_index:
            return True

        return False

    # ======================================================
    # Log Replication (AppendEntries)
    # ======================================================

    def send_heartbeat(self):
        if self.role != Role.LEADER:
            return

        for peer_id in self.peer_ids:
            peer = self.cluster.get(peer_id)
            if not peer:
                continue

            next_idx = self.next_index[peer_id]
            prev_log_index = next_idx - 1
            if prev_log_index >= 0 and prev_log_index < len(self.log):
                prev_log_term = self.log[prev_log_index].term
            else:
                prev_log_term = 0
            entries = self.log[next_idx:]

            ae = AppendEntries(
                term=self.current_term,
                leader_id=self.node_id,
                prev_log_index=prev_log_index,
                prev_log_term=prev_log_term,
                entries=entries,
                leader_commit=self.commit_index
            )

            threading.Thread(
                target=self._send_append_entries_to_peer,
                args=(peer, ae, peer_id),
                daemon=True
            ).start()

    def _send_append_entries_to_peer(self, peer, ae: AppendEntries, peer_id: int):
        response = peer.on_append_entries(ae)
        self.on_append_entries_response(peer_id, response)

    def on_append_entries(self, ae: AppendEntries) -> AppendEntriesResponse:
        with self.lock:
            if ae.term < self.current_term:
                return AppendEntriesResponse(self.current_term, False, -1)

            if ae.term > self.current_term or self.role != Role.FOLLOWER:
                self.become_follower(ae.term)

            self.election_timer.reset()

            if ae.prev_log_index >= 0:
                if ae.prev_log_index >= len(self.log):
                    return AppendEntriesResponse(self.current_term, False, -1)
                if self.log[ae.prev_log_index].term != ae.prev_log_term:
                    return AppendEntriesResponse(self.current_term, False, -1)


            conflict_index = -1
            for i, entry in enumerate(ae.entries):
                log_index = ae.prev_log_index + 1 + i
                if log_index < len(self.log):
                    if self.log[log_index].term != entry.term:
                        conflict_index = i
                        break
                else:
                    conflict_index = i
                    break

            if conflict_index != -1:
                truncate_index = ae.prev_log_index + 1 + conflict_index
                self.log = self.log[:truncate_index]

                for i in range(conflict_index, len(ae.entries)):
                    self.log.append(ae.entries[i])

                self.save_state()

            if ae.leader_commit > self.commit_index:
                self.commit_index = min(ae.leader_commit, len(self.log) - 1)
                self.apply_entries()

            return AppendEntriesResponse(
                self.current_term, True, len(self.log) - 1
            )

    def on_append_entries_response(
        self, peer_id: int, response: AppendEntriesResponse
    ):
        with self.lock:
            if response.term > self.current_term:
                self.become_follower(response.term)
                return

            if self.role != Role.LEADER:
                return

            if response.success:
                self.match_index[peer_id] = response.match_index
                self.next_index[peer_id] = response.match_index + 1
                self.update_commit_index()
            else:
                self.next_index[peer_id] = max(
                    0, self.next_index[peer_id] - 1
                )

    # ======================================================
    # Commit & Apply
    # ======================================================

    def init_leader_state(self):
        last_log_index = len(self.log)
        for peer_id in self.peer_ids:
            self.next_index[peer_id] = last_log_index
            self.match_index[peer_id] = -1

    def update_commit_index(self):
        for i in range(len(self.log) - 1, self.commit_index, -1):
            count = 1
            for peer_id in self.peer_ids:
                if self.match_index.get(peer_id, -1) >= i:
                    count += 1

            if count > (len(self.peer_ids) + 1) // 2:
                if self.log[i].term == self.current_term:
                    self.commit_index = i
                    self.apply_entries()
                    break

    def apply_entries(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            print(f"[Node {self.node_id}] Applied: {entry}")

    # ======================================================
    # Client API
    # ======================================================

    def submit_command(self, command: str):

        with self.lock:
            if self.role != Role.LEADER:
                print(f"[Node {self.node_id}] Reject command (not leader)")
                return False

            entry = LogEntry(self.current_term, command)
            self.log.append(entry)
            self.save_state()
            print(f"[Node {self.node_id}] Appended: {entry}")
            return True
