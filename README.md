# Raft

Raft consensus algorithm in Rust. In-process cluster using tokio channels as the transport layer — no real networking.

## Run

```
cargo run
```

Spins up a 5-node cluster, elects a leader, proposes `Put(hello = world)`, and prints the state of every node after replication.

## Test

```
cargo test
```

---

## Implementation

### Architecture

Each node runs as an independent tokio task (actor model). All cross-node communication is through channels — `mpsc` for inbound RPCs, `oneshot` for replies. No `Arc<Mutex<...>>` anywhere in the Raft logic.

```
src/
  types.rs         — LogEntry, NodeRole, PersistentState, VolatileState, helpers
  rpc.rs           — RequestVote/AppendEntries types + Network (channel handles)
  storage.rs       — persist() stub (in-memory; swap for disk fsync in production)
  state_machine.rs — KV store (Put/Delete) that applies committed log entries
  node.rs          — RaftNode struct + select! event loop
  election.rs      — start_election, handle_request_vote, maybe_step_down
  replication.rs   — send_heartbeats, handle_append_entries, advance_commit_index
```

### Log

1-based indexing. Index 0 is always a sentinel entry (`term=0`) so `prev_log_index=0` is always valid without special-casing an empty log.

---

## Flows

### 1. Startup

Every node starts as a `Follower` with `current_term=0`. Each node enters the main `select!` event loop racing three branches:

- **Election timeout** — fires after a random 150–300ms if no heartbeat arrives. Triggers a new election.
- **Heartbeat tick** — fires every 50ms, but only acts if the node is a `Leader`.
- **Inbound message** — an RPC or client proposal received on the node's `mpsc` channel.

The election timeout is a pinned `tokio::time::Sleep` future. It is reset (not recreated) on every valid `AppendEntries` received or at the start of a new election round.

---

### 2. Leader Election

```
Follower election timeout fires
  → increment current_term
  → set role = Candidate
  → voted_for = self
  → persist state

Fan out RequestVote to all peers concurrently (JoinSet)
  each peer receives: { term, candidate_id, last_log_index, last_log_term }

For each reply:
  if reply.term > current_term  → step down to Follower, abort election
  if reply.vote_granted         → votes++
  if votes >= majority          → become Leader

On receiving RequestVote (follower/candidate side):
  if args.term < current_term   → reject
  if args.term > current_term   → step down, update term
  grant vote iff:
    (voted_for is None OR voted_for == candidate_id)
    AND candidate log is at least as up-to-date as ours:
      args.last_log_term > our last_log_term
      OR (terms equal AND args.last_log_index >= our last_log_index)
  → persist voted_for before replying
  → reset own election timeout on grant
```

When a candidate wins, it initializes `LeaderVolatileState`:
- `next_index[peer]  = last_log_index + 1` for all peers
- `match_index[peer] = 0` for all peers

The heartbeat ticker then immediately begins sending `AppendEntries` every 50ms.

---

### 3. Log Replication

```
Client sends ClientPropose { command } to the leader's channel
  if not Leader → reply Err("not leader")
  append LogEntry { term, index, command } to local log
  persist log
  reply Ok(index) immediately — index is where the entry landed

Leader heartbeat tick (every 50ms):
  for each peer (concurrently via JoinSet):
    ni = next_index[peer]
    build AppendEntriesArgs:
      prev_log_index = ni - 1
      prev_log_term  = log[ni-1].term
      entries        = log[ni..]      (empty if peer is caught up)
      leader_commit  = commit_index
    send to peer's channel, await oneshot reply

On AppendEntries reply (leader side):
  if reply.term > current_term → step down to Follower
  if reply.success:
    match_index[peer] = prev_log_index + len(entries)
    next_index[peer]  = match_index[peer] + 1
    → call advance_commit_index
  if !reply.success (log inconsistency):
    fast backtrack using conflict_term / conflict_index:
      if leader has an entry with conflict_term → next_index = that index + 1
      else                                      → next_index = conflict_index
    (retry on next heartbeat tick)
```

#### advance_commit_index

```
for N from commit_index+1 to last_log_index:
  skip if log[N].term != current_term   ← §5.4.2 safety rule
  count = 1 (self) + peers where match_index[peer] >= N
  if count >= majority:
    commit_index = N

if commit_index advanced → apply_committed_entries
```

Only entries from the **current term** are counted. This prevents a leader from committing entries written by a previous leader that might be overwritten by a future one.

---

### 4. Receiving AppendEntries (Follower Side)

```
if args.term < current_term → reject (stale leader)

reset election timeout         ← valid leader is alive

if args.term > current_term → step down, update term
if role == Candidate        → revert to Follower (leader exists in same term)

consistency check:
  if prev_log_index > our last_log_index:
    reply failure with conflict_index = our last_log_index + 1
  if log[prev_log_index].term != prev_log_term:
    reply failure with conflict_term  = log[prev_log_index].term
                         conflict_index = first index in our log with that term

merge entries (Figure 2 rules 3 & 4):
  for each entry at slot = prev_log_index + 1 + i:
    if slot exists and terms differ → truncate log at slot, append
    if slot does not exist          → append

persist log

if leader_commit > our commit_index:
  commit_index = min(leader_commit, last_log_index)
  apply_committed_entries

reply success
```

---

### 5. Applying Committed Entries

```
while last_applied < commit_index:
  last_applied++
  entry = log[last_applied]
  state_machine.apply(entry.index, entry.command)
```

`apply` deserializes the command (`bincode` → `KvCommand`) and mutates the in-memory KV store. Both leader and followers apply entries identically as `commit_index` advances — the leader via `advance_commit_index`, followers via the `leader_commit` field in each `AppendEntries`.

---

### 6. Stepping Down

`maybe_step_down` is called on the result of every outgoing RPC:

```
if reply.term > current_term:
  current_term = reply.term
  voted_for    = None
  role         = Follower
  leader_state = None
  persist
```

This ensures any node that observes a higher term immediately yields, preventing split-brain across term boundaries.

---

## Observability

Each node exposes a `watch::Receiver<NodeSnapshot>` containing `{ id, role, current_term, commit_index, last_applied }`. It is updated after every state transition. Tests use `wait_for_leader` and `wait_for_applied` helpers that poll this watch channel instead of sleeping fixed durations.

---

## Extending

| What | Where |
|---|---|
| Disk persistence | Replace `storage::persist()` with an actual write + fsync |
| Real networking | Replace `Network` channel senders with TCP/QUIC connections |
| Log compaction (snapshots) | Add `InstallSnapshot` RPC; truncate log prefix after snapshot |
| Membership changes | Implement joint consensus (§6) or single-server changes |
