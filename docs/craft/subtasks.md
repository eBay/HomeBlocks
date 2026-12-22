# CRAFT Implementation Sub-tasks

Epic: [SDSTOR-22382](https://jirap.corp.ebay.com/browse/SDSTOR-22382) — CRAFT Server-Side (HB + CraftConnector)

> **Canonical design:** the [**CRAFT Design**](https://github.com/eBay/HomeBlocks/wiki/CRAFT-Design)
> wiki page is the source of truth for the model; this file is the work breakdown.

Two components:
- **Component A**: HomeBlocks CRAFT API (`CraftReplDev` + supporting internals)
- **Component B**: `CraftConnector` (RPC frontend, analogous to `ScstConnector`)

---

## Dependency graph

```
S1 (CraftReplDev foundation)
├── S2 (Write path)
│   └── S3 (Commit + Read path)
├── S4 (Truncate)
├── S6 (Peer data exchange APIs)
│   └── S5 (RAFT state machine entries)
│       └── S7 (Login orchestration)  ← also needs S2, S4
└── S8 (CRAFT volume lifecycle)

S9  (CraftConnector)  ← skeleton early, full handlers need S2/S3/S7
S10 (Reconfiguration / membership change)  ← needs S5, S6, S8
```

Parallel tracks after S1 completes: S2+S3, S4, S6+S5+S7, S8, S9-skeleton.

---

## S1 — CraftReplDev Foundation
**Jira:** [SDSTOR-22383](https://jirap.corp.ebay.com/browse/SDSTOR-22383)
**Blocks:** everything

As an I/O engineer, I want a `CraftReplDev` class in HomeBlocks that wraps HomeStore's
journal/index and participates in RAFT only for `SyncRSCommitLSN` and `InternalLogin`
entries, so that CRAFT-mode volumes store write data directly in the journal rather than
through RAFT log entries.

**Acceptance criteria:**
- `CraftReplDev` exists as a class parallel to (and eventually replacing) `ReplDisk` usage
- Maintains per-partition in-memory state: `commit_lsn`, `last_append_lsn`, `client_token`, `term`
- Provides journal-slot append / read / truncate primitives consumed by all other CRAFT stories
- RAFT group initialized with real member list (not solo); participates in leader election
- RAFT participation limited to: leader election + `SyncRSCommitLSN` entries + `InternalLogin` entries
- Unit-testable with a mock HomeStore journal backend
- All volumes use `CraftReplDev`; the existing solo `ReplDev` is removed

**Key files to create/modify:**
- `src/lib/craft/craft_repl_dev.hpp` / `.cpp` (new)
- `src/lib/homeblks_impl.cpp` — wire up `CraftReplDev` on volume create when craft mode active
- `src/include/homeblks/home_blocks.hpp` — `volume_info` gains `replication_mode` field
- `src/tests/craft/` — mock backend + unit tests

---

## S2 — Write Path
**Blocks:** S3, S7

As an I/O engineer, I want `CraftReplDev::write()` to append client-assigned LSN writes to
the HomeStore data journal (zero-copy, out-of-order tolerant), so that replicas can
independently journal writes broadcast by the client.

**Acceptance criteria:**
- `write(term, lsn, lba, len, data)`: allocate blks up front, write the payload **once** via the data service (zero-copy), then journal the reference record `{term, lsn, lba, len, blkid}` at the `lsn` slot; ACK on journal-append completion (homestore's `HS_DATA_LINKED` pattern; the journal entry is header + key + serialized blkids only, payload never enters the journal). The ACK **returns the achieved `{commit_lsn, last_append_lsn}`** — every CRAFT IO response piggybacks the watermarks (the wire's `write_rsp`)
- **Empty-verdict tombstone:** a slot verdicted `Empty` (S5) is a permanent no-op hole; `write()` REJECTS a late arrival into it (reconciliation: Empty beats data), so a write a resolution round voided fails deterministically on its own ack path
- Truncate (S4) and Empty-discard free the referenced blks; a crash between the data write and the journal append leaves only uncommitted blks, which homestore recovery reclaims
- Rejects with `ETERM` if `term != state.term`
- Updates `last_append_lsn = max(last_append_lsn, lsn)`
- Handles out-of-order LSN arrival without blocking (gaps tracked as Missing); backed by the HomeStore logstore in **out-of-order mode** (`write_async(seq_num)`), not the append-only mode RAFT uses
- Zero-copy: `data` buffer is not copied during the append path
- **Thin (zero) write:** an **empty `data` buffer** is the signal (there is no `all_zeros` parameter, see [api.md](api.md)): a WRITE_ZEROES / discard-to-zero write skips allocation and the data-service write and journals a metadata-only slot `{term, lsn, lba, len, all_zeros}`. Both forms take a dLSN and merge by highest-per-LBA. The client sends an empty buffer after a client-side zero scan; the server does **not** re-scan a data write
- Does NOT apply data to the LBA index (that is `commit`'s job; a zero write applies as an index delete / range unmap)
- Unit tests cover: in-order writes, out-of-order writes, term rejection, a zero (`all_zeros`) write allocates no blocks and merges over/under a data write by dLSN

---

## S3 — Commit and Read Path
**Blocked by:** S2
**Blocks:** S7, S9 (full)

As an I/O engineer, I want `CraftReplDev::commit()`, `keep_alive()`, and `read()` so that
clients can make writes readable and serve reads without the read path ever fetching from a
peer. See the CRAFT Design wiki page for the model.

**Acceptance criteria:**
- `commit(term, lsn)`: advances the contiguous commit watermark `commit_lsn` (≡ Synced) by applying present entries **strictly in dLSN order** (skipping Empty slots) and reclaiming superseded blocks (a data entry applies as an index insert; a zero `all_zeros` entry as an index delete / range unmap); **returns the achieved `{commit_lsn, last_append_lsn}`** (best-effort: `commit_lsn` stalls just below the first Missing hole, not an error; only apply + reclaim pause, never reads). The index is never written out of order, so no per-entry version checks are needed and the index at any CP is an exact prefix.
- `keep_alive(commit_lsn, all_committed_lsn)`: same as commit + resets the client-timeout watchdog timer; **returns `{commit_lsn, last_append_lsn}`** (feeds the reconfig promotion gate). `all_committed_lsn` (set-wide min, client-computed) lets the replica reclaim journal below `min(all_committed_lsn, checkpointed apply frontier)`.
- `read(term, readLSN, lba, len, dest)`: returns the latest version ≤ `readLSN` (horizon `H`) for the range, from the index if applied or from the **journal-tail overlay** if only Appended (overlay read; **no index write on the read path**). Fills the caller-owned `dest` in place and returns `craft::read_result` — the sparse layout **plus the piggybacked `{commit_lsn, last_append_lsn}`**. No peer fetch on the read path.
- **Thin reads (sparse + holes):** the result is data extents interleaved with **holes** for sub-ranges with no data (never written, a committed `all_zeros` write, or an all-zero region collapsed by a read-time scan); a hole is a marker, never a materialized zero buffer, and is **not** `Missing`. The read-time scan is the only zero-scan on the server (the write path never re-scans).
- **Server-side horizon clamp:** the replica serves only versions ≤ `readLSN`; a sub-quorum tail write above it (held in the overlay) is never returned. Unit test: with a locally-held write at LSN X, a read at `readLSN < X` returns the ≤`readLSN` version, not the held one.
- **Journal-tail overlay:** in-memory map (LBA → highest-dLSN unapplied entry) over `(commit_lsn, last_append]`; consulted by reads, updated on append/apply/truncate.
- **Recovery-aware:** on restart, rebuild the overlay (appended-above-`commit_lsn` set) from the FUA-durable journal (never reclaimed above the checkpointed frontier), so every appended entry is readable again after a crash.
- Read eligibility is enforced by the client (LBA-overlap against its per-replica Missing map, plus `Synced ≥ L`); a lagging member is never sent a read it cannot serve.
- All three reject with `ETERM` if `term != state.term`
- Watchdog timer: if no `keep_alive` or `write` arrives within configurable timeout, trigger `SyncRSCommitLSN` (see S5)
- Unit tests cover: commit-then-read, overlay read of an appended entry above a hole, in-order apply after the hole fills (same stable state as a no-hole run), overlay rebuild on restart, LBA-overlap routing (client picks an eligible replica), watchdog fire, a zero write reads back as a hole, a data write of all-zero bytes also reads back as a hole (read-time scan)

---

## S4 — Truncate Path
**Blocked by:** S1
**Blocks:** S7

As an I/O engineer, I want `CraftReplDev::truncate(lsn)` to drop journal entries above the
given LSN, so that replicas can clean up stale writes from a previous term when a new login
starts.

**Acceptance criteria:**
- `truncate(lsn)` drops every slot with dLSN > `lsn` from the replica's state and frees its blocks. It is
  logical: HomeStore's log-store rollback assumes in-order appends, so the journal records stay, unread,
  until a write to the same dLSN replaces one; recovery skips them by term (S8)
- Updates `last_append_lsn = min(last_append_lsn, lsn)`
- Clears any Missing-set and `Empty` entries above `lsn`, and prunes the journal-tail overlay above it
- Does not affect entries ≤ `lsn`; fails (`invalid_argument`, nothing changed) if `lsn` is below a slot
  already indexed
- Safe to call concurrently with in-flight reads at committed LSNs ≤ `lsn`
- Unit tests cover: truncate with committed entries below, truncate with missing entries, idempotency

---

## S5 — RAFT State Machine Entries (SyncRSCommitLSN + InternalLogin)
**Blocked by:** S1, S6
**Blocks:** S7

As an I/O engineer, I want `SyncRSCommitLSN` and `InternalLogin` RAFT log entry types
implemented in `CraftReplDev`, so that replicas can converge on a consistent LSN watermark
and enforce single-writer exclusivity without data flowing through the RAFT log.

**Acceptance criteria:**

**SyncRSCommitLSN:**
- RAFT entry carries `{version, rs_commit_lsn, client_token, term, empty_slots[]}`, `term` being the session it was proposed in (S7). One that commits behind an `InternalLogin` with a newer term is rejected at commit, in log order: its session was replaced, and the new session starts at that login's `rs_commit_lsn`, so it mustn't settle slots past it. Its proposer gets `STALE_TERM`
- **Leader pre-resolution:** before proposing `N`, the leader resolves every unresolved slot ≤ `N`: fetch it from any holder, or record an `Empty` verdict on quorum-lacks evidence (leader counts itself; non-responders never count); it must not propose past an unresolved slot
- On apply: `client_token` is carried on the entry but NOT checked against local state -- `SyncRSCommitLSN` applies before the `InternalLogin` that would establish it, so an equality-fence here would make login itself unreachable; ordering plus the term fence on subsequent IO provide exclusivity instead. Mark `empty_slots` Empty, **discarding any local data held there** (reconciliation); if behind, `fetch_data()` the remaining missing slots from peers, leaving missing any a login this replica has committed dropped (written before that login, above its `rs_commit_lsn`: [rpcs.md](rpcs.md) #8) and journaling each fill at its original term; then advance `commit_lsn` to the contiguous prefix bounded by `rs_commit_lsn` (skipping `Empty` slots, never past an unresolved `Missing` one), applying each slot it steps over to the LBA index the way `commit()` does: `commit_lsn` means "indexed up to here" whichever path moves it, and only one advance runs at a time. A Sync whose watermark is already indexed doesn't wait for a running advance; an advance that stops at a slot it can't read back or index records the slot and the error, which a login failing on it names. **Apply never truncates** and replicas **never declare Empty unilaterally**
- Peer catch-up (`CraftPeerFetcher::fetch_data`) is **timeout-bounded**: every call passes `peer_fetch_timeout_ms` (`home_blks_config.fbs`, default 5000ms); a peer that misses the deadline is treated as a hard failure, same as any other fetch failure (best-effort — unresolved LSNs stay missing and `commit_lsn` stalls just below the first one). The interface only carries the deadline; enforcing it against a real wire call is S9's (the transport's)
- `append(sync_to, client_token)` proposes this entry via RAFT
- Triggers: periodic every N LSNs (configurable via `home_blks_config.fbs`, default 128), watchdog, login, **client-requested (after a failed sub-quorum write)** — the client's `Resolve` RPC lands on `CraftReplDev::request_resolution(term, upto)`, which runs this same leader pre-resolution and returns the Empty verdicts ≤ `upto` (`craft::resolution_result`). The client broadcasts it to every member (it cannot know the leader mid-session); a follower returns `NOT_LEADER`

**InternalLogin:**
- RAFT entry carries `{version, client_token, term, rs_commit_lsn}` (`rs_commit_lsn` added by S7)
- On apply, if `term` is newer than `state.term`: `state.client_token = client_token`, `state.term = term`; S7 has the replica fence prior-session writes and reads and truncate its slots above `rs_commit_lsn` when the entry commits, then drain the writes still in flight, free the dropped slots' blocks and re-publish any older write the truncation uncovered before it adopts the term (S7 step 5). An entry whose `term` isn't newer (a replay, or a login that lost its term to an earlier one) is ignored outright, and its proposer gets `STALE_TERM`. A newer entry whose `rs_commit_lsn` is below the watermark of a `SyncRSCommitLSN` or an `InternalLogin` committed ahead of it (another leader's, after a leadership change mid-login) is rejected at commit, in log order, without fencing the old session; its proposer gets `NO_QUORUM`
- All subsequent IO with a different `term` is rejected
- Proposed immediately after `SyncRSCommitLSN` commits during login

**Unit tests:** mock RAFT; verify apply callbacks for both entry types; verify fetch_data is
called when behind; verify term enforcement after InternalLogin.

---

## S6 — Peer Data Exchange APIs
**Blocked by:** S1
**Blocks:** S5

As an I/O engineer, I want `get_rs_commit_lsn()` / `get_lsns()` and `fetch_data()` on
`CraftReplDev`, so that the leader can poll peers during login/sync and lagging replicas can
pull missing journal data during `SyncRSCommitLSN` apply.

**Acceptance criteria:**
- `get_lsns(vol_id)` returns `{commit_lsn, last_append_lsn}` for the local partition; `get_rs_commit_lsn(term, is_login)` returns `{term, commit_lsn, last_append_lsn}`. The request's `term` is the current session term to fence (`is_login=true` quiesces writes with term ≤ it first); the reply's `term` is the replica's own session term, counting an `InternalLogin` it has committed but not yet applied
- `fetch_data(lsns)` reads raw journal data for the requested LSNs and returns it (without applying to state machine)
- These are called server-to-server via `CraftConnector` (see S9); stub the transport for unit tests
- `fetch_data` returns four-way per slot: present+data, **present+zero** (`all_zeros=true`, no data, applied as a range unmap), **omitted** (not-present-here), or `is_empty=true` — the last **only** for a slot the peer has *positively* marked Empty (via a prior verdict), never for one it merely lacks
- The `Empty` **verdict is leader-only** (S5 pre-resolution); `fetch_data` responders report state, they never decide
- Unit tests cover: normal fetch, fetch across commit boundary, fetch of Empty slot

---

## S7 — Login Orchestration (Leader-side)
**Blocked by:** S2, S4, S5, S6
**Blocks:** S9 (full)

As an I/O engineer, I want `CraftReplDev::login()` to orchestrate the full login sequence on
the RAFT leader, so that a new client attachment establishes a consistent starting LSN and
term across the replica set.

**Acceptance criteria:**
- Implements the leader-side login sequence. The leader holds the single-flight lock on `SyncRSCommitLSN` rounds from step 1 through step 5, waiting out a round already running, so no periodic, watchdog or Resolve round can commit a watermark past `rs_commit_lsn` in between:
  1. Broadcast `GetRSCommitLSN(T, is_login=true)` to all peers, with T the current session term; each **quiesces prior-session writes** before replying (fencing barrier): old-term writes get `STALE_TERM`, including one already in flight when the poll arrives (its slot stays journaled, but the write is not acked); collect each responder's `{term, commit_lsn, last_append_lsn}`, and abort with `STALE_TERM` if any responder's term is already past T; the leader quiesces its own prior-session writes the same way before recording its own
  2. Compute `rs_commit_lsn` = max `last_append_lsn` over the leader and every member that replied before the poll timeout (not just the first quorum to reply), counting each member once; if the leader plus responders are not a majority, fail with `NO_QUORUM` (forced; no `commit_lsn` variant, see the watermark deep-dive in the wiki)
  3. Pre-resolve every unresolved slot ≤ `rs_commit_lsn`, including holes below the leader's own `last_append_lsn`: fetch each from any peer holding it, or record an `Empty` verdict when a quorum (leader included) lacks it, counting only members the poll quiesced: one it didn't could still ack an old-session write to the slot after reporting it lacks it. A peer whose copy is one an earlier login dropped (it missed that login) counts as lacking the slot ([rpcs.md](rpcs.md) #8), so a slot only such stale tails hold resolves `Empty`, and an `rs_commit_lsn` they inflated is harmless; a fill keeps the slot's original term. If any slot stays unresolved, the login fails (`NO_QUORUM`) before anything is proposed and the client retries
  4. Propose `SyncRSCommitLSN(rs_commit_lsn, client_token, term, empty_slots)` via RAFT, carrying step 3's `Empty` verdicts and the session `term` the login replaces; wait for it to apply on the leader, which brings the leader's `commit_lsn` to `rs_commit_lsn`. The entry is proposed even if `rs_commit_lsn` is already covered; if the leader isn't exactly at `rs_commit_lsn` afterwards (an earlier round's timed-out Sync committing late), the login fails (`NO_QUORUM`) and the client retries
  5. Propose `InternalLogin(client_token, term+1, rs_commit_lsn)` via RAFT; wait for it to apply on the leader. Each replica drops its slots above `rs_commit_lsn` when the entry commits, in log order, so a later `SyncRSCommitLSN` committing before the entry applies installs on top of the truncated tail (no truncate RPC; a replica that missed the login truncates when the entry commits there later). The commit also fences prior-session writes the way the login poll does, and prior-session reads (the truncation may drop an LBA's newest version until the apply re-publishes the older one); a write already in flight lands unacked, dropped above `rs_commit_lsn` and kept at or below it. On apply the replica waits for those writes, frees the dropped slots' blocks, then adopts the new term. Until a replica has applied the entry, it rejects IO and HELO at the new term, so no new-session write can land before its truncation
  6. Return `{members, dLSN=rs_commit_lsn, term=term+1}` plus the volume geometry `{lba_size, capacity, max_tx}`
- **Quiesce release:** if the login aborts (cannot reach quorum) the leader signals release, and replicas also time out the quiesce independently as a backstop, so a failed login cannot wedge the current owner. The leader aborts the login once it passes a deadline shorter than the quiesce timeout
- Returns `ENOTLEADER` if called on a follower
- Login is serialized (only one in-flight login per partition at a time)
- Integration test: 3-node mock cluster; login with divergent replica state; verify the leader is at `commit_lsn == rs_commit_lsn` when login returns, and every member converges to it afterwards (including one that missed the login, once healed)

**Status:** steps 1–6 are assembled in `CraftReplDev::login()` (PR 9, SDSTOR-22893), with the integration test in
`test_craft_login_cluster.cpp`. T in step 1 is the latest committed `InternalLogin`'s term, which the leader waits to
apply before polling, rather than its applied session term. PR 10 (SDSTOR-22910) replaced the quiesce release and
its replica-side timeout with §4.6's committed outcome: a failed login proposes `LoginAborted`, a new leader aborts a
login another leader left unfinished, and the fence (persisted, with `aborted_upto`) lifts only through that or the
login's `InternalLogin`. It also added the login deadline (`craft_login_timeout_ms`), one login at a time on a leader
(busy), and a drain that waits for the replaced session's writes only. Across leaders, RAFT orders the outcomes. A
follower keeps the `term = 0` redirect (the `NOT_LEADER` error of C1 was dropped). Not done: the unfenced pre-sync
phase of [resync.md](resync.md) §4.6 (in #198), a follow-up.

---

## S8 — CRAFT Volume Lifecycle
**Blocked by:** S1

As an I/O engineer, I want HomeBlocks to create and recover CRAFT-mode volumes with a
multi-member `CraftReplDev` RAFT group, so that volumes can be provisioned and survive
restarts without losing LSN state.

**Acceptance criteria:**
- The existing solo `ReplDev` creation path in `homeblks_impl.cpp` is replaced with `CraftReplDev` for all volumes
- On `create_volume` with `craft` mode: create a multi-member RAFT group with the provided member endpoints
- `vol_sb_t` persists `commit_lsn` and `last_append_lsn` (or they are recoverable from the journal on restart)
- On `HomeBlocksImpl` restart: `CraftReplDev` recovers `{commit_lsn, last_append_lsn, term}` from the journal/superblock
- Recovery skips the journal records a login's logical truncation or an `Empty` verdict left behind (S5, S7, [rpcs.md](rpcs.md) #10). A kept record and a dropped one can carry the same term, so it needs the `(term, rs_commit_lsn)` of every login that took effect: a record written at term s is dead if the first login after s has `rs_commit_lsn` below it. A record whose slot a committed `SyncRSCommitLSN` voted `Empty` is dead too: it stays, but its blocks were freed when the slot was voided. Persist that history, the logins and the committed `Empty` verdicts, outside the RAFT log (the InternalLogin and `SyncRSCommitLSN` entries are its only durable copy, and RAFT-log compaction would drop them), and never re-commit a dead record's blocks on replay: they were freed and may have been reused. S7 already keeps both in memory: each login's `(term, rs_commit_lsn)` is recorded when its `InternalLogin` commits, unless it's rejected or isn't newer (it also rejects stale fetched slots, [rpcs.md](rpcs.md) #8), and the `Empty` verdicts are never pruned. Restore them on restart, or a replica that restarts can't tell a dropped slot from a live one
- Journal reclaim: truncate the data journal below `min(checkpointed apply frontier, all_committed_lsn)` (see the wiki's journal-backing note); past `craft_journal_retention_slots` slots below the tail, the floor stops waiting for `all_committed_lsn` (the retention cap, [resync.md](resync.md) §4.8 (in #198))
- RAFT-log compaction tied to the reclaim floor: once the cap reclaimed past `all_committed_lsn`, the leader compacts its log (`trigger_snapshot_creation`) past each member without the first `SyncRSCommitLSN` at or above the reclaimed slots, so that member is RAFT-log-behind and nuraft's snapshot machinery (S10 callbacks) catches it up — returning voters as well as joiners. A member that has that Sync but not the slots is C2: prevented rather than repaired (pins held until the leader releases them; the cap to be bounded by a replicated compaction point first, see [api.md](api.md), Limitations), a follow-up
- Member add/remove stubs (the full reconfiguration path is S10)
- Existing volume creation/removal lifecycle tests pass with CRAFT mode

---

## S9 — CraftConnector
**Blocked by (skeleton):** nothing  
**Blocked by (full handlers):** S2, S3, S7

As an I/O engineer, I want a `CraftConnector` class (analogous to `ScstConnector`) that
terminates the CRAFT client wire (the packed-binary protocol in `craft_client`'s `docs/wire.md`, see
[rpcs.md](rpcs.md)) and translates each RPC 1-to-1 to a `CraftReplDev` API call, so that
the RPC layer and storage layer have a clean boundary with no storage logic in the connector.

**Acceptance criteria:**
- `CraftConnector` class exists; transport is pluggable (CRAFT-1 spike determines final choice)
- Client-facing handlers: `Login` (routes by the request's `volume_id`), `Helo`, `Write`, `Read`, `KeepAlive`,
  `Resolve`, `Logout` (there is no `Commit` verb: the watermark rides on `client_hdr.commit_lsn`, see
  [rpcs.md](rpcs.md))
- Per-connection session binding (CRAFT-on-HomeBlocks wiki, "Topology and session"): one connection runs `Login`,
  and every other connection sends `Helo {volume_id, client_token, term}` to bind to the session. The connector
  checks the term and token against `CraftReplDev`'s current session, binds the term to the connection, and stamps
  that term into `client_hdr.term` on every op from it; `CraftReplDev` checks it per op
- Server-to-server handlers: `GetRSCommitLSN`, `FetchData` (used during login and resync)
- Each handler translates wire types ↔ `CraftReplDev` types with no storage logic
- Leader redirect: if a `Login` arrives at a follower, reply with a successful response carrying `term == 0`
  and `leader_hint` set to the leader's id (a sentinel, not a `NOT_LEADER` error; see rpcs.md's Login)
- Term mismatch: return `ETERM` to client
- Blocked on CRAFT-1 for the real transport; initial version uses direct function-call stubs
- Integration test: end-to-end Login + Write + Read + Commit through the connector

---

## S10 — Reconfiguration (Membership Change)
**Blocked by:** S5, S6, S8

As an I/O engineer, I want CRAFT to add / replace / remove a replica-set member by leaning on
HomeStore's `replace_member` machinery, so that the replica set can self-heal and rebalance
without losing durability or read-safety. See the CRAFT Design wiki page for the design.

**Acceptance criteria:**
- Single-member-at-a-time changes; drive HomeStore `replace_member` (learner phase via `flip_learner_flag`); the listener implements `on_start_replace_member` / `on_complete_replace_member` / `on_clean_replace_member_task` / `on_remove_member`.
- Snapshot callbacks (`create_snapshot` / `read_snapshot_obj` / `write_snapshot_obj` / `apply_snapshot`) ship CRAFT's committed index + blocks, sourced from a HomeStore CP boundary (`cp_mgr().trigger_cp_flush`), modeled on homeobject's `ReplicationStateMachine`.
- The snapshot also carries the login history (each login's `(term, rs_commit_lsn)`) and the committed `Empty` verdicts, which the RAFT entries it replaces held: without them the installing replica can't reject a stale fetched slot ([rpcs.md](rpcs.md) #8) or tell a dead journal record from a live one (S8).
- Catch-up is pull-based: backlog via the snapshot path, tail via `SyncRSCommitLSN` -> `FetchData`.
- Promotion (learner -> voter) gated by CRAFT's `commit_lsn ≥ startLSN` (carried in the keep_alive response), interposed on `complete_replace_member`.
- No removal fence: the live tail across removal is covered by broadcast + at-least-one-surviving-holder + server-side resync; tail loss requires a dual failure (see the wiki's Reconfiguration live-tail note).
- Detached recovery: a committed logout / lease record lets the RAFT leader self-elect to drive resync while no client is attached; it yields on the next committed `InternalLogin`.
  **Status:** done (Case 9, `CraftReplDev::check_lease()`), with `craft_lease_timeout_ms` (5 minutes by default; 0
  turns it off): the leader logs a session out once the client has been quiet for the lease there and at every member
  that answers its poll, and the stand-in is a login with `client_token` 0 that heals members whose catch-up stopped.
  See [api.md](api.md), "Detached operation".
- Term-bump / re-login on `HS_CTRL_COMPLETE_REPLACE` so an attached client refreshes its member set.
- Integration test (in-process, multiple `HomeBlkDisk` instances): replace a member, verify catch-up + promotion, no data loss, reads stay safe.

---

## Out of scope for this epic

- API/proto definition and RPC schema → **SDSTOR-22297**
- RPC transport/framing selection → **CRAFT-1 spike**
- Client-side quorum logic, partition management → client-side epic
- CSI / ublk-nublox changes → client-side epic
