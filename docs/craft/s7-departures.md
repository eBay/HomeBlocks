# S7 (CRAFT login): where the code departs from the design

S7 (SDSTOR-22744) is CRAFT login, logout and the login-time resync. This page lists where the code differs from its
design documents, why, and the work each item needs.

**Code audited:** `dev/v6.x` at 07491c6 (after #227, #228 and #229 merged), plus #230 (logout, SDSTOR-26202).

**Design documents compared against:**
- [`resync.md`](https://github.com/eBay/HomeBlocks/blob/resync/design-doc/docs/craft/resync.md) (#198, open), the
  resync design.
- The "Handoff: S7 CRAFT login (SDSTOR-22744), PRs 8b to 11" Google Doc. It has two parts:
  - **notes for PRs 8b–11**;
  - **a list of craft_client items** (the `cc` list), whose IDs, such as C1, C3 and B2, come from
    `sdstor-22744-inconsistencies.md`.
- The wiki pages [CRAFT-Design](https://github.com/eBay/HomeBlocks/wiki/CRAFT-Design) and
  [CRAFT-on-HomeBlocks](https://github.com/eBay/HomeBlocks/wiki/CRAFT-on-HomeBlocks).
- `docs/craft/{api,rpcs,subtasks,README}.md` in this repository.

**What this PR changes:** nothing in the code. It is for review: to agree what is intentional, what needs a ticket,
and what we missed.

**Production status.** The peer plane isn't wired yet (S9: `set_peer_fetcher` is never called), so in production
`login()`, background rounds and Sync catch-up return `not_supported` or do nothing. Everything below describes the
code as written and tested against mocks.

**Each item gives:**
- **Design:** what a document says.
- **Code:** what the code does instead.
- **Why:** the recorded reason, or "none recorded".
- **Work:** what is needed to converge.
- **Impact:** correctness, liveness, compatibility, or docs only.

## Contents

1. Correctness gaps: need work
2. Intentional departures: the design should change
3. Design not implemented yet
4. Open items from the handover
5. craft_client compatibility
6. Docs that contradict the code
7. Found during S7, in no document

---

## 1. Correctness gaps: need work

### 1.1 Mid-session Empty verdicts still exist

- **Design:** `resync.md` §4.2, §4.4, §4.5 and §3.3:
  - Empty verdicts happen only at login: periodic and watchdog rounds have `may_verdict = false`.
  - "No Empty verdict exists while a session is writing."
  - `request_resolution` stays a stub.
- **Code:**
  - `request_resolution()` is a full round: it calls `append(…, wait_turn=true)`, which calls
    `pre_resolve_slots(sync_to, term)`.
  - `pre_resolve_slots` marks a slot Empty when a quorum lacks it (`quorum_lacks && lsn > settled_floor`).
  - The watchdog and periodic rounds use the same `append()`, so they aren't fill-only (H8) either.
  - `api.md` documents mid-session verdicts as the contract.
- **Why:** none recorded. Comments argue that capping the target at `client_commit_lsn_` makes it safe.
- **Impact:** correctness.
  - A client that still sends RESOLVE (any client from before PR F) brings back the D3/D4 race: a slot voided
    while a write to it is in flight.
  - The verdict epoch that used to guard this was dropped from the design.
- **Work:**
  - Make `request_resolution` return `not_supported`; craft_client's branch has already stopped calling it.
  - Give `append()` a `may_verdict=false` path for background rounds, so they only fill.
  - Rewrite `api.md`'s `request_resolution` section.

### 1.2 A Sync's Empty verdict could make a read return an older value (fixed by #236)

- **Design:** the handover's 8c notes. It was a known production gap, and a reviewer asked for a ticket before #225
  merged.
- **Code, as #225 left it:**
  - The overlay held one version per LBA. `install_sync_rs_commit_lsn()` retired the voided slot's entry, so an
    older write that wasn't indexed yet stopped being readable, and a read returned the index's older value.
  - `test_craft_interleave.cpp` skipped those LBAs ("Ticket: SDSTOR-TBD (to be filed before merge)").
- **Fixed:** #236 keeps every unindexed version of an LBA in the overlay, and a verdict retires only the voided
  slot's, so the read serves the older write. #236 also dropped the truncation's re-publish, which the same change
  made unneeded. #246 makes the interleave test check those LBAs.
- **Work:** none, and no ticket.

### 1.3 Log compaction doesn't follow the journal floor, while snapshot sends are refused

- **Design:** `resync.md` §4.8 ("RAFT log compaction follows the floor") and Case 6.
- **Code:**
  - `CraftGroupListener::create_snapshot` follows nuraft's `snapshot_freq_distance` cadence.
  - `read_snapshot_obj` refuses with -1, and `apply_snapshot` returns false (listener.cpp).
  - A member behind the compaction point stays behind. Per the listener's own "ponytail" comment, it can serve a slot
    that a Sync it missed had voided.
- **Why:** recorded in `listener.cpp` (SDSTOR-26659), but in neither departure list.
- **Impact:** correctness, until the lagging replica is replaced.
- **Work:** SN1–SN4: the snapshot donor and receiver (#219–#221), and making compaction follow the floor.

### 1.4 A login doesn't check that the client owns the volume

- **Design:** CRAFT-Design, "Re-login on completion". The leader "accepts only if that token is the current owner …
  and rejects a superseded token".
- **Code:**
  - `login(client_token)` takes the volume over for any token.
  - `WRONG_TOKEN` is produced nowhere.
  - Jira SDSTOR-22744 says `client_token` is "carried but not checked".
- **Why:** not decided. The handover's 8.2 (a token check on IO) is a question for the design owner.
- **Impact:** single-writer safety. A deposed client can take the volume back, so today it rests on CSI's own fencing.
- **Work:** decide the rule (owner re-login, or a takeover with an explicit flag), then implement it or correct the
  wiki.

### 1.5 Volume removal on group destroy races HomeStore's checkpoint flush

- **Code:**
  - The listener's `on_destroy()` starts the replica's removal, and the removal forces a checkpoint.
  - HomeStore calls `on_destroy()` at the start of `RaftReplDev::permanent_destroy()`, before it frees the group's
    superblock.
  - HomeStore's `cp_flush` writes the superblock of every group still in its map, including one being destroyed.
- **Seen:** an ASan heap-use-after-free in `CraftVolumeTest.AShutdownCheckpointsThePartitionsTogether`, three CI runs
  in a row on #228 (it passed on others).
- **Why:** HomeStore's `cp_flush` doesn't skip a group being destroyed, and `permanent_destroy` doesn't take the
  superblock mutex.
- **Impact:** a use-after-free (memory corruption) when a CRAFT volume is removed.
- **Work:**
  - HomeBlocks: start the removal from `destroy_repl_dev_listener()`, once HomeStore has dropped the group. This is
    on branch `craft-destroy-removal-race`, not pushed yet; it passed ASan 3/3 locally.
  - HomeStore: a ticket to skip destroyed groups in `cp_flush` and take the superblock mutex in `permanent_destroy`.

---

## 2. Intentional departures: the design should change

Each of these is deliberate. Most are recorded in the comment above `CraftReplDev::login()` or in `api.md`. The
work is to update `resync.md` and the wiki.

| # | Design | Code | Why |
|---|---|---|---|
| 2.1 | §4.6 phase 1: rounds without a fence before the fenced poll | The fenced poll runs first, so the leader's catch-up happens inside the fenced window. | Deferred. A follow-up, not ticketed. |
| 2.2 | §4.6 phase 3: the leader repeats the final round before it aborts | Login fails (NO_QUORUM) and aborts. The client retries. | Simpler. The retry re-polls and re-resolves anyway. |
| 2.3 | §4.6 phase 2: a follower drains the writes it admitted before it answers the poll or a fetch | Only the leader drains. A follower's in-flight write is "kept but not acked", and a later Empty verdict voids it. | Equivalent safety through another mechanism. Not recorded. Document the argument. |
| 2.4 | §4.3 step 1: a committed Sync is authoritative | A Sync is rejected at commit if its session was replaced, its login aborted (`login_term ≤ aborted_upto`, Sync payload v2) or its session logged out. | Its verdicts rest on a fence that has lifted. Recorded in code. |
| 2.5 | §4.7: requests and replies carry `session_term` | Each slot carries its journal term, checked against the login history (`erase_login_dropped`). | Equivalent (#224). |
| 2.6 | Handover 10: the deadline destroys the waiting coroutine frame | The deadline completes the wait instead (Canceller, `AsyncMutex::lock(Canceller&)`). | Destroying `drain_writes()`'s frame races a release on another thread. |
| 2.7 | Handover 10 and the wiki: a quiesce timeout releases the fence | No timeout. Only a committed `InternalLogin` or `LoginAborted` lifts it. | A fence that expired on its own could re-admit the old session while the login still commits. The wiki was fixed. |
| 2.8 | Handover "Out of scope": the quiesce is not persisted | The fence and `aborted_upto` are persisted (image v4; v5 adds `logged_out_term`). | `resync.md` I8: a restart must not lift a fence. |
| 2.9 | Handover cc C1: a follower fails login with `NOT_LEADER` | It keeps the `term = 0` redirect (`leader_hint`). | HomeBlocks and craft_client already agree on it. cc 1.2, 3.3, 4.2 and 5.3 are withdrawn by this. |
| 2.10 | Handover 11: logout calls `watchdog_token_.cancel()` | The watchdog's tick and touch return early while logged out; the timer stays armed. | `cancel(wait=true)` from the timer's own reactor could wait on itself. |
| 2.11 | The wiki and `rpcs.md`: logout clears `client_token` and `term` | It clears the token and keeps the term (C3). | Terms only increase. The next login goes above it. |
| 2.12 | The wiki: truncate at login, leader-driven (`truncate(rs)` on the logstore) | Each member truncates logically, at commit, in log order. The journal records stay. | #222: truncating at apply would let a Sync queued behind the login be undone. |
| 2.13 | §4.6: a stale leader can't finish, because its proposals fail once it no longer leads | A login's own `LoginAborted` is forwarded from a follower. | Only that login knows its fence. The gap this leaves is item 3.4. |

## 3. Design not implemented yet

| # | Design | State | Impact |
|---|---|---|---|
| 3.1 | §4.3 and §4.11: follower catch-up as an asynchronous loop per partition (leader first, chunked, backoff, resumes after a restart) | On dev: one `fetch_data` attempt, inline on the serial apply queue. Slots it misses stay missing until the next Sync, and a slow peer stalls the queue (H4). #200 (E1) adds the runner off the queue, with backoff and ranged fetches. Still missing after it: leader first, and resuming after a restart. | Liveness |
| 3.2 | §4.2: a metadata probe, then a targeted fetch from one holder | `fetch_from_quorum` pulls every candidate's payload from every peer. | Cost, and a longer fenced window at login |
| 3.3 | §4.7 peer wire v2: probe, range fetch, `max_bytes`/`next`, `reclaimed_below`, `partition_id`, terms on requests | #200 adds `fetch_range` (`max_bytes`, `next`, `reclaimed_below`) on the callee and in the runner. Probe, `partition_id` and terms on requests are absent, and nothing is on the wire. | Needed for S9 |
| 3.12 | §4.3: catch-up moves a slot's data | Done (E2, #237–#239). A responder serves a data slot's bytes through its own journal record, and the requester checks them against the slot's checksums. See `resync.md` §4.3, "Payload transfer (E2)". #241 closes the crash leak #239 left: the held blocks that no record names are kept in the image. A crash in the middle of a checkpoint can still leak a block. | — |
| 3.4 | §4.7: the poll and the abort carry the leader's RAFT term | The polls and fetches do (#238): a responder refuses a request from a RAFT term below the one it has committed, and a deposed leader's in-flight login poll keeps the term it led at. The forwarded `LoginAborted` still doesn't: it can end a login the new leader just fenced (that login fails and is retried). | Liveness. Recorded. |
| 3.5 | §4.1: a trigger during a round raises the pending target; periodic is every K dLSNs **or T seconds** | `append()` skips with `operation_in_progress`. Periodic is K only. | Liveness, minor |
| 3.6 | §4.8: `journal_floor` in replies, retention cap R, `RetainFrom` pins | Done: the poll reply carries `journal_floor`; `RetainFrom` pins (#221), kept until released, never on a timer (#258, in review); the retention cap (#243), 0 by default until a replicated compaction point bounds it (resync-plan.md step 2). | — |
| 3.7 | §4.9: snapshots SN1–SN4, the C2 re-add as a learner, escalating a reclaimed hole | Snapshots built and on by default (#221, #243, #247); a move compacts the log so its joiner gets one (#255). C2 is prevented rather than re-added (#256, #258), so a reclaimed hole isn't escalated: a member stuck anyway is recovered by a move. `resync.md` §4.9 now says so. | Adopt (done) |
| 3.8 | §4.10: lease expiry proposes `InternalLogout`; the stand-in login (token 0); healing after a logout | Done in #242, as `resync.md` §4.10 now describes: the lease asks the other members before it logs the client out (`client_quiet_ms`, craft_client 0.8.2), then `InternalLogout`, the stand-in, and its Sync proposed again once a lease while a member is behind. Not built: the stand-in raising `all_committed_lsn` (§4.8), so reclaim waits for the next client. | — |
| 3.9 | §4.11: observability (`sync_target`, `rounds_*`, `journal_floor`, …) | Only `craft_snapshot_transfers_refused`. | Operations |
| 3.10 | Case 7: membership changes and the promotion gate | `replace_member` returns `not_supported`; `on_remove_member` only logs. | S10 |
| 3.11 | §4.6: the fence holds back reads and keep_alive as well as writes ("IO is admitted iff …") | The poll's fence (`fence_term_`) is checked by `write()` only. `read()` checks just a committed login's fence. `keep_alive()` checks neither: while fenced it still advances commit, `client_commit_lsn_` and the reclaim floor. | Low. No data loss found (commit stays ≤ that member's `last_append_lsn` ≤ `rs`). Decide which, and fence or document. |

Implemented and matching the design:
- H1, H2, H5, H6, H9;
- `LoginAborted` and the new leader's cleanup;
- I6;
- D5;
- the persisted login history and Empty verdicts (S8, from 8b).

H3 is only partly fixed: verdicts now need a quorum, but aren't limited to login (1.1).

## 4. Open items from the handover

| Item | State | Work |
|---|---|---|
| Jira SDSTOR-22893 / 22744 / epic 22382 | Still say "gLSN" and "current RAFT term". | Update the text: dLSN is `rs_commit_lsn`, the last durable LSN, and the term is the session term. |
| SDSTOR-26850: a lost journal-write completion stalls the apply queue | Open, unassigned. It still applies: `finish_tail_truncation` (an InternalLogin's apply) calls `drain_writes()` with no cancel, so a lost completion stalls past any login deadline. | Add it to `api.md` Limitations. Fix with 26850. |
| SDSTOR-26851: blocking journal reads and index writes on client reactors | Open, unassigned. | — |
| SDSTOR-26852: a commit advance stuck at one slot; yield leadership | Open, unassigned. | — |
| 8b: a slot only stale copies hold stays missing until the next Sync | Documented in `rpcs.md` #8. | With 3.1 |
| 8b: Empty verdicts "never pruned" | `truncate_tail_locked` erases verdicts above the login's watermark. The floor rule at commit should make that a no-op. | Assert it, or make the comments, `api.md` and the handover agree. |
| S10: the snapshot carries the login history and the verdicts | Not implemented. The S10 criteria also miss `fence_term`, `aborted_upto`, `logged_out_term` and `sync_watermark`. A member installed without them could re-admit an aborted term, accept the old client after a logout, or lift a fence. | Add them to S10's acceptance criteria. |

## 5. craft_client compatibility

| Item | State | Work |
|---|---|---|
| The GetRSCommitLSN reply | HomeBlocks needs `{lsns, term, fence_term}`: a peer counts toward a login's quorum only if it's fenced at the login's term. craft_client's reply is a bare `lsn_pair` (`peer.hpp`). The handover's cc 3.1 asks only for `term`. | Extend cc 3.1 to `fence_term`, or no login over craft_client's peer wire ever reaches a quorum. S9 blocker. |
| Busy and timeouts (cc 3.4, 4.1) | `api.md` and `login()`'s comment say "a CRAFT server maps busy to the closest status". In fact craft_client's `to_wire_status` sends `device_or_resource_busy`, `timed_out` and `OFFLINE` all as `internal`, and the client decodes that as `REPLICA_DOWN`. Its login and logout loops then try the other members and fail. Nothing retries. | Add the wire statuses (busy, timed out, offline), and fix the comment and `api.md` wording. |
| Resolve retry (cc 4.4) | Partly stale: `request_resolution` now waits its turn; only background rounds are busy. | Retry on timeouts and transport errors (moot if 1.1 makes Resolve `not_supported`). |
| Slot term and checksums on the wire (cc 3.6, 3.7) | Open. The `has_term` canary in `test_craft_journal_slot_wire.cpp` still holds. | S9 wire change |
| `LoginResult::dLSN` comment (cc 3.5) | `types.hpp:105` still says "starting LSN for new I/O". | Comment fix |
| Logout comment | `client.cpp:452` says InternalLogout "clears client_token/term". The behavior matches HomeBlocks (`NOT_LEADER` → next member; `STALE_TERM` → logged out). | Comment fix (C3) |
| Token check on IO (cc 8.2) | Open. See 1.4. | Decision |

## 6. Docs that contradict the code

| Doc | Says | Code |
|---|---|---|
| `api.md` `get_rs_commit_lsn` | `term` is the current session T; fences writes ≤ T; the reply has no `fence_term` | `term` is the new term N; fences writes < N; the reply carries `fence_term` (`rpcs.md` #7 is right) |
| `api.md` RAFT entries | Sync, InternalLogin only | Also Sync v2's `login_term`, `LoginAborted` (3), `InternalLogout` (8, #230) |
| `api.md` login | "returns a redirect, not a craft_error"; lists `REPLICA_DOWN` | Also `NOT_LEADER` when leadership is lost after the install, and `OFFLINE` when no leader is known. Never `REPLICA_DOWN`. |
| `api.md` `request_resolution` | A mid-session verdict round as the contract | See 1.1 |
| `api.md`, `rpcs.md`, `README` | dLSN is the "starting LSN for new IO" | The last durable LSN; the client starts at dLSN + 1 |
| `README` | The term is "incremented on every login"; the glossary has InternalLogin "on apply" only | Aborted terms are skipped. Truncation happens at commit. `LoginAborted` and `InternalLogout` are missing. |
| `rpcs.md` (~line 416) | "Each replica truncates … when it applies InternalLogin" | At commit (`rpcs.md` #10 is right) |
| `subtasks.md` S7 | Polls with T; "fails before anything is proposed"; `ENOTLEADER`; "replicas time out the quiesce" | Polls with N; proposes `LoginAborted`; the `term = 0` redirect; no quiesce timeout |
| `subtasks.md` S8 | "S7 keeps both in memory … restore them" | Already persisted and restored |
| `login()` comment, `api.md` | "S7 handoff C1" is labelled as if it were `resync.md`'s C1 | `resync.md` C1 is the fence-timeout concern. Relabel it as the handover's C1. |
| `login()` comment | "CraftDurableState v4" | v5 since #230 (still accurate for #228) |
| CRAFT-on-HomeBlocks | The `CraftRaftListener` rows list Sync, InternalLogin, InternalLogout | Also `LoginAborted` |
| CRAFT-Design login diagram | The poll carries the leader's `my_commit`/`my_append`; `InternalLogin(token, T+1)` without `rs`; a follower answers `ENOTLEADER` with an endpoint | The leader counts itself locally; `InternalLogin` carries `rs`, and the term can be above T+1; the `term = 0` redirect carries a member id |

## 7. Found during S7, in no document

- 1.5, the volume removal racing HomeStore's checkpoint flush.
- 1.1, mid-session verdicts. Every departure list missed it.
- 3.11, reads and keep_alive not held back by the login fence.
- 5, `fence_term` missing from craft_client's poll reply.

## Suggested next steps

1. **Decide 1.1 and 1.4** (the design owner, and the S7/S9 owners).
2. **File tickets:**
   - 1.5's HomeStore side;
   - phase 1 pre-sync;
   - poll and abort tied to the RAFT term (3.4);
   - extending cc 3.1 to `fence_term`.
3. **Push 1.5's HomeBlocks fix** as its own PR.
4. **Docs PR:** sections 2 and 6 into `api.md`, `rpcs.md`, `subtasks.md`, `README`, `resync.md` and the wiki.
5. **S10 criteria:** add the state listed in section 4.
