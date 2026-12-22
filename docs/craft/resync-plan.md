# Finishing resync: status and plan

**Measured against:** `dev/v6.x` at 3b08cf9 (after #256), on 2026-12-22. The design is [resync.md](resync.md).
[s7-departures.md](s7-departures.md) audits S7's code against it; its items are cited below as "dep. 1.1" and so on.

This page lists what each resync case still needs, the order to do it in, and the decisions that need an owner.

## Merged since the previous version (2026-12-11)

- **HomeBlocks:**
  - #252: a stale reclaim floor no longer strands slots catch-up already holds (BH-020).
  - #253: `get_status(id)` reports a volume's data used, RAFT group and CRAFT session.
  - #254: the client-liveness watchdog ticks from HomeBlocks' CRAFT sweep, not a timer per device: a restart no
    longer deadlocks both worker reactors.
  - #255 (6.0.63): step 1 of the previous plan. A move compacts the RAFT log through its newest Sync before it adds
    its member, so the joiner gets a snapshot instead of replaying reclaimed history. block_hammer's five move
    scenarios, which all failed on `reclaimed_below`, pass.
  - #256 (6.0.64): a move's joiner keeps its transfer's pin until the client swaps it in, and reports
    `snapshot_receiving` in its poll reply meanwhile.
- **HomeStore #961 (8.4.3):** `replace_member` counts a peer live only if it answered the leader lately. A move with a
  voter other than `out` down is refused with `QUORUM_NOT_MET`, instead of demoting `out` and leaving the group
  without a live majority. HomeBlocks takes it in #258.
- **craft_client #16:** a read refreshes the members it skipped before it fails.
- **ublkpp #26:** the example disk logs in again on `STALE_TERM` (`--craft_relogin`).

## Status by case

| Case | Built | Left |
|---|---|---|
| 1. A replica misses a write | Done: the client's Missing map and read routing. | — |
| 2. Healing a lagging replica | Done, and wired in production: watchdog and periodic rounds, async catch-up (#200), bytes served from the journal over HomeStore's data RPC (#237–#239, #241), written aligned (#246), no stranding on a stale floor (#252). | Login and background rounds fetch each unresolved slot from every peer (`fetch_from_quorum`): the probe and the one-holder fetch of §4.2 aren't built. |
| 3. A write fails | Resolved at the next login (craft_client #6). | Background rounds still issue Empty verdicts mid-session (decision 1). |
| 4. Login | Done: the fenced poll, the Sync and `InternalLogin` v2, the persisted fence (#227, #228). | No unfenced pre-sync (dep. 2.1). Reads and `keep_alive` aren't held by the poll's fence (dep. 3.11). Any client token takes the volume (dep. 1.4). |
| 5. Login aborted | Done: `LoginAborted` and the new leader's cleanup. | A forwarded `LoginAborted` carries no RAFT term (dep. 3.4; liveness only). |
| 6. Snapshot past retention | Done for a member behind the RAFT log (#247). C2, a member current on RAFT but behind on data, is prevented: #256 merged, #258 in review. | The retention cap stays 0: it needs a replicated compaction point that bounds its reclaim (step 2). |
| 7. New member joins | Done (#251, #255, #256, craft_client #15, block_mgr2 #16): the joiner gets a snapshot and keeps its pin until the client swaps it in. | The follow-ups in step 3. |
| 8. Snapshot interrupted | Done: the receiver resumes from its region cursor and from the same donor, and starts over on a new snapshot (#247, with tests). | A nuraft limitation, documented in #247's test. |
| 9. UBD disappears | Done, on by default: the lease, the stand-in and its healing (#242), the watchdog off the reactors (#254). UBD logs in again after `STALE_TERM` (ublk_nublox #169). | — |

Not built for any case: resync alerts (counters and gauges exist, alerts don't; §4.11, G19), rate limits on catch-up
and snapshot traffic (G11, G13), divergence detection (G3), and defaults measured on a test cluster (G15).

**Done** means all nine cases are on by default in production, each with an end-to-end test; an operator can see lag
and resync progress; and these documents match the code.

## Plan, in order

### 1. Finish C2 (HomeBlocks #258)

A member current on RAFT but missing reclaimed data never gets a snapshot from nuraft. Rather than have the leader
force one, the journals never reclaim past such a member, so a member missing reclaimed data is always behind the log
(resync.md §4.9):

- A member in the client's set holds `all_committed_lsn`, and so the reclaim, itself, down or not.
- A move's joiner holds its transfer's pin until the client swaps it in (#256, merged).
- **#258 (in review):** no timer drops a pin, and the leader adopts a pin none of its rounds holds (a former leader's,
  or one whose release failed). It also takes HomeStore 8.4.3 (#961).
- A member stuck anyway (`craft_catch_up_reclaimed_below` set) is recovered by a partition move.

The earlier plan, a follower asking the leader for a snapshot (HomeStore #958, HomeBlocks #257), is dropped: nuraft
supports it only for a member behind the log start, and the leader exits (`_sys_exit` in
`create_sync_snapshot_req()`) when its last snapshot is older than the follower's log. #257 and HomeStore #958 close
once #258 merges.

### 2. The retention cap (HomeBlocks; design first)

The cap reclaims before a compaction puts the member it passes behind the log, so it would recreate C2. It stays 0
until a replicated compaction point bounds its reclaim: the reclaim may pass a member only once the RAFT log is
compacted past it, on every member. Until then a member down for long holds every other member's journal, which only
costs space. Its size and owner are decision 3.

### 3. Case 7 follow-ups (HomeBlocks, OM)

- **Two joiners at once** can each wait for a swap point the other's settle needs (#251 review, open).
- **A mixed fetch** from a joiner discards the slots it holds when the page also asks for one it lacks: the reply has
  no way to say "lacking" apart from "not held" (#251 review, open). Needs a wire marker or per-slot tallying.
- **No per-volume guard in `replace_member`** against two different moves of one partition at once (#251 review,
  open). block_mgr2 #16 serializes moves per partition, so only another caller hits it.
- **`out` down for the whole move** keeps its replica: OM's inventory in `ListVolumes` has to drive its removal (A6).
- **The single-copy window** between `out`'s removal and `in` catching up is accepted for v1. Closing it needs a
  HomeStore completion veto.

### 4. Decision 1: mid-session Empty verdicts

See "Decisions needed".

### 5. HomeStore asks still open

- `trigger_snapshot_creation()` counted in the drain the reaper's `stop()` waits for.
- The truncation boundary and the compacted index exposed on `ReplDev`.
- **Bugs found meanwhile:**
  - `JournalVirtualDev::remove_journal_chunks()` calls `DeviceManager::remove_chunk_locked()` without
    `m_vdev_mutex`.
  - `cp_flush` writes the superblock of a group being destroyed (dep. 1.5; HomeBlocks works around it).
  - Fixed: `DeviceManager::create_chunk()` keeping the chunk id it took when every device is full (#951, 8.4.1), and
    the `replace_member` quorum check counting a silent peer (#961, 8.4.3).

### 6. Before GA

- The §4.11 metrics on the REST endpoint, with alerts on member lag, time since `commit_lsn` last moved, and the
  journal budget (G19). `get_status(id)` (#253) has the per-volume numbers.
- Rate limits on catch-up and snapshot traffic (G11, G13).
- A divergence check, at least a byte-for-byte verifier in tests (G3).
- The peer plane's authentication, now that it runs over HomeStore's data RPC (G2).
- Defaults measured on a test cluster (G15).
- A model of login, resolution, catch-up and snapshot (C8, G8).
- SDSTOR-26850, SDSTOR-26851 and SDSTOR-26852 (dep. §4).

### 7. Lower priority

- The unfenced pre-sync (§4.6 phase 1, dep. 2.1).
- The RAFT term on a forwarded `LoginAborted` (dep. 3.4).
- The client-token check, once decided (dep. 1.4).
- Reads and `keep_alive` held by the poll's fence, or a note why not (dep. 3.11).
- A trigger during a round raising its target instead of being skipped (§4.1, dep. 3.5).
- Members reporting the client's commit point to the leader (C4).
- The stand-in raising `all_committed_lsn`. Today the floor waits for the next client, which only delays reclaim
  (§4.8).
- `probe_slots` (§4.2, §4.7).

### 8. Docs

- Fold resync.md's §3 (as built in November) and the departures into the design, and merge #198.
- `api.md`, `rpcs.md` and `subtasks.md` where they contradict the code (dep. §6).
- The protocol changes upstreamed to the wiki (open question 6).

**Critical path:** step 1 (#258), with step 3 alongside. Step 2 only gates turning the cap on. Step 6 gates GA.

## Decisions needed

1. **Mid-session Empty verdicts** (dep. 1.1). A background round voids only slots at or below the client's commit
   point that most members lack. The client's commit point passes a slot only once a quorum acked it, or once every
   member refused it or never received it. So the slots voided are those the client already resolved as never
   delivered, which rests on `REPLICA_DOWN` meaning "never delivered" (G5), as craft_client #6 restored. Proposed:
   keep them, state the rule in §4.5, and make `request_resolution` return `not_supported`, since craft_client no
   longer calls it. The alternative is fill-only rounds, as §4.5 says, leaving such slots to the next login.
2. ~~**How HomeStore sends a snapshot to a member current on RAFT**~~ (open question 14). **Decided:** it doesn't; C2
   is prevented instead (step 1).
3. **Rollout:** whether the retention cap is needed at all, its size, and who owns it (open question 7). It needs the
   replicated compaction point first (step 2).
4. **Two joiners at once** (step 3): how two pending joiners of one partition settle.
5. **The client-token rule** (dep. 1.4).
6. **A multi-node test environment** for the system tests.
