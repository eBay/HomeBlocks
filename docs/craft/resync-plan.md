# Finishing resync: status and plan

**Measured against:** `dev/v6.x` at 1179d8c (after #251), on 2026-12-11. The design is [resync.md](resync.md).
[s7-departures.md](s7-departures.md) audits S7's code against it; its items are cited below as "dep. 1.1" and so on.

This page lists what each resync case still needs, the order to do it in, and the decisions that need an owner.

## Merged since the previous version (2026-12-10)

- **HomeBlocks:**
  - #244: CI flakes; requires HomeStore 8.4.1.
  - #246: a fetched slot's bytes are written from an aligned buffer.
  - #247: Case 6 ships. Snapshots and RAFT-log compaction are on by default, with an end-to-end test of a member
    silenced past the cap, Case 8 tests, and the donor named in the snapshot's meta so an interrupted install resumes.
  - #248: a long journal walk no longer nests one resume per slot.
  - #251: Case 7. `replace_member`, the joiner rule (`first_target`), the exposure in the snapshot (meta v3), and the
    rollback of a move whose add fails.
- **craft_client #15 (0.9.1):** the `SWAP_POINT` op. Every login tells each member its dLSN `L` as the swap point.
- **block_mgr2 #16:** `MigrateVolume` calls `replace_member`, one move per partition at a time.
- **UBD re-login:** craft_client 0.9.0, ublkpp 0.44, ublk_nublox #169.

## Status by case

| Case | Built | Left |
|---|---|---|
| 1. A replica misses a write | Done: the client's Missing map and read routing. | — |
| 2. Healing a lagging replica | Done, and wired in production: watchdog and periodic rounds, async catch-up (#200), bytes served from the journal over HomeStore's data RPC (#237–#239, #241), written aligned (#246). | Login and background rounds fetch each unresolved slot from every peer (`fetch_from_quorum`): the probe and the one-holder fetch of §4.2 aren't built. |
| 3. A write fails | Resolved at the next login (craft_client #6). | Background rounds still issue Empty verdicts mid-session (decision 1). |
| 4. Login | Done: the fenced poll, the Sync and `InternalLogin` v2, the persisted fence (#227, #228). | No unfenced pre-sync (dep. 2.1). Reads and `keep_alive` aren't held by the poll's fence (dep. 3.11). Any client token takes the volume (dep. 1.4). |
| 5. Login aborted | Done: `LoginAborted` and the new leader's cleanup. | A forwarded `LoginAborted` carries no RAFT term (dep. 3.4; liveness only). |
| 6. Snapshot past retention | Done for a member behind the RAFT log: snapshots and compaction on by default, with an end-to-end test (#247). | The retention cap stays 0 until C2. Compaction runs only past a member the cap left behind, so it never runs while the cap is 0 (see step 1). |
| 7. New member joins | Built (#251, craft_client #15, block_mgr2 #16): a move runs end to end in HomeBlocks' multi-process tests. | A joiner that replays the RAFT log gets no history the journals reclaimed (step 1). The follow-ups in step 3. |
| 8. Snapshot interrupted | Done: the receiver resumes from its region cursor and from the same donor, and starts over on a new snapshot (#247, with tests). | A nuraft limitation, documented in #247's test. |
| 9. UBD disappears | Done, on by default: the lease, the stand-in and its healing (#242). UBD logs in again after `STALE_TERM` (ublk_nublox #169). | — |

Not built for any case: resync alerts (counters and gauges exist, alerts don't; §4.11, G19), rate limits on catch-up
and snapshot traffic (G11, G13), divergence detection (G3), and defaults measured on a test cluster (G15).

**Done** means all nine cases are on by default in production, each with an end-to-end test; an operator can see lag
and resync progress; and these documents match the code.

## Plan, in order

### 1. A joiner's history (HomeBlocks; the compaction-follows-reclaim fix, in progress)

A member that joins by replaying the RAFT log, the usual path, applies CreateVolume and every Sync, and fetches the
slots the Syncs mark missing. The other members already reclaimed their journals up to `all_committed_lsn`, so every
slot below that is answered `reclaimed_below` and is never filled. The joiner stays pending: no data is lost, but the
partition runs on two copies once `out` leaves.

Nothing makes nuraft send this joiner a snapshot: the leader compacts the RAFT log only past a member the retention cap
left behind (`claim_log_compaction()`). With the cap at 0, that never happens, and a CRAFT log, which holds only
control entries, otherwise keeps everything back to CreateVolume.

The fix is only about when the compaction runs: keep the RAFT log trimmed once the data journal has reclaimed
anything, so a new member always gets a snapshot. The leader compacts through the newest Sync at or below the
group-wide reclaim point, as §4.9 says. (The manual compaction calls HomeStore's log-store compact directly, so
nuraft's `num_reserved_log_items` doesn't hold it back.) A joiner is then behind the log whenever the
journals no longer hold what it needs, and nuraft sends it a snapshot. A member that is only briefly behind still
replays the log: its `commit_lsn` holds `all_committed_lsn`, which holds the reclaim, which holds the compaction.

### 2. C2: a snapshot for a member current on RAFT (HomeStore, then HomeBlocks)

- **HomeStore:** send a snapshot to one member (open question 14): re-add it as a fresh learner, or a leader-side
  request to snapshot one peer. `replace_member(C, C)` keeps C's RAFT position.
- **Then HomeBlocks and craft_client:** a member that gets `reclaimed_below` says so in its poll reply; the leader
  asks for its snapshot. Then the retention cap can be set.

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
  - `DeviceManager::create_chunk()` keeps the chunk id it took when every device is full.
  - `cp_flush` writes the superblock of a group being destroyed (dep. 1.5; HomeBlocks works around it).

### 6. Before GA

- The §4.11 metrics on the REST endpoint, with alerts on member lag, time since `commit_lsn` last moved, and the
  journal budget (G19).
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

**Critical path:** step 1, then step 2 (HomeStore first), with step 3 alongside. Step 6 gates GA.

## Decisions needed

1. **Mid-session Empty verdicts** (dep. 1.1). A background round voids only slots at or below the client's commit
   point that most members lack. The client's commit point passes a slot only once a quorum acked it, or once every
   member refused it or never received it. So the slots voided are those the client already resolved as never
   delivered, which rests on `REPLICA_DOWN` meaning "never delivered" (G5), as craft_client #6 restored. Proposed:
   keep them, state the rule in §4.5, and make `request_resolution` return `not_supported`, since craft_client no
   longer calls it. The alternative is fill-only rounds, as §4.5 says, leaving such slots to the next login.
2. **How HomeStore sends a snapshot to a member current on RAFT** (open question 14), with HomeStore's owners.
3. **Rollout:** the retention cap's size, and who owns the cap (open question 7).
4. **Two joiners at once** (step 3): how two pending joiners of one partition settle.
5. **The client-token rule** (dep. 1.4).
6. **A multi-node test environment** for the system tests.
