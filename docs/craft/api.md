# HomeBlocks CRAFT C++ API

The CRAFT surface HomeBlocks declares is a set of **free functions over a `volume_handle`** in the
public header `home_blocks.hpp` (parallel to the legacy `async_read`/`async_write` block ops, now
`[[deprecated]]`). **One `volume_handle` == one replica device**: these are the CRAFT ops issued against
a SINGLE replica (login, the client-assigned write, the horizon read, the commit carrier). Each forwards
1:1 to that volume's homestore-backed `CraftReplDev` -- nothing to translate, because `CraftReplDev`'s
client-facing verbs are already the wire's shape: byte-addressed (`addr`/`len` are absolute byte offsets,
block-aligned to `lba_size`) and carrying the wire's `craft::client_hdr` on every op.

## HomeBlocks is the CRAFT *backend* -- the far side of the wire

This is the whole of HomeBlocks' role in CRAFT, and it is worth stating flatly because the alternative is
the natural assumption:

- HomeBlocks **never constructs a CRAFT client.** `make_client` appears nowhere in this repo, and no class
  here implements `craft::craft_replica` -- that interface is the *client's* view of a member and lives on
  the near side of the wire, implemented only by a transport proxy or by the reference model.
- The CRAFT **client** (dLSN assignment, quorum broadcast, read routing) lives in the standalone
  **`craft_client`** package, its ublk driver in **`ublkpp`** (`craft_disk`), and the in-memory reference
  model + reference server in `craft_client`.
- A CRAFT **server** (the planned `CraftConnector`) terminates the wire, looks up the volume the control
  layer told it to expose, enforces admission, and then calls **exactly these free functions** with the
  handle. So this page is the per-replica surface a transport binds to.
- HomeBlocks' only dependency on `craft_client` is `craft_types` -- the header-only vocabulary the wire is
  defined in (`client_hdr`, `lsn_pair`, `read_result`, `io_extent`, `craft_error`, `LoginResult`). Not the
  client, not the `craft_replica` interface, not the codec.

A volume created in CRAFT mode (see [Creating a CRAFT volume](#creating-a-craft-volume)) is backed by a
`CraftReplDev`; on any other volume these functions return `std::errc::not_supported`. While HomeBlocks is restricted,
shutting down or shut down, or the volume or its RAFT group is being destroyed, they return
`std::errc::operation_not_supported`, and on an offline volume `volume_error::OFFLINE`. A volume is destroyed only once
no CRAFT op is in flight on it.

All methods are async/coroutine-style (`async_result<T>` / `async_status`) matching the existing
HomeBlocks convention.

> **Canonical design:** the [**CRAFT Design**](https://github.com/eBay/HomeBlocks/wiki/CRAFT-Design)
> wiki page is the source of truth for the protocol, and
> [**CRAFT on HomeBlocks**](https://github.com/eBay/HomeBlocks/wiki/CRAFT-on-HomeBlocks) for the
> implementation binding; this file is the C++ API reference. Wire formats are in [rpcs.md](rpcs.md).

---

## Addressing & buffer model

- **Byte-based.** `addr` and `len` are **raw byte offsets/lengths** (not block indices), matching the
  rest of the HomeBlocks public API. They must be aligned to the volume's `lba_size` (returned by
  `login`), else the op fails with `std::errc::invalid_argument`. The byte↔block conversion is confined
  to the server.
- **One buffer type both ways: `sisl::sg_list`** (caller-owned, e.g. iomgr-allocated and long-lived).
  A **write** takes a source buffer; an **empty** `sg_list` (`size == 0`) *is* a zero write
  (WRITE_ZEROES / discard-to-zero) — there is **no `all_zeros` flag**. A **read** fills a caller-provided
  `dest` buffer in place (data → bytes, holes → zeros) and returns a sparse **layout**.
- **Holes are first-class.** A read returns `std::vector<io_extent>` marking which byte sub-ranges were
  data vs holes; the same `hole` concept is what an empty-buffer write produces. A hole is **not**
  `Missing`.

```cpp
// The session + watermark fields the client stamps on EVERY CRAFT IO (write / read / keep_alive).
struct client_hdr {
    uint64_t term{0};              // fences a stale writer (ETERM); every IO incl. keep_alive is checked
    int64_t  commit_lsn{-1};       // advance the frontier toward this, best-effort (-1 = don't). CRAFT's
                                   // commit path: it piggybacks on the IO the client already sends --
                                   // there is NO standalone commit verb.
    int64_t  all_committed_lsn{-1}; // set-wide min commit_lsn; floors journal reclaim (-1 = unknown).
};

// One sub-range of a read's sparse layout, in BYTES. Carries no bytes (they live in the dest buffer).
struct io_extent { uint64_t addr; uint64_t len; bool hole; }; // hole => reads as zeros (unmapped)

// A read reply: the sparse layout PLUS the replica's piggybacked watermarks. Every CRAFT IO response
// carries {commit_lsn, last_append_lsn}, so any round-trip refreshes the client's model of that member.
struct read_result { std::vector<io_extent> extents; lsn_pair lsns; };

// A resolution-round reply: everything <= resolved_upto is resolved; empty_slots are the Empty verdicts,
// every other formerly-unresolved slot was filled from a holder (the failed write completed late).
struct resolution_result { int64_t resolved_upto; std::vector<int64_t> empty_slots; };
```

---

## Per-partition in-memory state

```cpp
struct CraftPartitionState {
    int64_t  commit_lsn       {-1};  // contiguous committed prefix (== Synced)
    int64_t  last_append_lsn  {-1};  // highest appended dLSN (may be uncommitted)
    uint64_t client_token     {0};   // token from last successful InternalLogin
    uint64_t term             {0};   // current session term
};
```

Authoritative in memory; recovered from the journal + superblock on restart (the in-memory reference
model, now in `craft_client`, does not persist it).

---

## Client-facing API

### `login`

```cpp
struct LoginResult {
    std::vector<replica_endpoint> members;
    int64_t            dLSN;         // starting (per-partition) LSN for new IO
    uint64_t           term;         // 0 == NOT_LEADER redirect; >0 == session term
    uint32_t           lba_size;     // block size in bytes (the volume's page_size): client aligns addr/len to it
    uint64_t           capacity;     // volume size in bytes (the volume's size_bytes): the device's size
    uint32_t           max_tx;       // largest single IO payload in bytes; every member must accept it
    boost::uuids::uuid leader_hint;  // non-nil iff redirect (term==0); retry login there
};

async_result<LoginResult> login(volume_handle const& vol, uint64_t client_token);
```

Orchestrates the full login sequence (GetRSCommitLSN broadcast → pre-resolution (FetchData / `Empty`
verdicts) → `SyncRSCommitLSN` RAFT → `InternalLogin` RAFT) and returns once both entries have applied on
the leader. **A follower
returns LoginResult with `term==0` and `leader_hint` set to the current leader's id (not an error)**;
the client finds the matching handle by id and retries login there. `NO_QUORUM` / `REPLICA_DOWN` are
returned as errors, and so is `STALE_TERM` when a member is already past the session's term (a newer login
won). `client_token` 0 is reserved for the leader's stand-in ("Detached operation", below): a login with it fails with
`std::errc::invalid_argument`, on a follower too. Postconditions: the leader has `commit_lsn == rs_commit_lsn` and
has adopted the new session term. Other members reach both as they apply the two entries, in the background; the
client admits IO once a quorum accepts the new term and at least one member has `commit_lsn ≥ dLSN`.

As implemented (S7 PR 9, SDSTOR-22893; PR 10, SDSTOR-22910):
- The session it replaces is T = the latest committed `InternalLogin`'s term, and login first waits for that login
  to apply on the leader. The new session's term is above every session, fence and aborted login the leader
  knows of (replicated state, never a local counter): T+1 unless a login was aborted or left unfinished.
- `dLSN` is the last durable dLSN, `rs_commit_lsn`: every member holds it or will catch up to it, and the client's
  next write takes `dLSN + 1`.
- `members` are the RAFT voters' ids, with `addr` empty: HomeBlocks doesn't know the CRAFT client endpoints, so the
  caller (block_mgr2) fills them in. The geometry is the volume's (`lba_size` = page size, `capacity` = size,
  `max_tx` = `craft_max_io_len_mb`).
- Before the group is ready for traffic (right after an election) login fails `OFFLINE`, as on a restart that is
  still rebuilding; retry.
- A login that fails after its poll proposes `LoginAborted` for its term, which lifts its fence everywhere: the old
  session writes again. A new leader does the same for a login another leader left unfinished, after polling every
  member (not just a majority). An abort that doesn't commit is retried by HomeBlocks' 1 s timer, every 30 s while a
  voter doesn't reply. A login's `SyncRSCommitLSN` carries the login's term, so one that commits behind its abort is
  rejected. The fence is persisted, and lifts only through that or the login's `InternalLogin`.
- One login at a time on a leader: a second fails `std::errc::device_or_resource_busy` at once; retry.
- `craft_login_timeout_ms` (default 30 s) bounds the waits that have no deadline of their own (the watermark lock,
  the drain of the replaced session's writes, the wait for a committed login to apply) and the login's proposals,
  even with `craft_raft_propose_timeout_ms` 0; past it login fails `timed_out`, aborting its term if it had polled.
- While a login's fence is up, the old session's writes get `STALE_TERM`. craft_client today treats that as
  "deposed" and surfaces it to its caller; automatic re-login on `STALE_TERM` is deferred there
  (craft_client docs/transport.md). So a login attempt, even one that aborts, ends the owner's session as far as the
  client knows; once `LoginAborted` has lifted the fence, the old session's term is admitted again, but the owner only
  benefits if it keeps going: its own re-login (or, once craft_client does it, the automatic one) succeeds.
- Where this still departs from [resync.md](resync.md) §4.6 (in #198): no unfenced pre-sync phase (the fenced poll
  runs first), and a failed final round fails the login (the client retries) rather than being repeated. A
  follower answers with the `term = 0` redirect, not a `NOT_LEADER` error (C1, dropped). Logout is PR 11 (below).
- A poll isn't tied to its leader's RAFT term: a poll from a leader that has since crashed, delivered after the next
  leader's cleanup looked, fences its member with nobody left to abort it, until the next login. A login whose own
  `LoginAborted` didn't commit keeps retrying it, as a follower too (the proposal is forwarded), until that abort
  commits or a session at or above its term is installed.
- Nor is an abort: a former leader proposes only its own login's abort, and a cleanup rechecks leadership right before
  proposing, but leadership can still move between that check and the append, and `propose()` then forwards it. It
  could end a login the new leader has just fenced; that login fails and the client retries.
- Where this differs from the S7 handoff's PR 10 notes:
  - the fence is persisted (`CraftDurableState` v4), where the handoff left the quiesce in memory: §4.6 I8 needs a
    restart not to lift it;
  - there is no quiesce timeout: only a committed `InternalLogin` or `LoginAborted` lifts the fence;
  - the deadline ends a wait by completing it, not by destroying its coroutine frame (that races a release in
    `drain_writes()`);
  - busy is `std::errc::device_or_resource_busy`; craft_client's wire has no busy status yet, so a CRAFT server maps it
    to the closest one until it does.
- The CRAFT-Design wiki's "a failed login never wedges the owner" no longer holds: a fenced write gets `STALE_TERM`,
  which craft_client surfaces as "deposed" (above); the wiki now says so.

---

### `async_write`

```cpp
async_result<lsn_pair> async_write(volume_handle const& vol, client_hdr hdr, int64_t dlsn,
                                   uint64_t addr, uint64_t len, sisl::sg_list data);
```

Append the client-assigned write at slot `dlsn`. `addr`/`len` are byte offset/length, block-aligned.
**Empty `data`** (`size == 0`) is a **zero write** (WRITE_ZEROES; `len` is the range to unmap; reads
back as a hole); non-empty `data` is a **data write** of exactly `len` bytes (single contiguous
buffer). Both take a `dLSN` and merge by highest-`dLSN`-per-LBA. Does **not** apply to the LBA index;
`hdr.commit_lsn` rides along and advances the contiguous commit frontier best-effort, in `dLSN` order
(this is CRAFT's commit — piggybacked on the writes the client is already broadcasting). Rejected with
`craft_error::STALE_TERM` if `hdr.term` != the session term, or if a login quiesce is fencing its term
(≤ the poll's T; a write already in flight when the quiesce begins still journals its slot, but is not acked), or
`std::errc::invalid_argument` on misalignment. ACK fires on journal-append completion and **returns the achieved
`{commit_lsn, last_append_lsn}`** — every CRAFT IO response piggybacks the watermarks, so any
round-trip refreshes the client's per-member model (its reclaim floor and Missing-map recovery) without
a separate `keep_alive`.

---

### `async_read`

```cpp
async_result<read_result>
async_read(volume_handle const& vol, client_hdr hdr, int64_t read_lsn,
           uint64_t addr, uint64_t len, sisl::sg_list dest);
```

`read_lsn` is the read horizon `H`. Returns the latest version ≤ `H` for `[addr, addr+len)` by **filling
the caller-owned `dest` buffer in place** — data sub-ranges get their bytes, holes get zeros — and
returns `read_result`: the sparse **layout** (`io_extent[]`, ascending by `addr`) marking which byte
sub-ranges were data vs holes, plus the replica's piggybacked **`{commit_lsn, last_append_lsn}`**
(snapshotted atomically with the read; see `async_write`). Data comes from the LBA index if applied, or
straight from the **journal-tail overlay** if only Appended (an overlay read; no index write on the
read path). **Entries above `H` are never served even if the replica holds them** (the sub-quorum
tail). The read never fetches from a peer; the client routes only to a replica that holds every write ≤
`H` overlapping the range. `hdr.commit_lsn` piggybacks a frontier advance. Rejects on term mismatch /
misalignment.

---

### `logout`

```cpp
async_status logout(volume_handle const& vol, client_hdr hdr);
```

Explicit session teardown. Term-fenced (`hdr.term` must be the current session, not already logged out, else
`craft_error::STALE_TERM`). The leader commits an `InternalLogout` entry, which at commit, in log order, marks "no
active client" on every replica and clears `client_token`. Subsequent IO from the old client (write, read,
keep_alive, Resolve) fails with `craft_error::STALE_TERM`, and the watchdog runs no rounds.

- The term is kept (C3), because terms only increase: the next login takes a higher one, and a cleared term could be
  reused. The ended term (`logged_out_term`) and the cleared token are persisted, because the entry may be compacted
  out of the RAFT log.
- It's decided against the latest committed login, not the applied session, so every replica decides it the same way
  even when its apply queue lags. A login that committed ahead of it but hasn't applied yet applies with its session
  already ended.
- An ordinary `SyncRSCommitLSN` of the ended session that commits behind the logout (a former leader's round) is
  rejected; a login's Sync, which settles that session for the next login, is not.
- `craft_error::NOT_LEADER` on a follower; `std::errc::device_or_resource_busy` while a login runs on the leader,
  including one that started while the logout waited for a round, because that login replaces the session the logout
  names (retry).
- No final `SyncRSCommitLSN`: settling a detached volume is the leader stand-in's, which a committed logout
  authorizes (see "Detached operation" below, with lease expiry).
- A logout whose proposal timed out may still have committed. Retrying it with the same term then returns
  `craft_error::STALE_TERM`, because the session is already ended: the caller should take that as "logged out". Only a
  duplicate `InternalLogout` entry for the same term (a forwarded or re-proposed one) is idempotent at commit.

---

### Detached operation (lease and stand-in)

Not a call: what the RAFT leader does for a session whose client has gone ([resync.md](resync.md) §4.10, Case 9, in
#198), while `craft_lease_timeout_ms` is set: 300000 (5 minutes) by default, 0 turns it off. A longer value than
4294967295 (about 49.7 days, the longest quiet a member can report over the wire) counts as that. HomeBlocks' 1 s timer
checks, on the leader only:

| The session | Quiet for the lease | The leader |
|---|---|---|
| a client's | yes | asks the other members; unless one heard from the client within the lease, logs it out (the `InternalLogout` its `logout` would propose), then stands in at once |
| logged out (by its client or by the lease) | yes | stands in |
| the stand-in's | either | heals it, once a lease |
| anything else | | nothing |

- **Quiet**: no term-valid write, read, `keep_alive`, Resolve, `login` or `logout` from the client has reached this leader for
  `craft_lease_timeout_ms`. The lease also starts again when a member becomes the leader (or starts), so a new leader
  gives the client a whole lease.
- **The members' word**: the client's IO doesn't go through the leader. It writes to every member (two acks), reads
  from any one, and broadcasts `keep_alive`, so a client cut off from the leader alone is still working. Before it logs
  a quiet session out, the leader polls the other members (`GetRSCommitLSN`, [rpcs.md](rpcs.md) #7), and each reports
  `client_quiet_ms`, how long since it last took a term-valid op from a client. Only a member in the session (its reply's
  term is the session's) counts:
  - one that heard from the client within the lease keeps the session, and the leader asks again once that word is a
    lease old: a client that still talks to the member renews it by then, and one that has gone quiet everywhere is
    logged out then;
  - if no member in the session answers (in a group that has other members), nothing says the client doesn't still
    reach one: the session stays, and the leader asks again a lease later. A peer plane that stays down keeps the
    session, as with no lease;
  - otherwise (at least one member in the session answered, and none of them heard from the client within the lease)
    the session is logged out.
  A member that doesn't answer doesn't vouch. Neither does a member running a HomeBlocks from before this field
  (6.0.51 or older; craft_client 0.8.2 carries it): its reply reads as "not reported", as from a member that hasn't
  heard from the client since it started.
- **Rolling upgrade**: until every member runs a HomeBlocks with the field, a session is kept only by the leader's and
  the upgraded members' word. A client the leader can't hear, that reaches only members still on an older version, is
  logged out: its next op gets `STALE_TERM`, and it re-attaches. No acknowledged write is lost (the stand-in's login
  resolves the session as a client's would). To keep such a client's session through the upgrade, set
  `craft_lease_timeout_ms` to 0 until every member is upgraded. An older leader has no lease at all.
- **The stand-in** is a login with no client, `client_token` 0, through the client login's steps: the poll fences the
  members, the resolution fills or verdicts `Empty` every slot up to the highest any member holds, and the
  `SyncRSCommitLSN` and `InternalLogin` commit it. So every member converges to one watermark with no client attached.
  After a client's own logout it waits for a lease, so a client that logs out to move logs in again first.
- **Healing**: a member's catch-up gives up after 10 failed passes and starts again only on a `SyncRSCommitLSN`, which no
  client sends now. While a member in the stand-in's session is behind its watermark, the leader proposes the watermark
  again, once a lease.
- **Yielding**: a client's login replaces the stand-in's session as it would any other. A login that finds the
  stand-in's running is `std::errc::device_or_resource_busy` (retry), and a stand-in that finds a client's session in
  place stops. A stand-in replaces only the logged-out session it was chosen for: if another session replaced it
  meanwhile (leadership moved and came back while the stand-in waited, say), even one its client has logged out of
  again, the stand-in stops, and that session's client gets a lease to log in again first, as after any logout.
  `client_token` 0 is the stand-in's: a session with it is healed, never logged out by the lease, and a client's
  `login` with it is refused (`std::errc::invalid_argument`), so a client's session is never taken for the stand-in's.
- **Leader-only**: only the leader proposes the logout and runs the stand-in's login. The members' word is asked only
  once this leader's own lease has expired.
- **A client that comes back** after its session was logged out gets `craft_error::STALE_TERM` on its next op, and must
  log in again. ublkpp's craft disk, today, fails that IO with `EIO` and doesn't log in again by itself; re-attaching
  the volume does. The new login replaces the stand-in's session.
- A step that fails (no quorum, or no member answered the poll) is tried again a lease later. `stop()` cancels a step in
  progress and waits for it.
- **Why a lease, and not the watchdog**: the watchdog (`craft_watchdog_timeout_ms`, 30 s) proposes only what the client
  has confirmed (its piggybacked `commit_lsn`), because a write above it may still be in flight to a member the poll
  didn't hear from, and a round would vote it `Empty`. Going past that point needs a fence, which only a login's poll
  sets, and a login ends the session. So the leader first ends the session (the lease), then logs in for it (the
  stand-in).

---

### `keep_alive`

```cpp
async_result<lsn_pair> keep_alive(volume_handle const& vol, client_hdr hdr);
```

The dedicated carrier for CRAFT's commit: advance the contiguous commit watermark toward
`hdr.commit_lsn` (applying present entries strictly in `dLSN` order, skipping Empty, reclaiming
superseded blocks) **and reset the client-timeout watchdog**. Returns the **achieved**
`{commit_lsn, last_append_lsn}` — best-effort: `commit_lsn` stalls just below the first Missing hole
(resync fills it; not an error; pauses only apply + reclaim, never reads). **Term-fenced** (`hdr.term`):
a stale client must not be able to reset the watchdog and keep the session alive.
`hdr.all_committed_lsn` lets the replica reclaim journal below
`min(all_committed_lsn, checkpointed apply frontier)`. Sent periodically (even when idle) and after
quorum-acked writes.

> **There is no standalone `commit` verb.** The commit watermark advances via `hdr.commit_lsn`
> piggybacked on `async_write` / `async_read` / `keep_alive`; `keep_alive` is its dedicated carrier and
> also resets the watchdog. Readability is per-write and does not wait for the watermark (overlay reads).

---

### `request_resolution`

```cpp
async_result<resolution_result> request_resolution(volume_handle const& vol, client_hdr hdr, int64_t upto);
```

The **client-requested resolution round** (the design's client-request `SyncRSCommitLSN` trigger), fired
by the client after a **failed (sub-quorum) write** instead of waiting for the watchdog / periodic
cadence. The round is **leader** work — it reuses the same pre-resolution machinery the
`SyncRSCommitLSN` proposer runs (fetch each unresolved slot ≤ `upto` from a holder, or verdict it Empty
on quorum-lacks evidence, then propose the entry carrying the verdicts) — but the client cannot know who
leads mid-session, so it **broadcasts** this to every member with at most one outstanding per member: the
current leader resolves; a follower returns `craft_error::NOT_LEADER` (or, once peer channels exist, may
forward to its leader). On success everything ≤ `resolved_upto` is resolved set-wide: `empty_slots` were
verdicted Empty (permanent no-op holes; a **late write into an Empty-verdicted slot is rejected** —
reconciliation, Empty beats data — so a voided write fails deterministically on its own ack path), and
every other formerly-unresolved slot was filled and is durable (the failed write completed late).
Term-fenced (`STALE_TERM`).

---

## Internal / peer & RAFT-entry API

These are on `CraftReplDev` directly, not on the public `volume_handle` surface: they are server-to-server
verbs and never cross the client wire, so no CRAFT server exposes them.

### `get_lsns` / `get_rs_commit_lsn`

```cpp
struct RsCommitLsnReply { lsn_pair lsns; uint64_t term; };

async_result<lsn_pair> get_lsns();   // local snapshot of {commit_lsn, last_append_lsn}
async_result<RsCommitLsnReply> get_rs_commit_lsn(uint64_t term, bool is_login);
```

Peer-to-peer; not a client-facing free function. The leader polls every other member via
`get_rs_commit_lsn` before proposing a `SyncRSCommitLSN`; at login it takes `rs_commit_lsn` as the max
`last_append_lsn` over itself and every responder. `term` is the current session term T. With
`is_login=true` the replica quiesces first, rejecting writes whose term is ≤ T; it fences the request's
term rather than its own, which may lag. The reply's `term` is the replica's own session term, counting an
`InternalLogin` it has committed but not yet applied, so the leader can abort with `STALE_TERM` if a responder
is already past T.

### `truncate`

```cpp
async_status truncate(int64_t lsn);
```

Drop every slot with `dLSN > lsn` (a stale prior-session tail), wait for writes in flight, free the dropped
slots' blocks, and re-publish any older write whose LBA lost its newest entry; `commit_lsn` is unchanged, and an
`lsn` below a slot already indexed fails with `invalid_argument`. Logical: the journal records stay, unread,
until a write to the same dLSN replaces one; recovery tells a dropped record from a kept one by the login
history (see [rpcs.md](rpcs.md) #10). A login doesn't call it, but runs the same steps: `InternalLogin` makes
the state change when it commits and the rest when it applies (see [rpcs.md](rpcs.md) #10).

### `fetch_data` (peer)

```cpp
async_result<std::vector<JournalSlot>> fetch_data(std::vector<int64_t> lsns);
```

Server-to-server raw journal read: the leader's pre-resolution fetches unresolved slots from every member
before it proposes a `SyncRSCommitLSN`, and a lagging replica fetches its missing slots while applying one.
Each `JournalSlot` is one of: a data
slot, a zero write (`all_zeros=true`, no data), or `Empty` (`is_empty=true`); a requested LSN absent
from the result means not-present-here. Each slot carries the `term` it was written at, so the requester can
reject one a login it has committed dropped (see [rpcs.md](rpcs.md) #8).

### RAFT state machine entries

`SyncRSCommitLSN { version, rs_commit_lsn, client_token, term, empty_slots[] }` and
`InternalLogin { version, client_token, term, rs_commit_lsn }` — see [rpcs.md](rpcs.md) and the wiki for apply semantics
(unchanged by the client-surface reshaping above). `CreateVolume { version, id, size, page_size, members[], name }`
is a partition's first entry, applied by the volume layer (below); an entry of another `version` is rejected.
`DeleteVolume { version }` deletes the partition, also applied by the volume layer (Deleting a partition, below).

---

## Creating a CRAFT volume

An instance runs CRAFT volumes when it is brought up in CRAFT mode, which runs HomeStore's RAFT service (the
replication mode is process-wide):

```cpp
home_blocks_config{
    ...,
    .repl_mode = replication_mode::CRAFT,
    .repl_svc_port = consensus_port,             // this node's RAFT port
    .lookup_peer = [](peer_id_t const& member) { // a member's RAFT {host, port}, e.g. from the OM
        return std::pair< std::string, uint16_t >{host_of(member), port_of(member)};
    },
};
```

A member is identified by its svc id (`on_svc_id`). `lookup_peer` is called off-reactor whenever the RAFT
layer (re)connects to a member, so it may block.

`create_volume` is called on **one** member of the partition (the receiver), with the whole member set. The
volume's name is the partition ID, `<volume_uuid>_<partition_index>`, and its id is `craft_volume_id(name)`, a
name-based uuid (RFC 4122 version 5) that every node derives alike from the partition ID:

```cpp
volume_info info{craft_volume_id(partition_id), size_bytes, page_size, partition_id};
info.repl_mode = replication_mode::CRAFT;
info.members = {member_a, member_b, member_c}; // must include the receiver
auto vol = co_await hb->create_volume(std::move(info));
```

1. The receiver forms the partition's RAFT group (group id = volume id): it creates the group, wins its first
   election and adds every other member. The members persist the group's membership.
2. It proposes `CreateVolume`, the group's first entry. Every member creates its replica (data chunks, its
   own journal, index, `CraftReplDev`) when the entry commits.
3. `create_volume` returns once the entry committed and the receiver created its replica; the other members
   create theirs as they apply it. `get_volume` returns each member's replica on that member.

As `CreateVolume` reaches a member, before it commits, the member checks whether its devices have room for the
replica, as the allocation will: the volume's data chunks free on one device, and its index chunks. If not, it logs a
warning, nothing more. A member whose own create then fails, out of space for instance, stays without a replica: the
partition runs on the other two until a partition move replaces it (see [Members without a
replica](#members-without-a-replica)).

If a create that formed the group fails, or nothing commits within `craft_create_volume_timeout_ms` (default 30s), it
deletes the group again (a `DeleteVolume`, see [Deleting a partition](#deleting-a-partition)), waiting for it within
`craft_raft_propose_timeout_ms` and never longer than `craft_create_volume_timeout_ms`: a member that already
created its replica removes it when the group is destroyed. The page
size must be 4096, the node's data block size, the volume size a positive multiple of it, the name at most 99 bytes
without NUL, and the id `craft_volume_id(name)`; otherwise the create fails with `invalid_argument`. Retrying a create
that succeeded (same id, size, page size and name, and the members its RAFT group has, in any order) returns the
volume; any other create with that id fails with `invalid_argument`. A concurrent create of the same volume fails with
`operation_in_progress`, and so does one made while an earlier RAFT group of the volume is still being destroyed:
HomeStore reaps a destroyed group, and the replicas follow it, `repl_dev_cleanup_interval_sec` (a minute by default)
after its destroy commits. So does a retry on a member where a failed create's rollback hasn't applied yet (its
`DeleteVolume` was forwarded, or timed out, and may still delete the group), until the group is destroyed, even once
the replica is there. A create never proposes
into, or destroys, a group of the volume that it didn't form, and fails with `operation_in_progress` instead: one that a
concurrent create on another member installs here, or one that outlived an earlier create without a replica on this
member (the member crashed before the rollback, or its own create failed), which stays until it is destroyed.

The legacy `async_read` / `async_write` / `async_unmap` return `operation_not_supported` on a CRAFT volume;
`remove_volume` deletes it (Deleting a partition, below). What follows a create, a restart included, is next.

---

## A CRAFT partition's lifecycle

### What a partition keeps on disk

- Its replica: the volume's superblock and data chunks, its index table, and its CRAFT journal, a log store of its own.
- Its state record, a `CraftState` meta block: the session (term and client token), the last RAFT entry applied, the
  durable commit frontier (the highest slot a completed checkpoint covers in the index), the highest Sync watermark,
  every Empty verdict, every login that took effect with its watermark, and the RAFT entries committed but not applied
  yet. It is written ahead of what depends on it: a login's session before the session is admitted, a verdict or a
  login before any block it voids or drops is freed, the frontier once the checkpoint covering it completes. A
  checkpoint saves every record before HomeStore records its own progress.
- Its group's last RAFT snapshot position, a `CraftSnapshot` meta block.

### Restart

Each replica's journal is reopened and its `CraftReplDev` recovered before any RAFT entry reaches it (the volume holds
them meanwhile):

1. The state record is restored. A record that can't be read faults the partition.
2. The journal above the durable frontier is walked: each live slot's blocks are committed to the allocator again and
   the slot becomes readable again. A slot's record that a login dropped (logins truncate logically: the record stays)
   or that an Empty verdict voided is skipped, and its blocks, freed before the restart, are never committed again. A
   slot the journal doesn't hold is missing, and catch-up fills it.
3. The entries committed but not applied are queued again; the RAFT log's replay skips them.

Until recovery completes, CRAFT ops return `volume_error::OFFLINE`. A recovery that fails, or a journal that never
replays (its log store is gone), faults the partition for good: its ops return `volume_error::INTERNAL_ERROR`, and its
record is marked, so a later restart faults it at once. A read below the slots the index may already hold from before
the restart (a checkpoint can run ahead of the frontier) fails `HORIZON_STALE`.

A graceful shutdown first takes each partition's frontier to its `commit_lsn`, with checkpoints the partitions share
rather than one each, so the blocks its index writes superseded are freed before it stops.

### Journal reclaim

A partition's journal is reclaimed below the lower of its persisted durable frontier and the client's
`all_committed_lsn` (carried on every op), and below every slot a committed Sync has yet to free. It runs when the
frontier is persisted, on each `keep_alive`, after a Sync's frees, and every second.

A member that stops committing holds `all_committed_lsn`, and with it every member's journal. The retention cap,
`craft_journal_retention_slots` (0, off, by default), bounds that: a member's reclaim may go past `all_committed_lsn` up
to that many slots below its tail, though never past the newest `SyncRSCommitLSN` it applied since it started and above
any snapshot it installed since, the other bounds above, a snapshot's `RetainFrom` pin, or the cut of the last retention
round it applied. Without a cut, the cap passes no member.

### Retention cap

A member the cap passes lacks slots no journal holds any more. Back, RAFT alone would send it the Syncs it missed, and
it would fetch slots nobody has (C2). So the order is compact first, then reclaim: the cap passes a member only once no
member's RAFT log holds the Sync it lacks, and whichever member leads can then only send it a snapshot. Three entries,
each decided as it commits:

- **`CompactThrough{through, cut, behind}`** (13). A leader whose journal is past the cap plans a round: `cut`, the
  slot the cap would reclaim to; `through`, the RAFT index of the first Sync at or above it; `behind`, the members
  whose index it trusts and is below `through`, plus the ones named behind in the last completed round that
  haven't replied since. A member whose position is neither keeps the leader from planning: it might be past
  `through` with slots below the cut still to fetch. Nor is there a round with no member behind. The leader compacts
  its own log through `through` first, then proposes the round.

  A leader trusts a member's position only once the member has replied to it and the position has moved since the
  election: nuraft keeps the index from any earlier term the leader led, of entries its log may have lost since, and a
  reply to a vote leaves it there.
- **`LogCompacted{member, round, commit_lsn}`** (14). Each member, on the round's commit, compacts its own log through
  `through` (HomeStore's `trigger_snapshot_creation()`, waiting for the commit, so that the checkpoint it forces bounds
  the compaction there) and, once a snapshot taken then says it did, proposes this entry with its `commit_lsn`. A
  member named behind that committed the round is past `through` on RAFT by then, and says so too; so does one a
  snapshot brought past `through`, once its own compaction for the round ran (NuRaft compacts an installed member's
  log only after the install returns). Every member takes part, whatever its own cap; only a leader's cap plans a round.
- **`RetentionCut{round, cut}`** (15). Once every member has said it compacted, but the ones still behind, the leader
  proposes the cut: the round's, at most the lowest `commit_lsn` the members said, so it passes no member current on
  RAFT. Still behind takes evidence: an index the leader trusts below `through`, or, with no index trusted, being
  named behind in this leadership's last completed round and silent since its cut. That record is the leader's own,
  kept from a cut it proposed and applied in the same leadership, and dropped at any election: another member's may lack what cleared a
  member (a snapshot it installed, an image a restart replays the log under). A member leaves it once it says it
  compacted for that round or a later one, or pins a snapshot since. A member named behind that pinned a snapshot
  before the round or during it isn't recorded; past `through` it still says it compacted, as the snapshot may be from
  before it. A member that installs a snapshot drops a round the snapshot covers. A leader plans and cuts nothing
  between an election and its handling of the notice, nor on the indexes of an earlier election's notice handled late.
  The leader itself always says it compacted. A round is planned at most once per interval. Each member applies the
  cut as it commits; a cut only rises, and passes no member while `craft_snapshot_enabled` or
  `craft_log_compaction_enabled` is off.

`craft_log_compaction_enabled` and `craft_snapshot_enabled` both on run the rounds (on by default); either off, the
cap passes no member. A compaction runs one at a time on a node, the groups in turn, at most once per interval for a
group, and never past a snapshot still pinned (`RetainFrom`), whose receiver goes on from the entry after it; one whose
snapshot can't be served (committing went on as it was captured) runs again an interval later, and its member says
nothing until one can. A snapshot the log is compacted past isn't served: nuraft sends the newer one the compaction
takes. A round not complete four intervals (`craft_log_compaction_interval_s`, at least a second) after
it committed is planned anew, with the members' positions then. Nothing of a round is saved: a restart forgets it and
the cut, but for the entries its log replays (a replayed cut was safe when it committed, and the logs it relied on
only compact further), and the cap waits for the next one. The entries need every member on 6.0.66 or newer: set the cap only after.

### Proposals and leadership

Each replica proposes through its volume's RAFT group: on the leader, a resolution (`request_resolution`) commits its
`SyncRSCommitLSN`; a follower returns `NOT_LEADER`. A proposal on a group that is starting or being destroyed fails
`volume_error::OFFLINE`.

### Members without a replica

A member holding no replica of a group it belongs to (its own create failed, or its replica was removed), or one that
can't serve (faulted, offline, or the node restricted), hands RAFT leadership to another member whenever it is elected,
at most once per `craft_leadership_handoff_backoff_ms` (default 10 s): while it led, every login for the partition
would fail. The gauge `craft_groups_without_replica` counts the groups without one on the node.

### Deleting a partition

`remove_volume(id)` deletes a CRAFT partition from any member, best effort, as Access Manager's delete does. It
proposes a `DeleteVolume` entry to the partition's RAFT group, forwarded to the leader when this member doesn't lead,
and answers with HomeStore's `propose()`: once the entry committed when this member leads (it applies the entry within
the commit, so it has left the group), or once the leader accepted it when forwarded (a leader that fails before
committing loses it). Every member leaves the group as it applies the entry, so the partition's CRAFT ops are refused
from then on; HomeStore's reaper destroys the group a minute later (`repl_dev_cleanup_interval_sec`), and each member's
replica and state record go with it; a request still waiting on a proposal of the group then ends with `timed_out`. A
partition this node doesn't know, or one already deleted here, answers `volume_error::UNKNOWN_VOLUME`; so does a delete
that another delete of the partition beat to it. A group without a leader (just formed, or right after a restart)
answers `NOT_LEADER`, and one not active yet `volume_error::OFFLINE`, nothing proposed: resend. A delete without an
answer within `craft_raft_propose_timeout_ms` (10 s) answers `timed_out`: its entry may still commit, and resending it
is safe. A shutdown ends the wait the same way, even with no deadline (0). In restricted mode, or once the node shuts
down, a delete answers `operation_not_supported`, as a create does.

What a delete leaves, failed or lost, the reconcile clears: OM's BM compares `partition_ids()` with the partitions OM
assigns to the node and purges the others (`purge_volume()`), as Access Manager's `remove_stale_volumes` drops the
volumes OM no longer lists.

A failed create's rollback deletes its group the same way, from whichever member the create ran on. OM still lists a
volume whose create it retries, so the reconcile can't stand in for a rollback: until the group goes, a retry on the
member the rollback ran on answers `operation_in_progress` while the rollback's `DeleteVolume` may delete the group
without having applied there (forwarded, or timed out).

A member down while its partition was deleted, or moved away, that comes back only after its peers' reaper destroyed
the group (a minute after the delete) finds nobody to answer it: it keeps the group and its replica. (One back sooner
still gets the delete from the group's leader, whose RAFT server runs until the reaper.) `partition_ids()` lists every
partition the node holds, its
groups without a replica here included, but those whose delete or purge already applied here (one still in flight is
listed): what OM compares with the partitions it assigns to the node. It answers `operation_not_supported` rather than
a list in legacy mode, and while the node shuts down, when it couldn't list the groups: a partial list would show
partitions as lost. `purge_volume(id)` drops one here only: the member leaves the group without a RAFT round, needing
neither a quorum nor a leader, and its replica goes as the group is reaped. On a partition that is still alive it takes
the member out of the group for good (the group goes on one member short; a partition whose other members are gone is
lost), so it is for OM to decide. A purge is idempotent: one of a partition already leaving answers OK. It answers
`volume_error::UNKNOWN_VOLUME` when the node holds neither the group nor a replica, and `operation_not_supported` in
legacy mode, in restricted mode, or once the node shuts down. A purge and a `DeleteVolume` applying here at once leave
the group once: the later finds it leaving. A `CreateVolume` that applies here after a purge (a peer's create) makes no
replica; one applying while the purge runs makes one that goes with the group.

The counters `craft_partitions_deleted` and `craft_partitions_purged` count the partitions this node left through a
`DeleteVolume` (deletes, and failed creates' rollbacks) and through a purge; `craft_partition_teardowns_failed` those it
failed to leave or to roll back, or whose replica it couldn't start removing as their group went. A purge retries each;
a restart also removes a replica whose group is gone.

### Snapshots and member changes

HomeStore compacts each group's RAFT log, and with `craft_log_compaction_enabled` on each member compacts its own past
the members a retention round leaves behind (see Retention cap). A member behind the compaction is sent a snapshot while
`craft_snapshot_enabled` is on (on by default since 6.0.56; an upgrade from 6.0.45 or older turns it off on every member
until each runs a version that installs snapshots, since an older one stops its process when sent one); off, it stays
behind until a partition move replaces it. From 6.0.56 a donor names itself in the snapshot's first object, so a receiver
interrupted by a restart resumes from the regions it made durable (a member behind the log never learns the leader from
nuraft); a receiver on 6.0.55 or older can't decode that object and asks for it again until it is upgraded. From 6.0.59
the donor also sends the partition's exposure in it: a receiver that missed the exposure entries the snapshot covers (a
member without a replica, or one behind the compaction) adopts the exposure, so the frontend gets the partition's auth,
and publishes its own endpoint once the install completes. A receiver on 6.0.58 or older can't decode that object
either, and asks for it again until it is upgraded.
A replica that joins its group empty (it gets its replica from a snapshot, or applies a `CreateVolume` that doesn't
list it, as a replacement member does, or makes a replica of a group this node left before) is a joiner from 6.0.59:
until it holds every slot up to the client's swap point J (`swap_point()`, sent by craft_client once it swaps the
member in), it answers no peer fetch or login poll, issues no Empty verdict, and hands RAFT leadership to another
member. Its lack of a slot is no evidence before then: a slot at or below J may have gone to the member it replaces
only, and an acked one may be on just one other member. A partition with no live session lets a joiner settle sooner,
once it holds what every member does.
`replace_member` moves a partition's member (Case 7) through HomeStore's own `replace_member`: ask any member but the
one leaving, and ask again until it answers OK, which it does once the member leaving has left the group and the new one
votes (`home_blocks.hpp` lists the answers). The member asked takes the group's leadership if it hasn't it, since
HomeStore starts and reports a move only on the leader. HomeStore completes the move from a timer on the leader
(`consensus.replace_member_sync_check_interval_ms`) once the new member has caught up on the RAFT log, and destroys the
member leaving; the members left drop its endpoint from the exposure.

### Metrics

Each member reports its own view. The node's `homeblocks` group counts:

- `craft_log_compactions`: compactions this node completed for a retention round or a move's joiner, each with a
  snapshot to serve.
- `craft_snapshot_objects_sent`, `craft_snapshot_bytes_sent`, `craft_snapshot_read_errors`: what this node served as a
  snapshot's donor.
- `craft_snapshot_installs`: snapshots this node received and installed in full, at the transfer's end or, after a
  restart, behind the barrier it saved.

Each CRAFT volume has a `craft_volume` group of gauges, refreshed every second:

| Gauge | Meaning |
|---|---|
| `craft_commit_lsn`, `craft_last_append_lsn` | The committed prefix's end and the highest journaled dLSN (-1: none) |
| `craft_missing_slots` | dLSNs between the two that this member lacks |
| `craft_catch_up_target` | The highest Sync watermark catch-up works to |
| `craft_catch_up_reclaimed_below` | A responder in the current catch-up had reclaimed the dLSNs below this: they need a snapshot, not a fetch (-1: none). The interim signal for a member current on RAFT but behind the reclaimed journal (C2) |
| `craft_owner_pins_pruned` | Members' own journal pins (RetainOwner) this member dropped because each held more than `craft_retain_max_slots` slots, since the process started. Each such member may lack reclaimed slots and need a snapshot or a partition move |
| `craft_journal_floor` | The journal holds nothing at or below this dLSN |
| `craft_log_compacted_through` | The RAFT index this member last compacted its log through, or installed a snapshot at, since the process started (-1: none) |
| `craft_retention_cut` | The dLSN the last retention round lets this member's reclaim reach past `all_committed_lsn`, since the process started (-1: none) |
| `craft_member_lag_raft_entries` | On a leader ready for traffic, the RAFT entries the member furthest behind lacks; 0 elsewhere |
| `craft_snapshot_installing` | 1 while this member installs a snapshot |
| `craft_snapshot_regions_installed`, `craft_snapshot_regions` | The install's progress, as installed-and-durable regions of the snapshot's (0 of 0 for a control-only install, and for a barrier a restart restored until the transfer resumes) |

### Limitations

- A member that is down when the partition is created fails the create: HomeStore adds the members one at a time and
  gives up on one it can't reach, and the receiver then rolls the create back. The partition contract wants the create
  to succeed once two of three members have it, the third joining when it is back (tracked with S8 in
  [subtasks.md](subtasks.md)).
- The retention cap is off by default: it can't tell a silent member from a slow one, so a slow member a round names
  behind then needs a snapshot it might not have needed. A member silent since before the leader was elected keeps
  the leader from planning a round, even one an earlier leader's round named behind: the cap waits for it (or a
  partition move) after every election.
- A retention round has a narrow window it doesn't close (ponytail): a member that installs a snapshot past `through`
  and goes silent before its own pin (`RetainOwner`) commits can be passed with slots to fetch below the cut.
- A member acknowledges its compaction once HomeStore's `trigger_snapshot_creation()` took a snapshot at or past
  `through`. If NuRaft's own compaction ran at the same moment, HomeStore skips the manual compact as already done while
  NuRaft's truncation may still be under way; a crash before that truncation completes can leave the member's log
  holding the Syncs after the cut. HomeStore exposes no log start to confirm against (a HomeStore change).
- A trusted index is the last one a member replied with: a reply delayed in the network can show a member below
  `through` that has the Syncs since. The cut then passes it with no snapshot coming, and it may lack slots the others
  reclaim. It logs an error as it commits a cut whose round named it behind; a partition move rebuilds it.
- A member whose installed snapshot covers a round's `CompactThrough` has no round to answer (a snapshot carries
  none): the leader, seeing it past `through`, waits for its `LogCompacted` until it plans the round anew, four
  intervals later.
- A group whose leader stops while another member installs a snapshot it began right after its own start has no
  leader until the old one is back. nuraft skips a receiving member's election timeouts, and only its own timeout
  clears the "heard from a leader" state its start set, so it denies every pre-vote until the install ends, which needs
  a leader. In a group of three, the remaining member then has no quorum. It is nuraft's (an ask to HomeStore); the
  Case 8 test `AnInstallWhoseLeaderStopsCompletesOnceTheGroupLeadsAgain` brings the old leader back.
- The compaction runs through HomeStore's `trigger_snapshot_creation()`, which reports nothing (the listener records
  whether it took a snapshot that can be served), and leaves three things to HomeStore 8.4:
  - A group torn down while the compaction runs in HomeStore: the reaper frees the group's RAFT server and log store
    `repl_dev_cleanup_interval_sec` (a minute) after its destroy commits, so a run stalled that long would reach freed
    state. A guard needs the trigger to count itself in the drain the reaper's `stop()` waits for, as `replace_member()`
    does.
  - Past nuraft's own compaction, HomeStore compacts the rest itself, off nuraft's lock. Its log store serializes
    truncations, but the compacted index it records can go back (it only bounds later truncations), and it reads the
    durable index unlocked.
  - nuraft compacts on the compaction's snapshot, as on each of its own, `num_reserved_log_items` back and up to
    HomeStore's truncation boundary, not to the index asked for. That is past a pinned snapshot only for a receiver
    that joined, or lost its log, after the boundary rose: it installs the pinned snapshot, then is sent a newer one.
    Bounding that compaction, or knowing how far it went, needs HomeStore, whose `ReplDev` exposes neither.
- A crash leaks blocks, never frees one twice: those superseded since the last checkpoint, and those it catches
  between the persist of a verdict or a login and the frees that follow.
- The Empty verdicts and the login history are kept for the partition's lifetime.
- A member behind the compaction keeps serving the session it knows: it can serve, and index, a slot a Sync past the
  compaction voided if it holds that slot.
- A partition's ID is OM's for the whole life of its volume: a deleted partition never comes back. The one ID that does
  is a failed create's, when OM retries it. The retry gets a RAFT group of the same ID as the failed attempt's, which
  its rollback deleted, and RAFT never expects a group ID to come back:
  - While a member's reaper hasn't destroyed the old group yet, the create there answers `operation_in_progress`.
  - On the member that led the old group, the create fails `NOT_LEADER` until that member's process restarts:
    nuraft_mesg keeps its old leader flag for the group.
  - A member that joined the failed group and was away from before its rollback committed until its peers reaped the
    old group never gets the rollback. It keeps the old group, and the replica if the CreateVolume applied there first:
    a replica that never served, as the create failed. A retry that makes it a member again would meet its old RAFT
    log and term under the new group's ID. `partition_ids()` lists the leftover, and `purge_volume()` drops it.
- A delete's OK from a member that doesn't lead means the leader accepted its entry, not that it committed:
  HomeStore's `propose()` answers a forwarded entry at the leader's accept. A leader that fails before committing loses
  the delete, and the reconcile covers it, as it covers a delete that failed.
- A failed create's rollback whose `DeleteVolume` was forwarded, or timed out, leaves its outcome open: it may still
  delete the group, after a late `CreateVolume`. The member it ran on refuses a create retry until the group is
  destroyed, but forgets that at a restart; another member can answer a retry with its replica before the
  `DeleteVolume` applies there, and that replica then goes with the group.

---

## Replacing the existing API

The CRAFT free functions supersede the legacy byte block ops (now `[[deprecated]]`, kept for reference):

| Old API (deprecated) | CRAFT replacement |
|---|---|
| `async_write(vol, addr, sgs)` | `async_write(vol, hdr, dlsn, addr, len, data)` → achieved `lsn_pair` |
| `async_read(vol, addr, sgs)` | `async_read(vol, hdr, read_lsn, addr, len, dest)` → `read_result` (layout + `lsn_pair`) |
| `async_unmap(vol, addr, len)` | `async_write(vol, hdr, dlsn, addr, len, /*empty*/ {})` (empty buffer = zero write) |
| — | `login`, `keep_alive` (commit carrier), `request_resolution` (failed-write trigger), `get_lsns` |

The commit watermark rides on these calls (`client_hdr::commit_lsn`); there is no separate `commit`
call. Each handle is **one replica device**, never an aggregate / "whole volume" handle. A handle comes
from `create_volume` / `get_volume` on an instance in CRAFT mode. The in-memory
reference model that used to back a handle in-process moved to the `craft_client` package
(`craft::MemCraftReplica`), so there is no in-tree memory volume here anymore.
