/*********************************************************************************
 * Modifications Copyright 2026 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 *********************************************************************************/
#pragma once

#include "../hb_internal.hpp"
#include "async_mutex.hpp"
#include "craft_raft_entries.hpp"
#include "craft_snapshot_reader.hpp"
#include "../volume/index_fixed_kv.hpp" // BlockInfo -- the shape commit()'s index write callback uses
#include <homestore/replication/repl_dev.hpp>
#include <sisl/async/shared_awaitable.hpp> // persist_state()'s callers wait for the round that covers them
#include <sisl/async/value_awaitable.hpp>  // stop_apply() waits for the apply queue to go idle

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace homestore {
class home_log_store;
}

namespace homeblocks {

class VolumeIndexTable;

// ─── CRAFT vocabulary vs. this backend's own state ───────────────────────────
//
// The client-facing vocab (craft::client_hdr, craft::lsn_pair, craft::LoginResult, craft::read_result,
// craft::resolution_result, craft::io_extent, craft::craft_error) comes from the craft_client package's
// <craft/types.hpp> -- HomeStore-free, pulled in via hb_internal.hpp. That is the ONLY thing HomeBlocks takes from
// craft_client: the vocabulary the wire is defined in. HomeBlocks is the CRAFT *backend* -- the far side of the wire --
// so it implements no craft_replica and never constructs a CRAFT client (there is no make_client anywhere in this
// repo).
//
// CraftPartitionState and JournalSlot below are this backend's OWN state, in its own BLOCK units (lba_t /
// lba_count_t): neither crosses the client wire. The reference model in craft_client keeps its own copies for
// exactly the same reason -- two independent replica implementations, one shared wire.

// Per-partition CRAFT state. Authoritative in memory; restored at restart from the durable image (CraftDurableState)
// and the journal.
struct CraftPartitionState {
    int64_t commit_lsn{-1};        // contiguous committed prefix (== Synced)
    int64_t last_append_lsn{-1};   // highest appended dLSN (may be uncommitted)
    uint64_t client_token{0};      // token from the last successful InternalLogin
    uint64_t term{0};              // current session term
    int64_t all_committed_lsn{-1}; // client-computed set-wide min commit_lsn, piggybacked on every client op;
                                   // floors journal reclaim (see reclaim_floor_locked()). Client-controlled wire
                                   // input with only a narrow malformed-negative check where it's captured
                                   // (write()/read()/keep_alive()) -- there is NO per-call bound possible there: a
                                   // lagging replica legitimately sees this arrive ahead of its own
                                   // last_append_lsn/commit_lsn (that gap is the signal it needs to catch up via
                                   // S6 peer exchange). The reclaim floor bounds it by this member's persisted
                                   // durable commit frontier instead.
};

// One journal slot returned by fetch_data() (server-to-server resync; never crosses the CLIENT wire). Four-way:
// data (is_empty=false, all_zeros=false), zero write (all_zeros=true, no data), Empty (is_empty=true), or
// omitted from the response (not-present-here). A fetched slot must carry its real journal term: one left at 0 looks
// written before every login, so after the first login a live copy counts as dropped.
struct JournalSlot {
    int64_t lsn{-1};
    uint64_t term{0}; // session term the slot was written at; a requester rejects one a later login dropped
    bool is_empty{false};
    bool all_zeros{false};
    lba_t lba_off_bytes{0};
    lba_count_t len_bytes{0};
    sisl::sg_list data{};
    // The owning reference to `data`'s bytes, when the producer has one: a slot fetched from a peer points `data` into
    // it, since the reply it was decoded from is gone by the time the slot is installed.
    std::shared_ptr< std::vector< uint8_t > > owned_data{};
    homestore::multi_blk_id blkid{};          // block reference (empty for all_zeros slots)
    std::vector< homestore::csum_t > csums{}; // one per LBA in range; empty for all_zeros
};

// Whether a fetched slot can be journalled as it is: an Empty or all-zeros slot always; a data slot only with all its
// bytes, matching its checksums (one per LBA of lba_size). A requester checks every fetched slot this way before
// journalling it, and the peer transport before accepting a reply, so a donor sending bad bytes isn't picked again.
bool carries_payload(JournalSlot const& slot, uint32_t lba_size);

// One replica-set member's fetch_data-shaped reply to a pre-resolution broadcast (S5 / SDSTOR-22907).
// Reuses JournalSlot's existing four-way per-LSN contract (is_empty / present+data / present+zero /
// omitted-not-held-here) as-is. `member` is the responder, tagged by the transport (the wire carries no
// id); only distinct voters other than this member count toward a quorum.
struct QuorumSlotResponse {
    craft::peer_id_t member{};
    std::vector< JournalSlot > slots{};
};

// A member's answer to GetRSCommitLSN: its watermarks and its session term, counting a login it has committed but not
// yet applied.
struct RsCommitLsnReply {
    craft::lsn_pair lsns{};
    uint64_t term{0};
    // The member's login fence after this poll: the term of the latest login that fenced it (0 if none). Above `term`,
    // a login is unfinished there: it neither installed nor aborted yet.
    uint64_t fence_term{0};
    // How long ago, in milliseconds, the member last took a term-valid op from a client (write, read, keep_alive,
    // Resolve, login, logout); -1 if none since it started, or the member doesn't report it. The leader asks before it
    // ends a session its own lease calls quiet (lease_logout()): the client writes to and reads from every member, so
    // one cut off from the leader alone still reaches the others.
    int64_t client_quiet_ms{-1};
    // The member is still finishing a snapshot transfer, so the transfer's pins hold for it (listener.cpp,
    // run_pin_round()): a move's joiner until it reaches the client's swap point (pending_joiner()). Until then the
    // client's all_committed_lsn counts only the members it writes to, so the other members would reclaim slots the
    // joiner hasn't fetched yet. On the wire as poll_reply::snapshot_receiving; false from a member that predates it.
    bool snapshot_receiving{false};
};

// One member's reply to a GetRSCommitLSN broadcast (poll_quorum_lsns), tagged the same way.
struct QuorumLsnResponse {
    craft::peer_id_t member{};
    RsCommitLsnReply reply{};
};

// A ranged, size-bounded catch-up fetch (docs/craft/resync.md §4.3, §4.7). `ranges` are inclusive [lo, hi] dLSN
// ranges, ascending and non-overlapping. The responder returns slots in ascending dLSN order (absent slots omitted,
// as with fetch_data) and stops once the payload reaches max_bytes (always returning at least one slot if any is
// held); `next` is the first dLSN it did not cover (-1 when every range was covered). `reclaimed_below` is the
// responder's journal floor when part of the request lies below it (-1 otherwise): those slots can no longer be
// served from the journal and need baseline recovery (§4.9).
using LsnRange = std::pair< int64_t, int64_t >;
struct FetchRangeResult {
    std::vector< JournalSlot > slots;
    int64_t next{-1};
    int64_t reclaimed_below{-1};
};

// ─── journal backend abstraction ─────────────────────────────────────────────
//
// Injected into CraftReplDev so unit tests can supply a mock without touching
// HomeStore. Production code passes HomeStoreCraftJournalBackend (defined in
// craft_repl_dev.cpp).

// One attempt at handing `task` to a single reactor through `deliver` (a run_on_forget to one reactor: it takes the
// message and returns how many reactors took it). A message the transport runs inline, on this thread before deliver()
// returns, is declined without running the task: inline, the task would hold the caller until its first suspension.
// Detected by thread and timing, not by reactor, because the same reactor can also queue it (iomgr queues a delivery
// from another fiber of that reactor), and a queued delivery must run the task.
enum class SpawnDraw { delivered, ran_inline, not_taken };
template < typename Deliver >
SpawnDraw draw_off_caller(Deliver&& deliver, std::shared_ptr< std::function< void() > > const& task) {
    struct State {
        std::thread::id const caller{std::this_thread::get_id()};
        std::atomic< bool > in_call{true}; // deliver() hasn't returned yet
        bool declined{false};              // written and read only on the caller's thread
    };
    auto const st = std::make_shared< State >();
    int const sent = deliver([task, st] {
        if (std::this_thread::get_id() == st->caller && st->in_call.load(std::memory_order_acquire)) {
            st->declined = true;
            return;
        }
        (*task)();
    });
    st->in_call.store(false, std::memory_order_release);
    if (sent == 0) return SpawnDraw::not_taken;
    return st->declined ? SpawnDraw::ran_inline : SpawnDraw::delivered;
}

class CraftJournalBackend {
public:
    // Allocate blocks and write the data payload. Called BEFORE write_slot for non-zero writes.
    // all_zeros=true and empty data bypass this; write_slot receives an empty multi_blk_id.
    virtual async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const& data, lba_count_t len) = 0;
    // term is the session term the slot was written at: write()'s session, or a fetched slot's own term for a fill.
    // Stored in CraftJournalEntry, so recovery and peers can tell a slot a later login dropped.
    // csums is one crc16 per LBA in [lba, lba+len) (byte len / this device's lba_size), computed by
    // the caller while the data is still in memory; empty for all_zeros (no data, nothing to sum).
    virtual async_status write_slot(int64_t lsn, uint64_t term, lba_t lba, lba_count_t len,
                                    homestore::multi_blk_id blkid, bool all_zeros,
                                    std::vector< homestore::csum_t > const& csums) = 0;
    virtual async_result< JournalSlot > read_slot(int64_t lsn) = 0;
    // Release blocks previously allocated by alloc_write_data. Called when write_slot fails or
    // when the write is discarded post-flight (stale term). Free errors are logged but non-fatal.
    virtual async_status free_data(homestore::multi_blk_id blkid) = 0;
    // TODO: Need to revisit this if this func can be avoided
    // Reads the already-committed local entry at lsn and, if it isn't all_zeros, frees the blkid
    // it references via free_data. Local-only by design: unlike read_slot/JournalSlot (the
    // wire-shared type used to answer a peer's fetch_data), a blkid has no meaning off this
    // replica, so this never needs to leave the local backend. Used by apply_sync_rs_commit_lsn's
    // to_free path to reclaim blocks under an entry a later SyncRSCommitLSN verdicts Empty.
    virtual async_status free_slot(int64_t lsn) = 0;
    // Read the data payload referenced by blkid into dest (dest.size already set by the caller to
    // blkid's byte length). Used by CraftReplDev::read() to fetch the bytes an index/overlay entry
    // only stores a block reference for. Mockable so read()'s tests stay light (no real HomeStore).
    virtual async_status read_data(homestore::multi_blk_id blkid, sisl::sg_list& dest) = 0;
    // Highest lsn written and not rolled back, -1 for an empty journal. Restart recovery restores last_append_lsn from
    // it. A backend that can't answer reports not_supported, which faults a recovery that needs it.
    virtual async_result< int64_t > tail_lsn() {
        co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    }
    // Journal reclaim: drops every entry with lsn <= upto (not past the journal's last entry). Their data blocks are
    // NOT freed: the index references them by then. Default: not_supported, and the device stops asking.
    virtual async_status reclaim_upto(int64_t /* upto */) {
        co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    }
    // Highest lsn reclaimed so far, -1 for none. Read at restart.
    virtual int64_t reclaimed_upto() const { return -1; }
    // Commits the blocks a durable slot references: HomeStore's allocator persists an allocation only once committed,
    // so without it a restart frees them. recovering: a restart commits again those of a live slot that no checkpoint
    // persisted before it, the allocator holding no others, and reserves them in memory too.
    virtual status commit_data(homestore::multi_blk_id const& /* blkid */, bool /* recovering */) { return ok(); }
    // Fails the writes in flight past their deadline (see JournalWriteDeadlines). HomeBlocks calls it every second.
    virtual void expire_overdue() {}
    // Runs `fn` off the caller, on a reactor of the backend's choosing: how the catch-up runner leaves the serial apply
    // queue (request_catch_up()). Returns true once `fn` is handed off to run elsewhere or later, never inline on the
    // caller; false, without running it, if only an inline delivery was possible (draw_off_caller()). The runner is
    // then started by the next retry_catch_up(). The default runs it inline, for a test backend
    // that has no reactors; the runner then holds its caller until its first suspension, which a mock peer that
    // answers at once never reaches.
    virtual bool spawn(std::function< void() > fn) {
        fn();
        return true;
    }
    virtual ~CraftJournalBackend() = default;
};

// Factory that wraps a HomeStore log store. Used by volume.cpp when creating a CRAFT-mode volume.
// vol_ordinal must match vol_info_->ordinal so async_alloc_write routes to this volume's chunks.
// lba_size is the volume's per-block byte size -- read_slot() needs it to derive nlbas from a
// slot's on-disk byte length. Tests inject MockCraftJournalBackend directly.
unique< CraftJournalBackend > make_homestore_journal_backend(shared< homestore::home_log_store > logstore,
                                                             uint64_t vol_ordinal, uint32_t lba_size);

// ─── CraftPeerFetcher ─────────────────────────────────────────────────────────
//
// Abstraction over the server-to-server peer plane (mirrors craft::peer::craft_peer in
// craft_client 1:1, so a wire-backed implementation can forward each call straight into
// craft_client's peer codec (peer_codec.cpp) with no translation). Injected into CraftReplDev
// so unit tests can stub peer communication without a live network. Production's is
// make_craft_peer_fetcher()'s, over the group's own channel. Default (null) leaves catch-up/resolution stubbed.
//
// Two distinct call shapes, for two distinct purposes: fetch_data is single-peer, used by
// apply_sync_rs_commit_lsn's best-effort, non-gating catch-up; fetch_from_quorum is a broadcast,
// used by pre_resolve_slots (S5 / SDSTOR-22907), the LEADER-only step that must gate a
// not-yet-proposed SyncRSCommitLSN entry.

class CraftPeerFetcher {
public:
    virtual async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t term, bool is_login) = 0;
    // `timeout_ms` is the deadline this call must complete within (CraftReplDev passes
    // peer_fetch_timeout_ms_, set from home_blks_config.fbs's peer_fetch_timeout_ms). A transport must treat a missed
    // deadline as a hard failure, same as an unreachable peer.
    // Each slot comes back with its journal term (see JournalSlot). A slot the peer holds but a login dropped stays
    // missing here until a later catch-up reaches a member holding the live one, so don't keep asking the same peer.
    virtual async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >& lsns,
                                                                  uint32_t timeout_ms) = 0;
    // Broadcasts fetch_data(lsns) to every OTHER responding replica-set member; a non-responding member
    // is simply absent from the result. Each reply carries its member. Whether the responders amount to a
    // quorum is the caller's judgement, made against CraftRaftProposer::voters() -- this interface only
    // transports.
    virtual async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t > lsns,
                                                                                uint32_t timeout_ms) = 0;
    // Broadcasts GetRSCommitLSN(term, is_login) to every OTHER replica-set member and returns each
    // responder's {commit_lsn, last_append_lsn} and session term, tagged with its member; a non-responding member is
    // absent from the result. A login poll (is_login) waits for every member up to timeout_ms, not just the first
    // majority, since login's watermark is the max over every reply; a watchdog poll may return once a majority has
    // replied. Used by the watchdog trigger (is_login=false, never quiesces) and by login_poll() (is_login=true).
    virtual async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t term, bool is_login,
                                                                              uint32_t timeout_ms) = 0;
    // GetRSCommitLSN(term, is_login=false) to every OTHER member, waiting for every member up to timeout_ms as a login
    // poll does, but fencing nothing: a new leader looking for unfinished logins must see every member's fence, which
    // a majority's replies may not show. A transport must wait for all; the default (a watchdog poll) suits the
    // in-process mocks, which answer for every member at once.
    virtual async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns(uint64_t term,
                                                                                    uint32_t timeout_ms) {
        return poll_quorum_lsns(term, /*is_login=*/false, timeout_ms);
    }
    // The same, sent as a follower: with no leadership term, so no responder refuses it as from a deposed leader. For
    // a member asking for itself (a joiner settling with no session), not for a leader's round.
    virtual async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns_as_follower(uint64_t term,
                                                                                                uint32_t timeout_ms) {
        return poll_every_member_lsns(term, timeout_ms);
    }
    // Ranged, size-bounded variant used by catch-up (see FetchRangeResult). The default expands the ranges and
    // delegates to fetch_data, covering everything in one response (next = -1) -- correct, just unbounded -- so
    // existing transports keep working; a real transport (S9) overrides it to bound the response on the wire.
    virtual async_result< FetchRangeResult > fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                         uint32_t timeout_ms);
    virtual ~CraftPeerFetcher() = default;
};

// ─── CraftRaftProposer ────────────────────────────────────────────────────────
//
// Abstraction over this partition's RAFT group (a HomeStore repl_dev in production): leadership,
// membership, and proposing the CRAFT control-plane entries. Injected into CraftReplDev so unit tests
// can run the leader-side paths (append(), pre_resolve_slots()) without a live RAFT group. A CRAFT volume's
// device gets make_homestore_raft_proposer()'s, over the volume's repl_dev. Default (null) leaves every
// leader-only path failing closed.

class CraftRaftProposer {
public:
    virtual bool is_leader() const = 0;
    // This member's id.
    virtual craft::peer_id_t my_id() const = 0;
    // Voting members, this one included; learners excluded. The denominator of every quorum decision here.
    // Only the leader's view is complete, and quorum decisions are leader-only.
    virtual std::vector< craft::peer_id_t > voters() const = 0;
    // Every member of the configuration this member's log has applied, learners included: the same on every member
    // that has appended the same entries (nuraft applies a configuration as it appends it), leader or not.
    virtual std::vector< craft::peer_id_t > config_members() const { return voters(); }
    // True once this group can serve: after an election, its leader has committed an entry of its own term, so its
    // committed state is current (HomeStore's repl_dev::is_ready_for_traffic()). login() waits for it.
    virtual bool is_ready_for_traffic() const { return true; }
    // The current RAFT leader's id, nil if none is known: login()'s redirect on a follower.
    virtual craft::peer_id_t leader_id() const { return {}; }
    // Where another member stands in this member's RAFT log, as this member leading sees it.
    struct PeerLogPosition {
        craft::peer_id_t id;
        // The last index it accepted from this member, in any term this member led (nuraft keeps it across terms); 0 if
        // none.
        int64_t idx{0};
        // Since its last accepted reply to this member, a vote included.
        std::chrono::microseconds since_reply{std::chrono::microseconds::max()};
    };
    // Every other member's position, learners included: complete only on the leader (HomeStore's
    // get_replication_status()); empty if unknown. claim_log_compaction() finds who is behind.
    virtual std::vector< PeerLogPosition > peer_log_positions() const { return {}; }
    // This member's last RAFT log index, -1 if unknown or off the leader. Read at an election: a member that hasn't
    // accepted an append from this leader since has no entry past it that matches this member's log.
    virtual int64_t last_log_index() const { return -1; }
    // Proposes a key-only RAFT entry (no data payload). Completes with the entry's outcome once it has committed and
    // applied on this member, or with an error if replication fails. `deadline`, if given, bounds the wait as
    // craft_raft_propose_timeout_ms does (the earlier of the two wins): a login's proposals end with its deadline.
    virtual async_status propose(sisl::blob header, sisl::blob key,
                                 std::optional< std::chrono::steady_clock::time_point > deadline = std::nullopt) = 0;
    // Completes the proposals past their deadline (craft_raft_propose_timeout_ms) with timed_out: their entries may
    // still commit. HomeBlocks calls it every second for each partition's device, on one of its own timer's reactors.
    virtual void expire_overdue() {}
    // Stops for good: the proposals still pending complete with timed_out (they may still commit), later ones fail
    // with operation_canceled.
    virtual void stop() {}
    virtual ~CraftRaftProposer() = default;
};

// A RAFT group on its way out: its destroy is proposed (DESTROYING), or committed (DESTROYED) and waiting for
// HomeStore's reaper, which runs on_destroy repl_dev_cleanup_interval_sec (a minute by default) later, or done.
inline bool is_going_away(homestore::repl_dev const& group) {
    auto const stage = group.get_stage();
    return stage == homestore::repl_dev_stage_t::DESTROYING || stage == homestore::repl_dev_stage_t::DESTROYED ||
        stage == homestore::repl_dev_stage_t::PERMANENT_DESTROYED;
}

// Wraps a HomeStore repl_dev whose listener is a CraftGroupListener: it hands each committed entry's outcome to the
// request that proposed it here (ProposalWaiters). Followers forward their proposals to the leader.
// replica_id is this member's id: HomeBlocks' our_uuid(), which HomeStore gets from the repl_application.
// Once the group is going away it answers not leader and no voters: the reaper frees the group's RAFT server
// repl_dev_cleanup_interval_sec later, while the device (its watchdog's ticks, a resolution resuming from an await)
// may still ask until the volume's destroy stops it, which follows the reaper.
unique< CraftRaftProposer > make_homestore_raft_proposer(shared< homestore::repl_dev > rd, craft::peer_id_t replica_id);

// The deadlines (craft_journal_write_timeout_ms) of a journal's writes in flight. HomeStore never completes a journal
// write whose device write failed (SDSTOR-24993): it would wait forever, and with it what awaits it (an apply, and so
// the device's stop()). Swept every second by the backend's expire_overdue(), in one walk: each write in flight past
// its own deadline fails, wherever it sits (a timeout lowered at runtime can put a later deadline ahead), and the
// completed writes leave. As writes are added, completed ones also leave from the front, so a lost completion holds the
// writes behind it for a second at most.
class JournalWriteDeadlines {
public:
    using clock = std::chrono::steady_clock;
    // One write's completion: true once written, false once timed out, whichever comes first.
    struct Wait {
        sisl::async::value_awaitable< bool > done;
        std::atomic< bool > completed{false};
        void complete(bool written) {
            if (!completed.exchange(true, std::memory_order_acq_rel)) done.complete(written);
        }
    };

    void add(shared< Wait > w, clock::time_point deadline);
    // Fails every wait whose deadline is at or before `now`, and forgets the completed ones.
    void sweep(clock::time_point now);
    size_t pending() const;

private:
    mutable std::mutex mu_;
    std::deque< std::pair< shared< Wait >, clock::time_point > > pending_;
};

// The deadlines (craft_raft_propose_timeout_ms) of a proposer's in-flight proposals, swept by its expire_overdue(). Not
// an iomgr one-shot per proposal: iomgr v13's one-shots share one timerfd that each new one re-arms to its own delay
// and nothing re-arms after a fire, so concurrent deadlines postpone or drop each other.
class ProposalDeadlines {
public:
    using clock = std::chrono::steady_clock;

    // False once closed: the proposal isn't tracked.
    bool add(intrusive< homestore::repl_req_ctx > ctx, clock::time_point deadline);
    // Completes every pending proposal whose deadline is at or before `now` with timed_out (its outcome is unknown:
    // the entry may still commit), and forgets the ones that already completed.
    void sweep(clock::time_point now);
    // Tracks nothing more, and hands back every proposal still tracked.
    std::vector< intrusive< homestore::repl_req_ctx > > close();
    size_t pending() const;

private:
    mutable std::mutex mu_;
    std::vector< std::pair< intrusive< homestore::repl_req_ctx >, clock::time_point > > pending_;
    bool closed_{false};
};

// The requests proposed on this node and not yet committed, by group and request id (CraftEntryHeader::request_id).
// The group's listener takes a committed entry's request and completes it with the entry's outcome; the proposer
// takes it back if the entry never got that far. Process-wide: any proposer to a group, not only its device's, must
// reach the one listener.
class ProposalWaiters {
public:
    ProposalWaiters();
    // A fresh request id, never 0, under which `ctx` waits.
    uint64_t add(homestore::group_id_t const& group, intrusive< homestore::repl_req_ctx > ctx);
    // The request's ctx, forgotten from now on; null if it isn't waiting here (proposed elsewhere, or already taken).
    intrusive< homestore::repl_req_ctx > take(homestore::group_id_t const& group, uint64_t request_id);
    size_t pending() const;

private:
    mutable std::mutex mu_;
    std::map< std::pair< homestore::group_id_t, uint64_t >, intrusive< homestore::repl_req_ctx > > waiting_;
    // Starts at random: an entry this node proposed before a restart can still commit after it, and must not match a
    // request made since.
    uint64_t next_id_;
};
ProposalWaiters& proposal_waiters();

// The error a proposal fails with when HomeStore fails it with `err`.
std::error_condition proposal_error(homestore::ReplServiceError err);

// The error a request ends with when repl_dev::propose() fails with `ec`; none while its entry may still commit (a
// leader stepping down cancels entries it already appended, a forward can fail after the leader appended), and then the
// entry's commit or rollback here, or the request's deadline, ends it.
std::optional< std::error_condition > final_proposal_error(std::error_condition const& ec);

// Completes a CraftRaftProposer's proposal with its entry's outcome; a no-op for any other ctx (another node's entry, a
// log replay).
void complete_proposal(cintrusive< homestore::repl_req_ctx >& ctx, status s);

#ifdef _PRERELEASE
// Test seam for proposal completion: the same ctx make_homestore_raft_proposer() hands HomeStore, and its
// outcome once CraftRaftListener has completed it (nullopt while pending). Single-shot: takes the outcome.
intrusive< homestore::repl_req_ctx > make_test_proposal_ctx();
std::optional< status > take_test_proposal_outcome(intrusive< homestore::repl_req_ctx > const& ctx);
#endif

// ─── checkpoint_trigger_fn_t ──────────────────────────────────────────────────
//
// A callable trigger_cp_flush(bool force) -- abstraction over HomeStore's checkpoint manager
// (homestore::cp_mgr().trigger_cp_flush()). Injected into CraftReplDev so unit tests can exercise
// the trigger without touching HomeStore. Production code passes make_homestore_checkpoint_trigger_fn()'s result.
// Default (empty) leaves the trigger stubbed -- same posture as CraftPeerFetcher.
//
// The result is true only when a checkpoint that started during the call has completed: everything applied to the
// index before the call is then durable. false means the request coalesced with a flush already running (force=false),
// which may not cover the index as of the call, or that HomeStore hasn't finished starting, so a checkpoint wouldn't
// cover the blocks' allocations. The durable commit frontier moves only on true. Forced, a call that finds a flush
// running waits for the one checkpoint HomeStore runs after it, shared by every forced call meanwhile.
using checkpoint_trigger_fn_t = std::function< async_result< bool >(bool force) >;

// Factory that wraps homestore::cp_mgr() (there is exactly one CPManager per HomeStore instance,
// unlike make_homestore_journal_backend which is per-volume). Each CraftReplDev stores its own copy
// of the returned callable by value (set_checkpoint_trigger) -- callers don't need to keep the
// factory's result alive themselves. Tests inject a plain callable directly.
checkpoint_trigger_fn_t make_homestore_checkpoint_trigger_fn();

// ─── Durable partition state (S8 / SDSTOR-22745) ─────────────────────────────
//
// What a partition needs after a restart that neither the journal nor the RAFT log gives back. Written AHEAD of the
// change it protects: CraftReplDev updates its in-memory image and persists it before the change takes effect (a
// session is admitted, a voided slot's blocks are freed), so a crash in between restarts no less safe than before.
//
// Not here: last_append_lsn comes back from the journal tail (raised to sync_watermark), and the missing set from a
// walk of the journal above durable_commit_lsn. commit_lsn restarts at durable_commit_lsn, the frontier a completed
// checkpoint covers; the slots above it are applied to the index again.

// A RAFT entry committed but not yet applied when its image was taken: what applying it again needs.
struct CraftPendingEntry {
    int64_t raft_idx{-1};
    CraftEntryType type{};
    int64_t rs_commit_lsn{-1}; // SyncRSCommitLSN; InternalLogin: the watermark the login settled
    uint64_t client_token{0};
    uint64_t term{0}; // InternalLogin: its new term; SyncRSCommitLSN: the session it was proposed in
    // SyncRSCommitLSN still queued: the slots held here that its verdicts voided, which its apply frees. Empty for the
    // entry being applied: its frees may have happened.
    std::vector< int64_t > to_free{};
    // SyncRSCommitLSN: its Empty verdicts, made at its commit. A snapshot install completing ahead of its apply
    // replaces the state they were made on, and makes them again (complete_snapshot_install()).
    std::vector< int64_t > empty_slots{};
    // SyncRSCommitLSN: the login attempt's term, for a login's Sync (PendingApply::login_term).
    uint64_t login_term{0};
    // Committed behind an install barrier and not decided yet (CraftReplDev::install_held_): none of its commit-time
    // effects is made, so a restart decides it, behind the barrier if the image restores one, else at once. Its
    // empty_slots are its payload's verdicts, and to_free is empty. Held, because HomeStore's log replay skips the
    // entries a checkpoint covers: an entry the image left out could be lost.
    bool held{false};

    bool operator==(CraftPendingEntry const&) const = default;
};

// A member's own pin (RetainOwner): nothing above `w` is reclaimed until its owner releases it, leaves the group, or
// the pin holds more than craft_retain_max_slots journal slots.
struct CraftOwnerPin {
    boost::uuids::uuid owner{};
    int64_t w{-1};
    int64_t entry{-1}; // the RetainOwner's log index; a ReleaseOwner names it
    bool operator==(CraftOwnerPin const&) const = default;
};

// A RetainFrom pin (resync.md 4.8): the journal keeps every slot above w while it holds. Named by its snapshot
// transfer's identity.
struct CraftRetainPin {
    int64_t raft_idx{-1};
    uint32_t digest{0};
    int64_t w{-1};
    // The log index of the RetainFrom that took it (-1: not known). A snapshot can be pinned again after a release
    // (a new round), so a ReleaseRetain releases only the pins taken before it in the log, whatever order the two
    // reach this member in.
    int64_t entry{-1};
    bool operator==(CraftRetainPin const&) const = default;
};

// A superseded block held while no journalled record is sure to name it after a crash (CraftDurableState::held_blocks,
// version 9): an overwrite of cold data (no owner), or one racing the reclaim of its owner's record. Nothing else would
// find it once the index is flushed past the slot that replaced it, so it is saved with the image until it is freed.
// The owner is kept: the block goes only once that record is under the persisted floor, a reclaim that fails included.
struct CraftHeldBlock {
    int64_t replacing{-1}; // the slot whose index write superseded it
    int64_t owner{-1};     // the slot that wrote it, if its record was still in the journal (being reclaimed); else -1
    homestore::chunk_num_t chunk{0};
    homestore::blk_num_t blk{0};
    bool operator==(CraftHeldBlock const&) const = default;
};

struct CraftDurableState {
    uint64_t term{0};                  // session term of the last InternalLogin applied
    uint64_t client_token{0};          // and its client token
    int64_t last_applied_raft_idx{-1}; // RAFT entries at or below were applied: a replay of one is skipped
    int64_t durable_commit_lsn{-1};    // commit frontier covered by a completed checkpoint
    int64_t sync_watermark{-1};        // highest SyncRSCommitLSN rs_commit_lsn applied; last_append_lsn >= this
    std::set< int64_t > empty_lsns{};  // every Empty verdict, as empty_lsns_ (a late write or a resolution retry asks)
    // Every login that took effect, term -> watermark, as login_rs_: a restart tells a journal record a login dropped
    // by it (the first login after the record's term has a watermark below the record's slot).
    std::map< uint64_t, int64_t > logins{};
    // The login fence (CraftReplDev::fence_term_) and the highest aborted login term (aborted_upto_). Persisted: a
    // restart must not lift a fence, and an aborted term must never be reused.
    uint64_t fence_term{0};
    uint64_t aborted_upto{0};
    // The highest session term a committed InternalLogout ended, 0 if none (CraftReplDev::logged_out_term_). Persisted,
    // because the logout's RAFT entry may be compacted away once a checkpoint covers it, and a restart must not admit
    // the old client again. It can be above `term`: a login that committed but hasn't applied, logged out behind it.
    uint64_t logged_out_term{0};
    // Set by a snapshot install (resync.md 4.9). journal_floor: the journal holds nothing at or below it (the install
    // dropped it), whatever the log store reports. read_gate: reads are refused until commit_lsn reaches it.
    int64_t journal_floor{-1};
    int64_t read_gate{-1};
    // While an install is in progress: this member's last_append_lsn when its barrier went up (P), saved with the
    // barrier, because a restart before the receive record is saved would otherwise take P from the trimmed tail.
    int64_t install_p{-1};
    // While an install is in progress: the read gate an earlier install left unreached when this one's barrier went
    // up. Its fuzzy regions may hold data up to it, so this install's gate takes it in rather than lowering it.
    int64_t install_gate_floor{-1};
    // The RAFT index of the snapshot whose install the barrier belongs to, saved with the barrier (and again when a
    // barrier already up is raised for another snapshot), kept after its completion; -1 if none ever. A restart
    // completes a receive record only for the install this names, and still behind its barrier: any other record is
    // one a later barrier superseded before saving its own record, or one this member completed already.
    int64_t install_raft_idx{-1};
    // The dLSNs whose journal records a snapshot install drops: the records stay on disk, their blocks freed, so
    // recovery treats each as missing (CraftReplDev::voided_by_install_locked()). Persisted when the install barrier
    // goes up, before anything is freed. A write or fill that lands on one takes it out, since its record is live.
    std::set< int64_t > install_voided{};
    // The RetainFrom pins held (version 5). A restart replays the log above the checkpoint, which pins again what it
    // still holds.
    std::vector< CraftRetainPin > retain_pins{};
    // The highest RAFT term among the CRAFT entries this member has committed (version 7; 0: none known). A peer
    // request from a leader below it is refused (CraftReplDev::refuse_raft_term()). Persisted, because the entries that
    // carried it may be compacted away once a checkpoint covers them, and a restart must not lower the fence.
    uint64_t raft_term{0};
    // A superseded block stays allocated until the journal has reclaimed past the slot that replaced it (version 8), so
    // a peer can be served a journalled slot's bytes through the block in its record. Code from before that freed one
    // once the durable commit frontier passed: a block of a slot at or below this may already be freed, and is neither
    // served nor held again after a restart. -1 on a partition that never ran the older code; a v7 or older image
    // decodes with k_hold_unknown, which recovery replaces with the journal's tail.
    int64_t hold_superseded_from{-1};
    static constexpr int64_t k_hold_unknown = std::numeric_limits< int64_t >::max();
    // The superseded blocks held with no journalled record naming them (version 9; empty in older images): restored at
    // a restart, removed from here, and saved, before each is freed, so a crash neither loses one nor frees it twice.
    std::vector< CraftHeldBlock > held_blocks{};
    // A member that joined the group empty (version 10; 0 in older images, whose members all predate joining): it got
    // its replica from a snapshot, or applied a CreateVolume that doesn't list it. Until it holds every slot up to the
    // client's swap point, its lack of a slot is no evidence (CraftReplDev::pending_joiner()).
    // Cleared once it does.
    uint8_t joiner{0};
    int64_t first_target{-1}; // J + 1, J the client's swap point (swap_point()); -1: not known yet
    // Members' own pins, as their committed RetainOwners decided them (version 11; none in older images).
    std::vector< CraftOwnerPin > owner_pins{};
    // The RAFT entries committed but not yet applied when the image was taken, in log order. The RAFT log replay after
    // a restart starts above the last checkpoint, which may cover them: a restart applies those above
    // last_applied_raft_idx again from here. Taken by every persist; the in-memory image leaves it empty.
    std::vector< CraftPendingEntry > pending{};

    bool operator==(CraftDurableState const&) const = default;
};

// On-disk image of CraftDurableState: a fixed header, the Empty verdicts as int64s, the logins as (term, watermark)
// pairs, then the pending entries. decode returns nullopt for anything malformed (bad magic or version, wrong length,
// verdicts negative or not strictly ascending, logins not strictly ascending by term or with a watermark that
// decreases, pending entries not strictly ascending or of a type the queue doesn't apply): an image that doesn't decode
// faults the partition, it never restarts it empty. Verdicts at or below durable_commit_lsn are normal: the image keeps
// every one for the partition's lifetime.
std::vector< uint8_t > encode_durable_state(CraftDurableState const& s);
std::optional< CraftDurableState > decode_durable_state(uint8_t const* buf, size_t len);

// Where a partition's CraftDurableState lives, one per partition (production: the partition's own meta blk; tests: in
// memory). persist() returns once the image is durable; CraftReplDev never has two persist() calls outstanding.
class CraftStateStore {
public:
    // The last image persisted, nullopt if none ever was, an error if what is there can't be used.
    virtual result< std::optional< CraftDurableState > > load() = 0;
    virtual async_status persist(CraftDurableState const& s) = 0;
    // Removes the state for good (the partition is being destroyed). A persist() after it fails.
    virtual void destroy() = 0;
    // Marks the state faulted for good: persist() fails from then on, and load() too, after a restart as well. The
    // partition can't be trusted any more, and coming back from its last image would forget what it applied since.
    // Idempotent; a call returns once the mark is durable, also when another call made it.
    virtual void mark_faulted() = 0;
    virtual ~CraftStateStore() = default;
};

// The meta blk record holding one partition's durable state: this header, then the encoded CraftDurableState
// (encode_durable_state()), image_len bytes. One per partition, removed with it.
#pragma pack(push, 1)
struct craft_state_sb_t {
    static constexpr uint64_t k_magic = 0x54415453'54465243ull; // "CRFTSTAT" little-endian
    static constexpr uint32_t k_version = 1;

    uint64_t magic{k_magic};
    uint32_t version{k_version};
    volume_id_t vol_id{}; // the partition (volume) it belongs to
    uint32_t image_len{0};
    uint8_t faulted{0}; // CraftStateStore::mark_faulted(): the image (if any) is kept, but no longer loads
};
#pragma pack(pop)
inline const std::string craft_state_meta_name{"CraftState"};

// A CraftStateStore in the partition's own meta blk record (craft_state_sb_t). `sb` is the record loaded at boot, or an
// empty one named craft_state_meta_name for a partition that has none yet: its first persist creates it.
unique< CraftStateStore > make_homestore_state_store(volume_id_t vol_id, homestore::superblk< craft_state_sb_t > sb);
// Marks a partition's state record faulted as CraftStateStore::mark_faulted() does, keeping its image if it has one, or
// writes a header alone: for a partition whose device never came, so has no store.
void mark_craft_state_faulted(volume_id_t vol_id, homestore::superblk< craft_state_sb_t >& sb);
// Writes `s` as a new partition's first state record, before its device exists: a joiner's mark
// (CraftDurableState::joiner), durable before the volume's superblock is, so a restart never finds the volume without
// it. A record left without its volume (a crash between the two) is removed at boot.
void seed_craft_state(volume_id_t vol_id, homestore::superblk< craft_state_sb_t >& sb, CraftDurableState const& s);

// ─── CraftReplDev ─────────────────────────────────────────────────────────────
//
// One instance per CRAFT-mode volume. Implements the full CRAFT data plane
// (write, read, login, truncate, ...) on top of a HomeStore log store and
// index. Non-CRAFT volumes are unaffected.

class CraftReplDev : public std::enable_shared_from_this< CraftReplDev > {
#ifdef _PRERELEASE
    // Lets test_craft_raft_entries.cpp call apply_sync_rs_commit_lsn (private) directly, so it can assert
    // on the exact result rather than only on-commit's discarded fire-and-forget outcome.
    friend class CraftRaftEntriesTest;
    // Lets test_craft_pre_resolution.cpp call pre_resolve_slots (private) directly -- same reasoning.
    friend class CraftPreResolutionTest;
    // Lets test_craft_login.cpp call the login steps (private) one at a time.
    friend class CraftLoginTest;
#endif

private:
    // Index write/delete operation shapes commit_impl() (and its test seam, commit_with()) are
    // parameterized over -- declared here, ahead of use, since a member function's declared parameter
    // types (unlike default-argument expressions) are not part of the class's deferred "complete-
    // class" lookup context and so must already be visible at the point of each declaration below.
    using write_index_fn_t = std::function< status(lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) >;
    using delete_index_fn_t = std::function< status(lba_t, lba_t, std::vector< homestore::blk_id >&) >;
    struct IndexOps {
        write_index_fn_t write;
        delete_index_fn_t del;
    };
    // Same shape as VolumeIndexTable::read_from_index -- read_impl() (and its test seam, read_with())
    // are parameterized over it for the same reason commit_impl()/commit_with() are.
    using index_kv_list_t = std::vector< std::pair< VolumeIndexKey, VolumeIndexValue > >;
    using read_index_fn_t = std::function< status(lba_t, lba_t, index_kv_list_t&) >;

    // Private -- see create() below. shared_from_this() (used by apply_sync_rs_commit_lsn's detached
    // coroutine) requires the object to already be owned by a shared_ptr, so construction is gated behind
    // create() rather than exposed directly. lba_size is the volume's per-block byte size, fixed for the
    // volume's lifetime -- used to derive the per-write checksum-array length (len bytes / lba_size) on
    // the write path. indx_tbl is the volume's own index table, applied to by commit(); nullptr in tests
    // that only exercise the write path (commit()/overlay logic must no-op safely in that case).
    // The watchdog timeout is read from HB_DYNAMIC_CONFIG(craft_watchdog_timeout_ms); 0 disables it.
    // Tests override the config key in SetUp and restore it in TearDown.
    // state_store holds the partition's durable state (CraftDurableState). Given at construction, so it is in place
    // before anything is applied or recovered; without one nothing is persisted and a restart restores nothing (the
    // light unit tests).
    // raft_proposer proposes the partition's entries through its RAFT group; the device owns it. Without one nothing
    // is proposed: append() and request_resolution() refuse with not_supported.
    explicit CraftReplDev(volume_id_t vol_id, unique< CraftJournalBackend > journal, uint32_t lba_size,
                          shared< VolumeIndexTable > indx_tbl, unique< CraftStateStore > state_store,
                          unique< CraftRaftProposer > raft_proposer);

public:
    static shared< CraftReplDev > create(volume_id_t vol_id, unique< CraftJournalBackend > journal, uint32_t lba_size,
                                         shared< VolumeIndexTable > indx_tbl,
                                         unique< CraftStateStore > state_store = nullptr,
                                         unique< CraftRaftProposer > raft_proposer = nullptr) {
        return shared< CraftReplDev >(new CraftReplDev(vol_id, std::move(journal), lba_size, std::move(indx_tbl),
                                                       std::move(state_store), std::move(raft_proposer)));
    }
    ~CraftReplDev();

    // ── client-facing ──────────────────────────────────────────────────────
    //
    // These are 1:1 with the public CRAFT free functions over a volume_handle (home_blocks.hpp), which are in turn
    // 1:1 with the wire ops -- so a CRAFT server (CraftConnector) decodes a request and forwards it here with
    // nothing to translate. Hence their shape: BYTE-addressed (addr/len are absolute byte offsets, block-aligned to
    // the volume's lba_size; the byte<->block conversion is confined INSIDE this class, which owns the index), and
    // every op carries the wire's craft::client_hdr -- {term, commit_lsn, all_committed_lsn}. The term FENCES the
    // op (craft_error::STALE_TERM on mismatch); commit_lsn is the piggybacked commit that advances the frontier.
    // There is no standalone commit verb on the wire: every IO is its carrier.

    // Full login sequence (leader-only, S7 / SDSTOR-22744): the RAFT leader assigns the session term -- above every
    // session, fence and aborted login it knows of (next_login_term_locked()) -- and returns it here; a server forwards
    // LOGIN, it does not mint terms. Waits for the latest committed login to apply here, then runs the poll,
    // pre-resolution, the login's SyncRSCommitLSN and its InternalLogin under watermark_mu_. One login at a time on
    // this member (device_or_resource_busy), bounded by craft_login_timeout_ms (timed_out). A login that fails after
    // its poll proposes LoginAborted, which lifts its fence. Returns {members (ids only), dLSN = the watermark, the
    // last durable dLSN (the client's next write is dLSN + 1), term}; homeblocks::login() adds the volume's geometry. A
    // follower returns craft::LoginResult{term=0, leader_hint} (a redirect, NOT an error) so the client can retry;
    // OFFLINE while the group isn't ready for traffic or the overlay is being rebuilt. How it follows
    // docs/craft/resync.md §4.6, and where it still differs (no pre-sync phase), is listed at its definition.
    // Not abandonable: its caller lets it run to completion (homeblocks::login() does), since a proposal it awaits
    // completes into its frame. Its waits end by themselves or through its deadline, which completes them.
    // client_token 0 is the leader's stand-in's (k_stand_in_token): a session installed with it has no client, so the
    // lease never ends it (check_lease()). A client's login with it is invalid_argument.
    static constexpr uint64_t k_stand_in_token = 0;
    async_result< craft::LoginResult > login(uint64_t client_token) {
        return login_with(client_token, std::make_shared< Canceller >());
    }

    // Explicit end of session. Term-fenced (hdr.term must be the current, not logged-out session, else STALE_TERM).
    // The leader proposes InternalLogout, which at commit marks "no active client" on every member and clears the
    // client token; the term is kept, because terms only increase and the next login must go above it. IO at that term
    // is then STALE_TERM. craft_error::NOT_LEADER on a follower, device_or_resource_busy while a login runs here.
    async_status logout(craft::client_hdr hdr);

    // Append data at the client-assigned dLSN. Zero-copy; does NOT apply to the LBA index (hdr.commit_lsn drives
    // that). Pass empty `data` for a WRITE_ZEROES/unmap over [addr, addr+len); pass non-empty `data` of exactly
    // `len` bytes for a data write. The write kind is derived from data.empty(). The ack returns the achieved
    // {commit_lsn, last_append_lsn} snapshotted with the append -- every CRAFT IO response piggybacks the
    // watermarks (the wire's write_rsp), so any round-trip refreshes the client's model of this member.
    async_result< craft::lsn_pair > write(craft::client_hdr hdr, int64_t dlsn, uint64_t addr, uint64_t len,
                                          sisl::sg_list data);

    // read_lsn is the horizon H: serve the latest version <= H for [addr, addr+len), from the LBA index if applied
    // or from the journal-tail overlay if only Appended (no index write on the read path). Never fetches from a
    // peer. Fills the caller-owned `dest` in place (data -> bytes, holes -> zeros) and returns craft::read_result:
    // the sparse layout (which byte sub-ranges were data vs holes) plus the piggybacked watermarks.
    async_result< craft::read_result > read(craft::client_hdr hdr, int64_t read_lsn, uint64_t addr, uint64_t len,
                                            sisl::sg_list dest);

    // Advance the frontier toward hdr.commit_lsn + reset the client-liveness watchdog -- which is WHY it is
    // term-fenced: a deposed client must not be able to keep its session alive. hdr.all_committed_lsn is the
    // client-computed set-wide min commit_lsn; captured into state_ (max-monotonic, never regresses on a
    // stale/reordered message), it can raise the journal reclaim floor, so the reclaim runs again. Returns the
    // achieved watermarks.
    async_result< craft::lsn_pair > keep_alive(craft::client_hdr hdr);

    // The client-requested resolution round (the wire's RESOLVE; the design's
    // client-request SyncRSCommitLSN trigger). LEADER-only: resolve every
    // unresolved slot <= upto -- fetch it from a holder, or verdict it Empty on
    // quorum-lacks evidence -- using the SAME pre-resolution machinery the
    // SyncRSCommitLSN proposer (S5) needs, then propose the entry carrying the
    // verdicts. The client broadcasts this to every member (it cannot know who
    // leads mid-session): a follower returns craft_error::NOT_LEADER (or, once
    // peer channels exist, may forward to its leader). Returns the Empty
    // verdicts <= upto; a late write into an Empty-verdicted slot is REJECTED
    // (reconciliation: Empty beats data). Term-fenced.
    async_result< craft::resolution_result > request_resolution(craft::client_hdr hdr, int64_t upto);

    // ── internal / peer API (server-to-server; NEVER reachable over the client wire) ──

    // Callee side of the GetRSCommitLSN broadcast: this member's watermarks and its session term (a login committed but
    // not yet applied counts). A login poll (is_login) first quiesces writes whose term is at or below `term` (the
    // poll's, not this member's, which may lag behind a login it hasn't applied): they get STALE_TERM from then on, so
    // the reported last_append_lsn counts every write this member can still ack. The fence only rises. Watchdog polls
    // pass is_login=false and never quiesce.
    // `requester_raft_term`: the polling leader's RAFT term (0: none sent). Checked under the lock the login fence is
    // raised under, so a poll from a leader deposed by a term this member has recorded neither fences nor is answered.
    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t term, bool is_login, uint64_t requester_raft_term = 0);

    // Drops every slot above lsn: clamps last_append_lsn and the Sync baselines, clears the missing and Empty marks
    // above lsn and prunes the overlay versions above it (an LBA's older version at or below lsn stays readable), then
    // waits for writes in flight and frees the dropped slots' blocks. commit_lsn is not changed, and an
    // lsn below a slot already indexed fails with invalid_argument, changing nothing. The journal records stay, as
    // HomeStore's rollback assumes in-order appends: nothing reads past last_append_lsn, and a new write to the dLSN
    // replaces the record. Recovery (S8) must skip them using every login's (term, rs_commit_lsn), as rpcs.md #10
    // describes, and must not re-commit their freed blocks. The caller fences writes first and keeps lsn at
    // or above every committed Sync's watermark. InternalLogin runs the same two halves: truncate_tail_locked() at its
    // commit, finish_tail_truncation() at its apply.
    async_status truncate(int64_t lsn);

    // LEADER-only. Proposes a SyncRSCommitLSN RAFT entry and waits for it to commit. The proposer behind the
    // periodic, watchdog and client-requested triggers (login proposes through login_sync()). Runs
    // pre_resolve_slots(sync_to) first and never proposes
    // past a slot it could not resolve -- the proposed watermark is clamped to just below the first one,
    // and that achieved watermark is what comes back as resolved_upto, alongside every Empty verdict
    // <= it (earlier rounds' included). It holds watermark_mu_ throughout: if that's held, it fails
    // operation_in_progress, or with wait_turn (a client's Resolve) queues for it.
    // term is the session term the caller validated; the round runs only within that session and fails
    // with STALE_TERM if InternalLogin has moved state_.term past it.
    async_result< craft::resolution_result > append(int64_t sync_to, uint64_t client_token, uint64_t term,
                                                    bool wait_turn = false);

    // Return raw journal data for the requested LSNs. Empty slots return
    // JournalSlot{.is_empty=true} rather than an error.
    async_result< std::vector< JournalSlot > > fetch_data(std::vector< int64_t > lsns);
    // Callee side of CraftPeerFetcher::fetch_range: serves held slots in `ranges`, ascending, until the payload
    // reaches max_bytes (at least one slot), and sets `next` to the first dLSN not covered. At most
    // k_fetch_range_max_scan dLSNs are examined per call, so a huge sparse range is also served in pieces. Slots at or
    // below the journal reclaim point are skipped and reported through reclaimed_below, rather than failing the whole
    // request as fetch_data does, because a catch-up can't use them anyway and still wants the rest of its request
    // (fetch_data's caller, a leader's resolution, must not read a reclaimed slot as not held). At most max_slots slots
    // are returned, because a reply on the peer wire carries at most craft::wire::k_fetch_max_slots descriptors.
    async_result< FetchRangeResult > fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                 size_t max_slots = std::numeric_limits< size_t >::max());
    static constexpr int64_t k_fetch_range_max_scan = 65536;

private:
    // fetch_range()'s scan; fetch_range() fails it if the partition faulted meanwhile.
    async_result< FetchRangeResult > scan_range(std::vector< LsnRange > ranges, uint64_t max_bytes, size_t max_slots);

public:
    // Reconstructs the journal-tail overlay from the journal after a restart (a fresh instance's
    // overlay_ starts empty -- nothing else repopulates it). Walks (commit_lsn, last_append_lsn],
    // skipping missing/Empty-verdicted lsns, and publishes each slot the same way write()'s
    // own post-flight overlay population uses; a slot the journal doesn't hold, or holds as a record a committed login
    // dropped, becomes missing (catch-up fills it). Returns the highest slot it found live, -1 if none.
    // Called (via recover(), which also gates client I/O for the duration -- see recovering_) from
    // CraftRaftListener::on_restart(), after restore_state() set the range up; and by a login's truncation, to make an
    // older write it uncovered readable again.
    async_result< int64_t > rebuild_overlay();

    // ── observability ─────────────────────────────────────────────────────

    // Where a commit run last stopped on a failure: the slot it couldn't read back or index, and why.
    struct CommitStop {
        int64_t lsn{-1};
        std::error_condition error{};
    };

    // This partition's resync state as its metrics report it (CraftVolumeMetrics, refreshed by HomeBlocks' 1 s sweep;
    // docs/craft/api.md, Metrics). Each member reports its own.
    struct MetricsSample {
        int64_t commit_lsn{-1};
        int64_t last_append_lsn{-1};
        int64_t missing_slots{0};
        int64_t catch_up_target{-1}; // the highest Sync watermark catch-up works to
        // A responder in catch-up's current run had reclaimed the slots below this: those need a snapshot (resync.md
        // 4.9), not another fetch. -1: none did.
        int64_t catch_up_reclaimed_below{-1};
        // Members' own pins this member dropped past craft_retain_max_slots (CraftReplDev::prune_owner_pins_locked()),
        // since this process started: each such member may need a snapshot or a partition move.
        int64_t owner_pins_pruned{0};
        int64_t journal_floor{-1}; // reclaimed_upto(): the journal holds nothing at or below it
        // The RAFT index this member last compacted its log through (claim_log_compaction()), or installed a snapshot
        // at, since this process started.
        int64_t log_compacted_through{-1};
        // The slot the retention cap may reclaim to past the set-wide committed prefix (apply_retention_cut()); -1 if
        // none since this process started.
        int64_t retention_cut{-1};
        // On a leader ready for traffic: the RAFT entries between its last log index and the index of the member
        // furthest behind. An index not yet of this leadership (peer_index_current_locked()) may be of entries the log
        // lost since: it counts as at most the log's end at the election (the log's end if the election couldn't read
        // it), so a member silent since an election that read it stays visible. 0 elsewhere.
        int64_t member_lag_raft_entries{0};
        bool snapshot_installing{false};
        // Of the install in progress, as its receiver last noted them (note_install_progress()). 0 when none is, and
        // until the receiver notes them: a barrier a restart restored, until the transfer resumes.
        int64_t snapshot_regions_installed{0};
        int64_t snapshot_regions{0};
    };
    MetricsSample metrics_sample() const;
    // The snapshot receiver's progress through the install in progress: regions installed and durable, of the
    // snapshot's regions (0 of 0 for a control-only install). Cleared when the install ends.
    void note_install_progress(uint64_t installed, uint64_t regions) {
        install_regions_.store(regions, std::memory_order_relaxed);
        install_regions_installed_.store(installed, std::memory_order_relaxed);
    }

    size_t missing_count() const {
        std::lock_guard lk{state_mu_};
        return missing_lsns_.size();
    }

    bool is_missing(int64_t lsn) const {
        std::lock_guard lk{state_mu_};
        return missing_lsns_.contains(lsn);
    }

    bool is_empty_slot(int64_t lsn) const {
        std::lock_guard lk{state_mu_};
        return empty_lsns_.contains(lsn);
    }

    int64_t last_append_lsn() const {
        std::lock_guard lk{state_mu_};
        return state_.last_append_lsn;
    }
    int64_t commit_lsn() const {
        std::lock_guard lk{state_mu_};
        return state_.commit_lsn;
    }
    // The durable commit frontier as last persisted (see advance_durable_commit()).
    int64_t persisted_durable_commit() const {
        std::lock_guard lk{state_mu_};
        return persisted_durable_commit_;
    }
    // The login fence (fence_term_) and the highest aborted login term (aborted_upto_).
    uint64_t fence_term() const {
        std::lock_guard lk{state_mu_};
        return fence_term_;
    }
    // The journal is reclaimed up to here (entries at or below it are gone).
    int64_t reclaimed_upto() const {
        std::lock_guard lk{state_mu_};
        return reclaimed_upto_;
    }
    uint64_t aborted_upto() const {
        std::lock_guard lk{state_mu_};
        return aborted_upto_;
    }
    uint64_t client_token() const {
        std::lock_guard lk{state_mu_};
        return state_.client_token;
    }
    uint64_t term() const {
        std::lock_guard lk{state_mu_};
        return state_.term;
    }
    // The session of the latest committed login, applied or not: a login truncates the tail at its commit, before
    // term() moves at its apply, so a peer answer from this member reports this (as get_rs_commit_lsn() does).
    uint64_t committed_term() const {
        std::lock_guard lk{state_mu_};
        return std::max(state_.term, login_fence_term_);
    }
    // `m` is this device's metrics_sample(): the status reports what the gauges do.
    craft_status status_of(MetricsSample const& m) const;
    int64_t last_applied_raft_idx() const {
        std::lock_guard lk{state_mu_};
        return durable_.last_applied_raft_idx;
    }
    // The highest all_committed_lsn a client op carried -- floors journal reclaim.
    int64_t all_committed_lsn() const {
        std::lock_guard lk{state_mu_};
        return state_.all_committed_lsn;
    }
    // True once the partition is permanently faulted (see faulted_): never false again.
    bool is_faulted() const { return faulted_.load(std::memory_order_acquire); }
    // Case 7 (resync.md): this replica joined its group empty, as a replacement member does. Persisted before it
    // returns, so a restart never takes the empty replica for one of the group's original members. Called before the
    // replica serves peers (volume::init_craft()'s before_serving). A replica whose mark can't be persisted is faulted.
    status mark_joiner();
    // A joiner that doesn't yet hold every slot up to the client's swap point J (swap_point(); CraftDurableState::
    // first_target = J + 1). A slot at or below J may have gone to the member it replaces only, and an acked one may
    // be on just one other member: counting this replica among the members lacking it would let a resolution void an
    // acked write. So while pending it answers no peer fetch above its commit_lsn and no login poll (OFFLINE, as behind
    // an install barrier),
    // issues no Empty verdict as a leader (pre_resolve_slots()), and hands leadership off (HomeBlocksImpl). Once its
    // commit_lsn reaches J it holds them all, and is an ordinary member from then on. With no client it may settle
    // sooner (settle_joiner_without_session()), but only while that clientless session lasts: still a joiner, it is
    // pending again under a client's session until that client's swap point.
    bool pending_joiner();
    bool pending_joiner_locked();
    // Whether this member still needs the slots its peers hold above its commit (RsCommitLsnReply::snapshot_receiving):
    // installing a snapshot, its commit_lsn short of the read gate an install left (at least the transfer's W_hi), or
    // a pending joiner. Its own pin holds them meanwhile (tend_own_pin()).
    bool snapshot_receiving();
    bool snapshot_receiving_locked();
    // The client's swap point for this member (craft_client's swap point op), saved before the answer. STALE_TERM
    // outside the session.
    async_status swap_point(craft::client_hdr hdr, int64_t j);
    int64_t first_target() const;
    // A pending joiner of a partition with no live session (never logged in, or logged out, as the lease does to an
    // idle one) ends pending without a client write, once every voter answers a poll and its own commit_lsn is at least
    // each one's last_append_lsn. With no session no write can be acked, so the slots it must hold are exactly those
    // some member holds. Without this, joiners of an idle partition would stay pending, and two of them would leave no
    // login quorum. Leaves it pending if anything is off (a member silent, a session since); the next call tries again.
    sisl::async::task< void > settle_joiner_without_session(uint32_t timeout_ms);

    // Proposes an AddExposure, AddEndpoint or RemExposure from this member, leader or not, and completes once it has
    // applied here, or with the proposal's error.
    async_status propose_exposure(CraftEntryType type, std::vector< uint8_t > key);

    // ── RAFT-term fence on the peer plane (resync.md 4.7) ──
    // HomeStore's repl_dev has no term accessor, so the device takes the term from the entries it commits: the listener
    // reports each CRAFT entry's term before handing it over. The highest one is kept, and persisted with the image.
    void note_raft_term(uint64_t term);
    uint64_t raft_term() const { return raft_term_.load(std::memory_order_acquire); }
    // The RAFT term a peer request carries. While this member is the leader and ready for traffic, raft_term() (also
    // recorded as the term it led at). Otherwise, a leader-only request (a poll, a quorum fetch: evidence for a login,
    // a resolution, a pin) carries the last term this member led at: one such an operation started as leader may still
    // be sending after it lost leadership, even after a later-term entry committed here, and 0 (which every responder
    // accepts) would let it past the fence of a member at its successor's term. Anything else (catch-up) carries 0: it
    // isn't evidence for any decision. The term is that of the last CRAFT entry committed, not the leader's own, until
    // the leader commits one of its own term: a deposed leader is fenced only once its successor has committed an entry
    // (its own proposals fail anyway).
    uint64_t peer_request_raft_term(bool leader_op) const;
    // raft_proposer_->is_leader(), recording the RAFT term led at when also ready for traffic (led_raft_term_).
    bool leading_here() const;
    bool leading_at(uint64_t term) const; // leading_here(), with the term read before the checks
    uint64_t leader_raft_term() const { return peer_request_raft_term(/*leader_op=*/false); }
    // A peer request carrying `requester_term` is refused STALE_TERM if it is below this member's raft_term(): its
    // sender was deposed, and whatever it gathers mustn't count. 0 is accepted: a follower's request, or a sender from
    // before the fence existed.
    std::optional< std::error_condition > refuse_raft_term(uint64_t requester_term) const;

    // Wires the server-to-server peer channel. A test's fetcher must outlive every round that uses it, and isn't
    // cleared while one can run: a round checks it once, before its waits, and calls it after them. A volume's device
    // runs rounds from HomeBlocks' timer until the volume's removal stops it.
    void set_peer_fetcher(CraftPeerFetcher* f) { peer_fetcher_ = f; }
#ifdef _PRERELEASE
    // Tests only: while set, no catch-up starts (request_catch_up() returns at once), as if every peer fetch failed;
    // the first Sync applied after it's cleared starts one.
    std::atomic< bool > test_hold_catch_up{false};
#endif
    // As set_peer_fetcher(), owning `f` for the device's lifetime.
    void adopt_peer_fetcher(unique< CraftPeerFetcher > f) {
        owned_peer_fetcher_ = std::move(f);
        peer_fetcher_ = owned_peer_fetcher_.get();
    }
    // Catch-up request bounds (docs/craft/resync.md §4.3): at most max_slots dLSNs per fetch_range request, and
    // max_bytes of payload per response. Both are clamped to at least 1, because a zero slot limit would build empty
    // requests forever, and a response always carries at least one slot anyway.
    void set_catch_up_chunk(uint64_t max_bytes, size_t max_slots) {
        std::lock_guard lk{state_mu_};
        catch_up_max_bytes_ = std::max< uint64_t >(max_bytes, 1);
        catch_up_max_slots_ = std::max< size_t >(max_slots, 1);
    }
    // Catch-up retry (docs/craft/resync.md §4.3). A pass that makes no progress is tried again no earlier than a
    // backoff later, starting at k_catch_up_min_backoff and doubling to k_catch_up_max_backoff; progress resets it.
    // After k_catch_up_max_failed_passes passes in a row without progress the runner stops until the next
    // SyncRSCommitLSN, because an unreachable peer must not be polled forever.
    static constexpr std::chrono::milliseconds k_catch_up_min_backoff{100};
    static constexpr std::chrono::milliseconds k_catch_up_max_backoff{5000};
    static constexpr int k_catch_up_max_failed_passes = 10;

    // Test seam: a proposer the device doesn't own (a mock the test keeps), in place of create()'s.
    void set_raft_proposer(CraftRaftProposer* p) { raft_proposer_ = p; }
    // This member became the RAFT leader (the volume's listener): ends a login another leader left unfinished, whose
    // fence would otherwise keep the old session out until the next login (resync.md Case 5). Runs detached.
    void on_become_leader();
    // Whether the cleanup on_become_leader() asked for hasn't finished one attempt yet (each attempt aborts every
    // unfinished login whose fence it finds). A pending joiner leading waits for one before it hands leadership off.
    bool unfinished_login_unattempted() const {
        return unfinished_login_attempted_.load(std::memory_order_acquire) <
            unfinished_login_requested_.load(std::memory_order_acquire);
    }
    // A login is running here (one at a time). A joiner settled with no client that leads one is pending again once its
    // own poll fences it, and keeps leadership until that login ends.
    bool login_running() const { return login_running_.load(std::memory_order_acquire); }
    // HomeBlocks' timer, every second: a login past craft_login_timeout_ms has its waits ended, the proposals
    // (CraftRaftProposer::expire_overdue()) and the journal writes
    // (CraftJournalBackend::expire_overdue()) past their deadline fail, and a checkpoint trigger that didn't checkpoint
    // is tried again (retry_checkpoint()), the journal is reclaimed up to a floor that moved (request_reclaim()), a
    // catch-up whose backoff has passed runs again (retry_catch_up()), and the leader takes the next step for a session
    // its client has gone from (check_lease()): none of these four once the partition faulted (see faulted_).
    void expire_overdue() {
        auto const now = std::chrono::steady_clock::now();
        expire_login_deadline(now);
        try_unfinished_login_cleanup(); // a pending cleanup, until it succeeds
        if (raft_proposer_) raft_proposer_->expire_overdue();
        journal_->expire_overdue();
        if (is_faulted()) return; // its journal and index stay as the fault left them
        retry_checkpoint();
        request_reclaim(); // up to a floor writes and reads raised
        retry_catch_up(now);
        check_lease(now);
    }
    // Ends the proposals in flight (timed_out: they may still commit) and fails every later one, as stop() does. A
    // shutdown calls it before it waits for the requests in flight: one waiting on a proposal without a deadline
    // (craft_raft_propose_timeout_ms = 0) and without a quorum would hold it forever.
    void stop_proposing() {
        if (raft_proposer_) raft_proposer_->stop();
    }

    // Overrides the deadline passed to fetch_from_peer (default mirrors home_blks_config.fbs).
    // Production sets this from HB_DYNAMIC_CONFIG(peer_fetch_timeout_ms) after construction (S8/S9).
    void set_peer_fetch_timeout_ms(uint32_t ms) { peer_fetch_timeout_ms_ = ms; }

    // Wires the HomeStore checkpoint trigger used by apply_sync_rs_commit_lsn's periodic checkpoint
    // (SDSTOR-22888). One checkpoint_trigger_fn_t is shared by every volume's CraftReplDev; tests
    // inject a mock.
    void set_checkpoint_trigger(checkpoint_trigger_fn_t fn) { checkpoint_trigger_ = std::move(fn); }

    // Overrides the commit_lsn delta between checkpoint triggers (default matches
    // sync_rs_commit_lsn_interval's own default of 128, tying checkpoint cadence to the periodic
    // SyncRSCommitLSN cadence). Production sets this from HB_DYNAMIC_CONFIG(sync_rs_commit_lsn_interval)
    // after construction, same pattern as set_peer_fetch_timeout_ms.
    void set_checkpoint_lsn_interval(int64_t n) { checkpoint_lsn_interval_ = n; }

    // Handles this partition's CRAFT RAFT entries. HomeStore does not hold it: the group's listener (created before
    // this device exists) forwards to it.
    homestore::repl_dev_listener& raft_listener() { return raft_listener_; }

    // Stops applying committed RAFT entries: waits out the one being applied and the catch-up runner, and fails the
    // queued ones and any that commit later with operation_canceled, unapplied.
    async_status stop_apply();

    // Stops everything the device runs on its own, before what it works on goes away: the applies (waiting out the one
    // in progress), the catch-up runner and the journal reclaim (waiting out a running one), the checkpoint triggers
    // (waiting out those in flight), the watchdog and the proposer (CraftRaftProposer::stop()). keep_queued, for a
    // shutdown: the queued entries, and any that commit later, stay queued unapplied, for HomeStore's last checkpoint
    // to save with the partition's state; and once the checkpoint triggers in flight are done, a checkpoint takes the
    // durable frontier to commit_lsn, freeing the blocks the slots up to it superseded, which HomeStore's last
    // checkpoint then persists. Otherwise, for a destroy, they fail as in stop_apply(). A second call finds nothing
    // more to stop.
    async_status stop(bool keep_queued);
    // Once this returns no watchdog tick runs: one in progress has finished, and later ones find the watchdog stopped.
    // A tick holds its own reference to the device, so tests call this before dropping theirs.
    void stop_watchdog();
    // Driven by HomeBlocks' CRAFT sweep, on its timer: every watchdog_timeout_ns_/2, runs on_watchdog_tick() on a
    // worker reactor. Each device arming a timer of its own would arm and cancel it on every worker from a worker, a
    // blocking round that hangs when two workers do it at once.
    void tick_watchdog();

    // Restart recovery: restores the durable state (restore_state()), rebuilds the overlay, then queues again the
    // entries the image holds as committed but not applied. Client I/O is rejected (OFFLINE) until it completes; a
    // failure faults the partition for good. No RAFT entry may reach the device before it completes: the volume
    // publishes the device only once recovered, its listener holding the entries meanwhile.
    async_status recover();

    // Persists the durable image, with the entries committed but not yet applied. HomeBlocks' checkpoint step calls it
    // for every CRAFT partition before HomeStore records the checkpoint: the RAFT log replay after a restart starts
    // above that checkpoint, so an entry it covers that isn't applied yet survives only here. A no-op without a store.
    // A partition faulted before or during the save saves nothing, and succeeds once its record is marked faulted
    // (see fault()): a checkpoint fails, which stops the process, only for a save that failed otherwise.
    async_status save_state();

    // The partition is being destroyed: removes its durable state from the store for good. Persists after it fail.
    void destroy_state() {
        if (state_store_) state_store_->destroy();
    }

    // ── snapshot (docs/craft/resync.md, section 4.9) ──

    // The control tuple as of the RAFT entry nuraft is snapshotting, L. nuraft calls create_snapshot() right after
    // committing L, before L + 1. A SyncRSCommitLSN's verdicts and watermark take effect at commit, so S and the Empty
    // verdicts are exactly L's; an InternalLogin applies in queue order, so the session is taken from the last login
    // still queued or being applied, else from the applied state. W is commit_lsn: commit() advances it only once the
    // slots up to it are in the index. Doesn't wait for anything (nuraft's commit thread is blocked meanwhile).
    craft_snapshot::control_tuple capture_snapshot_tuple();
    // This replica's listener calls (on_commit): begun, ended, and the RAFT index of the last one begun. Equal and
    // unchanged across a read of the commit-time state, with that index at or below L: the state read is L's, since no
    // entry past L reached this replica and no commit ran during the read. HomeStore publishes its commit LSN only
    // after the call returns, so that LSN can't tell (CraftGroupListener::capture_snapshot_meta_off_commit()).
    struct CommitCalls {
        uint64_t begun{0};
        uint64_t ended{0};
        int64_t last_lsn{-1};
        bool operator==(CommitCalls const&) const = default;
    };
    CommitCalls commit_calls() const {
        return CommitCalls{commit_calls_begun_.load(), commit_calls_ended_.load(), last_commit_call_lsn_.load()};
    }

    // A snapshot reader's view of this partition: its LBA index and its blocks, read synchronously (nuraft's snapshot
    // thread, never a reactor). The source holds the device. total_lbas: the volume's size in LBAs.
    static unique< craft_snapshot::snapshot_source > make_snapshot_source(shared< CraftReplDev > dev,
                                                                          uint64_t total_lbas);

    // The journal is reclaimed up to here: a snapshot whose W is below it can't be completed from this member's
    // journal (resync.md 4.9, "A stored context can go stale").
    int64_t journal_reclaimed_upto() const {
        std::lock_guard lk{state_mu_};
        return reclaimed_upto_;
    }
    uint32_t lba_size() const { return lba_size_; }

    // ── RAFT log compaction, and the retention cap's rounds (resync.md 4.8, S8; docs/craft/api.md, Retention cap) ──
    // The RAFT index HomeStore should compact this member's log through, claimed for the caller to compact with
    // HomeStore's trigger_snapshot_creation(); nullopt if none is due. In this order:
    //  - Any member, in the retention round committed last (begin_retention_round()): its `through`, unless this
    //    member is behind it, has compacted through it already (it then says so: tend_retention()), or holds a
    //    snapshot pinned below it (RetainFrom: the receiver goes on from the entry after it).
    //  - A leader, for a move's joiner (claim_joiner_trim()).
    //  - A leader whose journal is past the cap (craft_journal_retention_slots) with no round under way: the plan of a
    //    new round. Its cut is the slot the cap would reclaim to (craft_journal_retention_slots below the tail, at most
    //    the newest Sync), its `through` the RAFT index of the first Sync at or above the cut: a member without that
    //    Sync is behind, and once no member's log holds it, can only get a snapshot. The leader compacts its own log
    //    first, then proposes the round (tend_retention()), naming the members it sees behind. Not while a member's
    //    index isn't of this leadership (peer_index_current_locked()): it might be past `through` with slots below the
    //    cut still to fetch, and the cut would pass it. One that was behind in the last round and hasn't replied since
    //    still is: back, it would have replied.
    // A round not complete craft_log_compaction_interval_s x 4 after it committed is replanned. nullopt also when a
    // claimed compaction runs, or the last one ended less than the interval ago. A claim is ended with
    // log_compaction_done(), or drop_log_compaction() if HomeStore isn't asked to compact. HomeBlocks claims every
    // second, and compacts only while craft_log_compaction_enabled and craft_snapshot_enabled: a member behind the log
    // waits for a snapshot.
    std::optional< int64_t >
    claim_log_compaction(std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());
    // Ends a claim HomeStore was asked to compact for. The log may be compacted through `through` from then on, done
    // or not: HomeStore compacts on a snapshot it took that can't be served too, and raised the truncation boundary
    // for the next one nuraft takes. `done`: it took one to serve, at or past `through`, and no claim is made for it
    // again; else one is, after the interval.
    void log_compaction_done(int64_t through, bool done,
                             std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());
    // Ends a claim HomeStore wasn't asked to compact for (shutting down, no thread): claimed again after the interval.
    void drop_log_compaction(std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());
    // Whether a move's compaction waits on a replying member whose index hasn't moved since the election (a peer's
    // index counts only once this leadership moved it): an idle partition appends nothing that would. True at most
    // once an interval, and cleared by the call; the caller then proposes an entry that changes nothing.
    bool take_index_nudge();
    // Whether the RAFT log may be compacted past `raft_idx`, by a compaction that ran or the one a claim runs: a
    // snapshot at that index would be installed and then find no entry after it in this member's log, so the listener
    // serves none (read_snapshot_obj()). A claim keeps the log for a snapshot pinned before it; one pinned after it
    // finds it here.
    bool log_compacted_past(int64_t raft_idx) const;
    // Whether a member a move adds (HomeBlocksImpl::replace_member()) finds this leader's RAFT log compacted through
    // its newest Sync, so that nuraft sends it a snapshot: replaying the log from CreateVolume, it would apply Syncs
    // naming slots every journal reclaimed, or reclaims before it asks, and find them nowhere (resync-plan step 1).
    // True once a compaction asked for `joiner` is done, or if the log holds no Sync past its compaction. Else asks
    // claim_log_compaction() for one and returns false: the move waits for it. A retention round's compaction (above)
    // covers only the members it names behind, and nuraft compacts on its own only far past the size CRAFT's log of
    // control entries grows to.
    bool log_ready_for_joiner(craft::peer_id_t const& joiner);
    // A move adding or removing `joiner` is over (HomeBlocksImpl::replace_member() answered OK): a later move adding it
    // again, after Syncs the compaction for this one didn't reach, compacts again. A new leadership forgets it too.
    void forget_joiner(craft::peer_id_t const& joiner);
    // A move this leader runs is adding `joiner` (HomeBlocksImpl::replace_member(), before it asks HomeStore to add
    // it). nuraft sends a joiner its snapshot before the configuration naming it is in the log: until then it is in
    // neither the replication status nor the configuration, so a pin round can't see or poll it, and holds its pin
    // while one is outside the configuration (joining_outside()). Forgotten with forget_joiner(), once the member is in
    // the configuration (its join is done; the round polls it then), or once older than craft_retain_timeout_s, past
    // which no round holds a pin anyway. Not at a new leadership: HomeBlocks learns of one on a worker, after a move
    // of that leadership may have noted its joiner already, and clearing that would release the joiner's pin.
    void note_joining(craft::peer_id_t const& joiner);
    // `members` as read from `observed`: a member in it is forgotten only if noted before then, so a list read before
    // a remove and re-add (a pin round's, across its poll) doesn't drop the new move's mark.
    std::optional< craft::peer_id_t > joining_outside(std::vector< craft::peer_id_t > const& members,
                                                      std::chrono::steady_clock::time_point observed);

    // ── RetainFrom (resync.md 4.8) ──
    // Pins a transfer's W on this member's journal: nothing at or above it is reclaimed until unpin_retain(), or until
    // the pin is older than craft_retain_timeout_s or holds more than craft_retain_max_slots slots (then it is dropped
    // here, logged, and that transfer may fail: journal space is never traded for it). Idempotent.
    // `entry`: the RetainFrom's log index; a pin already held takes the newer one.
    void pin_retain(int64_t raft_idx, uint32_t digest, int64_t w, int64_t entry = -1);
    // A RetainFrom at log index `entry` rolled back: drops the pin only if that entry took it (-1: whichever did).
    void unpin_retain(int64_t raft_idx, uint32_t digest, int64_t entry = -1);
    // A ReleaseRetain committed at log index `at`: drops the pin only if a RetainFrom before it took it.
    void release_retain(int64_t raft_idx, uint32_t digest, int64_t at);
    std::vector< CraftRetainPin > retain_pins() const;

    // ── owner pins (RetainOwner / ReleaseOwner) ──
    // A member that still needs slots its peers hold (snapshot_receiving()) pins them itself, at its commit_lsn: every
    // member reclaims nothing above an owner pin's W. The pin goes when its owner releases it, once it no longer needs
    // them, or when its owner leaves the group (drop_owner_pin(), from the membership changes every member applies in
    // log order). Never for its age, but each member drops one that holds more than craft_retain_max_slots journal
    // slots (prune_owner_pins_locked()): a pin left behind, or a member stuck receiving, costs at most that much
    // journal. Owner pins outlive leader changes, so the leader's transfer round releases its own pin once each
    // receiver holds one. An owner's RetainOwner appended at log index `entry` (pre-commit): its W holds until the
    // entry commits or rolls back; it decides nothing, since appends may interleave with commits differently on each
    // member. Ignored at or below the owner's committed pin (a replay).
    void pin_owner(boost::uuids::uuid const& owner, int64_t w, int64_t entry);
    // That RetainOwner committed, in log order on every member: it becomes the owner's pin, unless the pin is of it or
    // a later one already (a replay). Whatever the membership.
    void commit_owner_pin(boost::uuids::uuid const& owner, int64_t w, int64_t entry);
    // That RetainOwner rolled back before committing: its W no longer holds.
    void unpin_owner(boost::uuids::uuid const& owner, int64_t entry);
    // A ReleaseOwner of the pin taken at `entry`, committed at `at`: dropped only if no later RetainOwner took it
    // since.
    void release_owner(boost::uuids::uuid const& owner, int64_t entry, int64_t at);
    // The owner left the group: its pin goes, where the configuration no longer lists it.
    void drop_owner_pin(boost::uuids::uuid const& owner);
    std::vector< CraftOwnerPin > owner_pins() const;
    std::optional< CraftOwnerPin > owner_pin(boost::uuids::uuid const& owner) const;
    // Only as its committed RetainOwner decided it: an appended one may still roll back.
    std::optional< CraftOwnerPin > committed_owner_pin(boost::uuids::uuid const& owner) const;
    // This member's side, run every second (HomeBlocksImpl's CRAFT sweep): pins its own slots while it still needs
    // them and has no pin (not again at a W its own pin was pruned at), releases its pin once it doesn't. One proposal
    // at a time; a failed one is tried again at the next sweep. Not while installing: the log is the snapshot's until
    // then.
    void tend_own_pin();
    // The retention cap's side of HomeBlocks' CRAFT sweep, once a second, one proposal at a time (a failed one is tried
    // again at the next sweep):
    //  - any member that compacted its log through the last round's `through` (claim_log_compaction()) says so, with
    //    its commit_lsn (LogCompacted);
    //  - the leader proposes its plan, once it compacted its own log through it and still sees the members it named
    //    behind there (CompactThrough);
    //  - the leader completes the round once every member of the configuration said so, this one included, but the
    //    ones behind it still has evidence of: an index this leadership trusts below `through`, or the last completed
    //    round's (RetentionCut). The cut is at most each such member's commit_lsn: the cap passes only the members a
    //    snapshot brings back.
    void tend_retention();
    // A retention round's entries, decided at commit, in log order: the same on every member. A newer round replaces
    // the last. The cut only rises, and is any member's to take: the leader that proposed it saw the round complete.
    // Not saved: a restart forgets them, but for the ones its log replays (a cut it replays was safe when it committed,
    // and the logs it relied on only compact further); the cap then waits for the next round.
    void begin_retention_round(int64_t entry, CompactThroughEntry const& round);
    void note_log_compacted(LogCompactedEntry const& ack);
    void apply_retention_cut(int64_t round, int64_t cut);
    int64_t retention_cut() const;
    // An election, noted as HomeStore reports it, before on_become_leader() runs (later, on a worker): until it has,
    // the retention rounds plan and cut nothing, as the peer indexes recorded are the last leadership's.
    void note_election() { elections_noted_.fetch_add(1, std::memory_order_acq_rel); }
    // The last completed round's record, and the round under way's entry (-1 if none).
    bool known_behind_for_test(craft::peer_id_t const& m, int64_t through) const {
        std::lock_guard lk{state_mu_};
        return recorded_behind_locked(m, through);
    }
    int64_t retention_round_for_test() const {
        std::lock_guard lk{state_mu_};
        return retention_round_ ? retention_round_->entry : -1;
    }
    // Whether the pin of the snapshot {raft_idx, digest} still holds, after dropping the pins past their age or slot
    // cap: a donor serves the snapshot only while it does.
    bool holds_retain_pin(int64_t raft_idx, uint32_t digest);
    // A donor's read of one snapshot object, admitted as an op is: refused (null) behind an install barrier, and the
    // barrier's drain waits for one in progress, because the read goes through the index and blocks an install
    // replaces. nuraft reads objects outside its server lock, so a read can outlive this member's leadership and meet
    // an install it then receives.
    shared< void > admit_snapshot_read();
    // The leader's side of the round (resync.md 4.8): propose RetainFrom / ReleaseRetain through the group.
    async_status propose_retain(int64_t raft_idx, uint32_t digest, int64_t w);
    async_status propose_release_retain(int64_t raft_idx, uint32_t digest);
    // Validation, after the pin is on every source: true only if this member's journal and every one of `sources`
    // show they still hold slot w + 1, with no reclaim past w running either. A source that doesn't answer gives no
    // evidence: false, as for one that reclaimed past w before it had the pin. Without a peer fetcher (the peer plane,
    // S9, not wired) only this member's journal is checked.
    async_result< bool > sources_hold_above(int64_t w, std::vector< craft::peer_id_t > const& sources,
                                            uint32_t timeout_ms);
    // The members' watermarks, as a non-fencing poll reports them; empty without a peer fetcher.
    // Waits for every member up to timeout_ms (poll_every_member_lsns()), fencing nothing.
    async_result< std::vector< QuorumLsnResponse > > poll_members(uint32_t timeout_ms);
    // ── snapshot install, the receiver's side (resync.md 4.9) ──
    //
    // Called by the group's listener from nuraft's snapshot thread, so they block (sync_get) and never run on a
    // reactor.

    // The exclusive install barrier (requirement 5): admits no new op (login, write, read, keep_alive, fetch,
    // resolution, poll: OFFLINE), pauses the apply queue, then waits out every op, commit, apply, reclaim and
    // checkpoint already running. Then persists the barrier (durable read_gate = k_install_in_progress), so a restart
    // comes back behind it. Returns P, the last_append_lsn after the drain; timed_out (the barrier lowered again) if
    // the drain doesn't finish in time. Raising it again while it is up (a transfer restarted) only returns the current
    // last_append_lsn.
    // `snapshot_idx`: the RAFT index of the snapshot installed, persisted with the barrier (install_raft_idx()).
    result< int64_t > begin_snapshot_install(std::chrono::milliseconds timeout, int64_t snapshot_idx);
    // The barrier on a replica created for an install and not yet published, up in memory only, because it holds
    // nothing to checkpoint or void. The receive record saved before the volume's first record is what makes it
    // durable: a restart that finds that record raises it again here, before recover() requeues anything.
    // begin_snapshot_install() then waits out what was admitted before it and saves it. A no-op while one is up.
    void hold_new_replica_for_install();
    // Installs one region batch: the volume over [start, end) becomes exactly the batch (requirement 2). Verifies the
    // data against its checksums, deletes the range's index entries (their blocks are freed by
    // release_snapshot_frees(), after the region's checkpoint), writes the data to new blocks, commits them and
    // indexes them.
    status install_snapshot_batch(craft_snapshot::region_batch const& b);
    // Frees the blocks the batches installed since the last call replaced. Called after a checkpoint made the new index
    // durable, so a restart can never find the old index pointing at a reused block.
    void release_snapshot_frees();
    // Whether blocks replaced by install_snapshot_batch() wait for release_snapshot_frees(). A batch whose write runs
    // out of space checkpoints and releases them itself, and tries again.
    bool has_snapshot_frees() const {
        std::lock_guard lk{state_mu_};
        return !snapshot_frees_.empty() || !install_delists_.empty(); // install_delists_: a retry of an earlier call's
    }
    // The next `n` allocations of install_snapshot_batch() fail as out of space (a test hook, compiled always because
    // the volume tests that drive an install link the library built without _PRERELEASE).
    void fail_install_allocs_for_test(int n) { install_alloc_failures_.store(n); }
    // Completes the install (requirement 7). Drops the whole journal, rebases the watermarks on the snapshot's (or, for
    // a control-only install, keeps this member's certified prefix), merges the control state, flushes a checkpoint,
    // persists the state with the read gate G (max(W_hi, P), or P for a control-only install), and lifts the barrier.
    // This member's own owner pins stay.
    status complete_snapshot_install(craft_snapshot::snapshot_meta const& meta, int64_t w_hi, int64_t p,
                                     bool control_only);
    // Whether the install barrier is up (also after a restart that found one in progress).
    // Lifts catch_up_held_; after a completed install (`installed`), with a fresh budget and the new tail as target.
    void release_catch_up_hold(bool installed);
    // A forced checkpoint for complete_snapshot_install(): checkpoint_trigger_ if wired, else HomeStore's.
    status checkpoint_for_install();
    bool snapshot_installing() const { return installing_.load(std::memory_order_acquire); }
    // The RAFT index of the snapshot the barrier is for, or of the last install completed (CraftDurableState).
    int64_t install_raft_idx() const {
        std::lock_guard lk{state_mu_};
        return durable_.install_raft_idx;
    }
    // The read gate: reads are NOT_ELIGIBLE while commit_lsn is below it.
    int64_t read_gate() const {
        std::lock_guard lk{state_mu_};
        return read_gate_;
    }
    // The durable read_gate while an install is in progress.
    static constexpr int64_t k_install_in_progress = std::numeric_limits< int64_t >::max();

    // What CraftReplDevSnapshotSource reads (see make_snapshot_source()). The bound a snapshot's W_hi takes: the tail,
    // or an unreached read gate above it.
    int64_t snapshot_last_append_lsn() const;
    // snapshot_source::free_epoch(): moves before free_blocks() frees anything.
    uint64_t blocks_freed_epoch() const { return blocks_freed_epoch_.load(std::memory_order_acquire); }
    std::optional< std::vector< craft_snapshot::index_entry > > snapshot_read_index(lba_t start, lba_t end);
    bool snapshot_read_blocks(homestore::blk_id const& blocks, uint8_t* buf);

#ifdef _PRERELEASE
    // Seeds partition watermarks and the missing set directly, bypassing write().
    // Only compiled when _PRERELEASE is defined; never present in production binaries.
    void seed_lsns(int64_t last_append, std::initializer_list< int64_t > missing = {});
    // Verdicts lsn Empty, as a committed Sync's verdict does: the slot is resolved, no longer missing.
    void mark_empty_for_test(int64_t lsn) {
        std::lock_guard lk{state_mu_};
        empty_lsns_.insert(lsn);
        missing_lsns_.erase(lsn);
    }
    // Seeds commit_lsn, raising last_append_lsn to it and dropping missing slots at or below it, so the state stays
    // reachable (seed_lsns only touches last_append and missing).
    void seed_commit_lsn(int64_t commit);
    // The Syncs claim_log_compaction() keeps, as {watermark, RAFT index}, front first.
    std::vector< std::pair< int64_t, int64_t > > sync_marks_for_test() const {
        std::lock_guard lk{state_mu_};
        std::vector< std::pair< int64_t, int64_t > > marks;
        for (auto const& m : sync_marks_)
            marks.emplace_back(m.watermark, m.raft_idx);
        return marks;
    }
    // The journal's record of slot lsn.
    async_result< JournalSlot > journal_slot_for_test(int64_t lsn) { return journal_->read_slot(lsn); }
    // Seeds the Empty-verdict set and removes those LSNs from missing_lsns_ (resolving any gap they
    // represented). Replaces any prior seeded empties. apply_sync_rs_commit_lsn (S5) must do the same.
    void seed_empty(std::initializer_list< int64_t > empty);
    // Seeds the session term so tests can exercise write() with a non-zero term without a full login. Raises the login
    // fence with it, as a committed and applied login would.
    void seed_term(uint64_t term);
    // Marks lsn as having a journal write in flight, as write() does while its write is outstanding.
    void seed_in_flight(int64_t lsn);
    // Lands a seeded in-flight write: releases its claim as the write would, waking any drain.
    void release_in_flight(int64_t lsn) { release_slot_write(lsn); }

    // Test seam for commit(): runs the same apply-one-slot algorithm, but the index write/delete
    // operations are injected rather than routed through indx_tbl_, so tests can exercise commit()'s
    // logic (in-order apply, stall at a gap, Empty-slot skip, overlay retirement) against a fake
    // index instead of a real VolumeIndexTable.
    async_result< int64_t > commit_with(int64_t upto_lsn, write_index_fn_t write_fn, delete_index_fn_t delete_fn);
    // Has the device's own commits (a Sync's advance, write()'s piggyback) apply to these index operations, as they
    // would to a volume's index, in a fixture that has none.
    void use_test_index(write_index_fn_t write_fn, delete_index_fn_t delete_fn);

    // Test seam for read(): runs the same read algorithm, but the index read operation is injected
    // rather than routed through indx_tbl_, so tests can exercise read()'s logic (index/overlay merge,
    // horizon clamp, checksum verification, read-time all-zero collapse) against a fake index instead
    // of a real VolumeIndexTable. With a term, it reads as that session's read() does.
    async_result< craft::read_result > read_with(int64_t read_lsn, uint64_t addr, uint64_t len, sisl::sg_list dest,
                                                 read_index_fn_t read_fn,
                                                 std::optional< uint64_t > term = std::nullopt);

    // Test seam for the restart's hold_superseded_blocks(), over a fake index.
    // A coroutine, so read_fn lives in its frame while the scan that uses it runs. Out of line: an inline coroutine is
    // emitted wherever the header is, and some test binaries don't link this class.
    async_status hold_superseded_blocks_with(read_index_fn_t read_fn);
    // The superseded blocks waiting to be freed (deferred_frees_).
    size_t held_block_count() const {
        std::lock_guard lk{state_mu_};
        return deferred_frees_.size();
    }
    // The journalled data records whose blocks journal_blocks_ knows.
    size_t journal_block_record_count() const {
        std::lock_guard lk{state_mu_};
        return journal_block_keys_.size();
    }

    // Test-only observability for the watchdog: counts ticks that found the session stale, on any member
    // (counted before the leader check, so it's independent of whether a CraftRaftProposer is wired).
    int watchdog_fire_count() const { return watchdog_fire_count_; }

    // Overrides the periodic SyncRSCommitLSN cadence read from sync_rs_commit_lsn_interval at construction.
    void set_sync_lsn_interval(int64_t n) { sync_lsn_interval_ = n; }

    // Overrides the missing_lsns_ capacity, so tests can reach it without millions of entries.
    void set_max_missing_lsns(size_t n) { max_missing_lsns_ = n; }

    // The watermark mutex, so a test that isn't a friend can hold it the way a login does.
    AsyncMutex& watermark_mutex() { return watermark_mu_; }

    // A committed InternalLogout ended the applied session (logged_out_term_).
    bool logged_out() const {
        std::lock_guard lk{state_mu_};
        return logged_out_locked();
    }
    uint64_t logged_out_term() const {
        std::lock_guard lk{state_mu_};
        return logged_out_term_;
    }
    // Ends the unfinished-login cleanup's backoff, as if it had passed: the timer's next call retries at once.
    void end_unfinished_login_backoff() {
        std::lock_guard lk{state_mu_};
        unfinished_login_retry_at_ = {};
    }

    // The lease (check_lease()) as if `by` more had passed: since the client's last op (here, and as this member
    // reports it to a leader's poll), since this member became the leader, and of a detached step's backoff. A client
    // never heard from here stays so.
    void age_lease(std::chrono::nanoseconds by) {
        auto const ticks = std::chrono::duration_cast< std::chrono::steady_clock::duration >(by).count();
        for (auto at = lease_contact_ns_.load(std::memory_order_relaxed);
             at != 0 && !lease_contact_ns_.compare_exchange_weak(at, at - ticks, std::memory_order_relaxed);) {}
        leader_since_ns_.fetch_sub(ticks, std::memory_order_relaxed);
        std::lock_guard lk{state_mu_};
        detached_retry_at_ns_ -= ticks;
    }
    // A detached step (check_lease()) is running.
    bool detached_running() const {
        std::lock_guard lk{state_mu_};
        return detached_running_;
    }

    // The commit mutex, so a test can hold a Sync's apply in its commit advance (advance_commit_for_sync()).
    AsyncMutex& commit_mutex() { return commit_mu_; }

    // When the catch-up runner's next retry is due (nullopt: none is pending), and whether a runner is active.
    std::optional< std::chrono::steady_clock::time_point > catch_up_retry_at() const {
        std::lock_guard lk{state_mu_};
        return catch_up_retry_at_;
    }
    bool catch_up_running() const {
        std::lock_guard lk{state_mu_};
        return catch_up_running_;
    }
    // Ends the catch-up backoff, as if it had passed: the timer's next call retries at once.
    void end_catch_up_backoff() {
        std::lock_guard lk{state_mu_};
        if (catch_up_retry_at_) catch_up_retry_at_ = std::chrono::steady_clock::time_point{};
    }

    // Highest watermark a committed append() proposed, or -1.
    int64_t last_proposed_sync_lsn() const {
        std::lock_guard lk{state_mu_};
        return last_proposed_sync_lsn_;
    }

    // Highest watermark of a SyncRSCommitLSN committed here, or -1.
    int64_t applied_sync_lsn() const {
        std::lock_guard lk{state_mu_};
        return applied_sync_lsn_;
    }

    // Highest commit_lsn the current session has piggybacked, or -1.
    int64_t client_commit_lsn() const {
        std::lock_guard lk{state_mu_};
        return client_commit_lsn_;
    }

    std::optional< CommitStop > last_commit_stop() const {
        std::lock_guard lk{state_mu_};
        return last_commit_stop_;
    }

    bool overlay_has_extent(int64_t lsn) const {
        std::lock_guard lk{overlay_mu_};
        return overlay_extent_.contains(lsn);
    }

    // Slots the journal reclaim stays below until a committed Sync's apply frees them (awaiting_free_).
    size_t awaiting_free_count() const {
        std::lock_guard lk{state_mu_};
        return awaiting_free_.size();
    }

    // Holds the apply queue: committed entries still make their commit-time effects, but none applies until
    // resume_apply(). Lets a test observe an entry between its commit and its apply.
    void pause_apply();
    void resume_apply();

    // Checks the invariants that hold whenever no operation or apply is running; returns one line per violation.
    // Every CRAFT test fixture checks it in TearDown().
    std::vector< std::string > invariant_violations();

    // The durable image as last handed to the state store, or about to be.
    CraftDurableState durable_state() const {
        std::lock_guard lk{state_mu_};
        return durable_;
    }

    // Returns the highest lsn among lba's overlay versions, or -1 if lba has none.
    int64_t overlay_lsn_for(lba_t lba) const {
        std::lock_guard lk{overlay_mu_};
        auto it = overlay_.find(lba);
        return it == overlay_.end() ? -1 : it->second.rbegin()->first;
    }

    // Test seam that exercises the EXACT production restart path (raft_listener_ is otherwise private
    // and only ever invoked by HomeStore itself), so a test can verify write()/read()/keep_alive() all
    // reject with OFFLINE while recovering_ is set, and succeed again once rebuild_overlay() completes.
    void trigger_on_restart() { raft_listener_.on_restart(); }

    // Test-only observability for the SDSTOR-22905 restart-recovery gate (see recovering_'s doc
    // comment): true from the moment recovery starts until recover() completes successfully (see
    // is_faulted() for the failure outcome instead).
    bool is_recovering() const { return recovering_.load(std::memory_order_acquire); }

    // Faults the partition, as a failure would.
    void fault_for_test() { fault(); }
    // An op admitted before a barrier went up, still running: the barrier's drain waits for it.
    void add_active_ops_for_test(int64_t n) { active_ops_.fetch_add(n); }
#endif

private:
    // ── RAFT listener ──────────────────────────────────────────────────────
    //
    // Handles the two CRAFT RAFT entry types (SyncRSCommitLSN, InternalLogin).
    // All other HomeStore callbacks are no-ops for this backend.

    class CraftRaftListener : public homestore::repl_dev_listener {
    public:
        explicit CraftRaftListener(CraftReplDev* owner) : owner_{owner} {}

        // Validates the entry and queues it on the device's apply queue (see PendingApply).
        void on_commit(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                       std::vector< homestore::multi_blk_id > const& blkids,
                       cintrusive< homestore::repl_req_ctx >& ctx) override;
        // on_commit()'s work, between its counts (commit_calls()).
        void commit_entry(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                          cintrusive< homestore::repl_req_ctx >& ctx);

        // ── no-ops ────────────────────────────────────────────────────────
        // repl_dev::propose() reports its failures to its caller, never here.
        void on_error(homestore::ReplServiceError, const sisl::blob&, const sisl::blob&,
                      cintrusive< homestore::repl_req_ctx >&) override {}
        bool on_pre_commit(int64_t, const sisl::blob&, const sisl::blob&,
                           cintrusive< homestore::repl_req_ctx >&) override {
            return true;
        }
        homestore::result< homestore::blk_alloc_hints >
        get_blk_alloc_hints(sisl::blob const&, uint32_t, cintrusive< homestore::repl_req_ctx >&) override {
            return homestore::blk_alloc_hints{};
        }
        void on_destroy(const homestore::group_id_t&) override {}
        void on_start_replace_member(const std::string&, const homestore::replica_member_info&,
                                     const homestore::replica_member_info&, homestore::trace_id_t) override {}
        void on_complete_replace_member(const std::string&, const homestore::replica_member_info&,
                                        const homestore::replica_member_info&, homestore::trace_id_t) override {}
        void on_clean_replace_member_task(const std::string&, const homestore::replica_member_info&,
                                          const homestore::replica_member_info&, homestore::trace_id_t) override {}
        void on_remove_member(const homestore::replica_id_t&, homestore::trace_id_t) override {}
        void on_rollback(int64_t lsn, const sisl::blob& header, const sisl::blob& key,
                         cintrusive< homestore::repl_req_ctx >& ctx) override;
        // Starts restart recovery (recover()) fire-and-forget (defined out-of-line in the .cpp -- needs
        // coro_helpers.hpp's detail::detach, which this header does not include).
        void on_restart() override;
        homestore::async_status create_snapshot(std::shared_ptr< homestore::snapshot_context >) override {
            co_return homestore::ok();
        }
        bool apply_snapshot(std::shared_ptr< homestore::snapshot_context >) override { return true; }
        std::shared_ptr< homestore::snapshot_context > last_snapshot() override { return nullptr; }
        int read_snapshot_obj(std::shared_ptr< homestore::snapshot_context >,
                              std::shared_ptr< homestore::snapshot_obj >) override {
            return 0;
        }
        void write_snapshot_obj(std::shared_ptr< homestore::snapshot_context >,
                                std::shared_ptr< homestore::snapshot_obj >) override {}
        void free_user_snp_ctx(void*&) override {}
        void on_no_space_left(homestore::repl_lsn_t, sisl::blob const&) override {}
        void notify_committed_lsn(int64_t) override {}
        void on_config_rollback(int64_t) override {}

    private:
        // Back-pointer to the owning CraftReplDev -- raft_listener_ is a value member of CraftReplDev
        // (see its declaration below), so this can never dangle
        CraftReplDev* owner_;
    };

    // LEADER-only (S5 / SDSTOR-22907). Resolves every slot <= upto not yet confirmed present or Empty by
    // THIS leader: a known gap in missing_lsns_, or a slot beyond this leader's own last_append_lsn that
    // upto reaches past (never even opened as a gap -- e.g. a client Resolve naming a dLSN this leader
    // never itself received, or a login rs_commit_lsn that is the QUORUM's max, not this replica's own).
    // For each: fetch from the quorum; any responding member reporting is_empty=true wins that slot; a
    // slot no responding member reports data or Empty for is quorum-lacks-evidence, minted fresh as Empty;
    // a slot some responding member has real data for is written into this leader's own journal so it can
    // also correctly serve fetch_data() to others.
    //
    // A fresh Empty verdict needs quorum-lacks evidence: this leader plus enough distinct other voters to make
    // a majority of CraftRaftProposer::voters() (see VoterTally). An Empty inherited from a responder's prior
    // verdict needs no count.
    //
    // Returns the slots <= upto now verdicted Empty (freshly minted or inherited), and the ones left
    // unresolved: too few responders to mint Empty, or a local journal write that failed after the
    // fetch. append() never proposes past the first unresolved slot.
    //
    // Fails closed (no partial resolution) if peer_fetcher_ / raft_proposer_ is unset or the broadcast
    // itself fails outright -- unlike apply_sync_rs_commit_lsn's own peer_fetcher_==nullptr case (a
    // replica's own best-effort, non-gating catch-up), this method exists to gate a RAFT proposal, so an
    // inability to consult the quorum at all must surface as an error, never be silently swallowed.
    // Leadership and term are re-checked once the fetch returns, before any local write: NOT_LEADER /
    // STALE_TERM with nothing mutated if either changed during the await.
    struct PreResolution {
        std::vector< int64_t > empty_slots;
        std::vector< int64_t > unresolved;
    };
    // term: the session the round belongs to (STALE_TERM if state_.term differs, at entry or later).
    // counted_lackers, if set, are the only members whose lack counts toward a fresh Empty; every responder still
    // supplies data and committed Empty verdicts. Login sets it to the members its poll quiesced: one it didn't could
    // still ack an old-session write to a slot after reporting it lacks it. Set, a fetch with no usable reply fails
    // NO_QUORUM rather than not_supported.
    async_result< PreResolution >
    // `expired`, if given, is a login's deadline test: once it holds no further slot is claimed (timed_out). A test
    // rather than the canceller, because the canceller is set only by the 1 s sweep, and a login past its deadline
    // must not keep starting slot I/O until then.
    pre_resolve_slots(int64_t upto, uint64_t term,
                      std::optional< std::vector< craft::peer_id_t > > counted_lackers = std::nullopt,
                      std::function< bool() > const& expired = {});

    // Login step 1, leader-only: quiesces this member's writes at or below `term` (the latest committed session
    // term), then polls every other member with the same fence and waits for all of them up to the poll timeout.
    // Fails STALE_TERM if any member is already past `term`, and NO_QUORUM unless this member and the counted voters
    // are a majority.
    struct LoginPoll {
        int64_t rs_commit_lsn{-1}; // max last_append_lsn over this member and every responder
        // The members that replied, so are quiesced (not this one), learners included: quorum coverage counts voters
        // (VoterTally), not quiesced.size().
        std::vector< craft::peer_id_t > quiesced{};
    };
    // `expired`, if given, is the login's deadline test: checked once this member's fence is durable, before the
    // broadcast, because a slow persist can outlast the deadline and the broadcast would fence every member for a login
    // nobody waits for. `fenced`, if given, is set once this member's fence is raised, because only a login that
    // raised a fence may abort its term: an abort for a term it never fenced could end another leader's login at it.
    async_result< LoginPoll > login_poll(uint64_t term, uint64_t new_term, std::function< bool() > const& expired = {},
                                         bool* fenced = nullptr);

    // Login step 2, leader-only: waits for this member's writes still in flight (the poll quiesced them, so each lands
    // published), then resolves every slot this member lacks up to rs_commit_lsn, holes below its own
    // last_append_lsn included, counting only the quiesced members' lacks. All or nothing: the watermark is fixed by
    // the poll, so any slot left unresolved fails NO_QUORUM before anything is proposed; a partition that is or becomes
    // faulted fails INTERNAL_ERROR. Returns the Empty verdicts the login's SyncRSCommitLSN carries.
    // `cancel`, if given, is the login deadline's: it ends the wait for the writes in flight (timed_out). `expired`,
    // if given, is the login's deadline test, passed on to pre_resolve_slots().
    async_result< std::vector< int64_t > > login_resolve(int64_t rs_commit_lsn, uint64_t term,
                                                         std::vector< craft::peer_id_t > quiesced,
                                                         Canceller* cancel = nullptr,
                                                         std::function< bool() > const& expired = {});

    // Login step 3, leader-only, under watermark_mu_ (`lock` is the proof): proposes SyncRSCommitLSN{rs_commit_lsn,
    // the new client's token, the step-2 verdicts} and waits for the leader to apply it, then checks the leader is
    // exactly at rs_commit_lsn. Always proposes, even if rs_commit_lsn is already covered. Never waits for a commit
    // run. Fails NO_QUORUM if the leader isn't exactly at rs_commit_lsn afterwards (it holds a slot past it after a
    // late Sync, or a slot is still missing), STALE_TERM if a login replaced the session meanwhile, INTERNAL_ERROR if
    // the partition is or becomes faulted, and otherwise with propose_entry()'s error (NOT_LEADER, timed_out, ...).
    // `login_term`, the login attempt's new term, rides the Sync, so it is rejected at commit if that attempt was
    // aborted meanwhile (its verdicts rest on the fence the abort lifted).
    async_status login_sync(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                            std::vector< int64_t > empty_slots, uint64_t term, uint64_t login_term = 0);

    // Login step 4, leader-only, under watermark_mu_: proposes InternalLogin{the new client's token, term + 1,
    // rs_commit_lsn} and waits for it to apply, which installs the new session. term is the session the login
    // replaces. Fails STALE_TERM if that session is already gone, an earlier InternalLogin took term + 1 first, or a
    // newer one has already committed behind it, NO_QUORUM if a Sync committed ahead of it moved the watermark past
    // rs_commit_lsn (another leader's, after a leadership change), INTERNAL_ERROR if the partition is or becomes
    // faulted, and otherwise with propose_entry()'s error (NOT_LEADER, timed_out: the entry may still commit, ...).
    async_status login_install(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                               uint64_t term, uint64_t new_term);
    // The term a login replacing session `term` takes: above every session, fence and aborted login this member knows
    // of (resync.md §4.6 phase 0), and above any fence a poll found on another member.
    uint64_t next_login_term_locked(uint64_t term) const {
        return std::max({term, login_fence_term_, fence_term_, aborted_upto_, seen_fence_term_}) + 1;
    }
    // Proposes LoginAborted{term} and waits for it to apply. Best effort: a login that gives up after its poll calls it
    // and returns its own error whatever this returns.
    // `own`: the abort of a login this member led, which may be proposed from a follower too (forwarded), because only
    // this member knows that login fenced members. Any other abort is the leader's alone (propose_entry()).
    async_status propose_login_aborted(AsyncMutex::Lock const& lock, uint64_t client_token, uint64_t session_term,
                                       uint64_t aborted_term, bool own = false);
    // login()'s steps, once it is the one login running here; `cancel` is its deadline's. A stand-in replaces only the
    // logged-out session it was chosen for (STALE_TERM otherwise): a client that logged in meanwhile keeps its session,
    // and a session that replaced the chosen one is left to the next tick (check_lease()).
    async_result< craft::LoginResult > run_login(uint64_t client_token, Canceller& cancel,
                                                 std::optional< std::chrono::steady_clock::time_point > deadline,
                                                 std::optional< uint64_t > stand_in = std::nullopt);
    // on_become_leader()'s work: once this member can serve and is caught up, polls every member without fencing and
    // proposes LoginAborted for the highest fence above its session, unless a login of its own is running.
    // `cancel` is stop()'s: it ends the waits.
    async_status abort_unfinished_login(Canceller& cancel);

    // Proposes SyncRSCommitLSN{rs_commit_lsn, client_token, session term, empty_slots} through propose_entry() and
    // raises last_proposed_sync_lsn_ once it has applied. The caller holds watermark_mu_ (`lock`): append() and
    // login_sync().
    async_status propose_sync(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                              std::vector< int64_t > const& empty_slots, uint64_t term, uint64_t login_term = 0);

    // Proposes an entry of `type` with `key` and waits for it to commit and apply, re-checking leadership and session
    // `term` first: fails NOT_LEADER or STALE_TERM without proposing, or with the proposal's error (the apply's, once
    // it has applied). The caller holds watermark_mu_ (`lock`) and logs a failure.
    // Sets login_proposal_deadline_ to now + craft_login_timeout_ms for the caller's scope, then clears it: the
    // cleanup's proposals and a login's abort need a bound of their own, because with craft_raft_propose_timeout_ms 0 a
    // proposal without quorum would otherwise hold watermark_mu_ forever. The caller holds watermark_mu_.
    struct LoginProposalDeadline {
        CraftReplDev* dev;
        explicit LoginProposalDeadline(CraftReplDev* d);
        ~LoginProposalDeadline() { dev->login_proposal_deadline_.reset(); }
    };
    // `forward`: proposed on a follower too (propose() forwards it), for a login's own abort only.
    async_status propose_entry(AsyncMutex::Lock const& lock, CraftEntryType type, std::vector< uint8_t >& key,
                               uint64_t term, bool forward = false);

    // Watchdog trigger body: polls the quorum's LSNs and append()s up to min(max(last_append),
    // client_commit_lsn_) if that's past what was last proposed. Leader-only; detached from
    // on_watchdog_tick().
    async_status watchdog_sync();

    // Periodic trigger: every sync_lsn_interval_ appended LSNs, detaches
    // append(min(last_append_lsn, client_commit_lsn_)) if that's past what was last proposed.
    // Leader-only; called from write()'s post-flight.
    void maybe_trigger_periodic_sync();

    // ── RAFT apply queue ──
    // Committed entries apply one at a time, in log order, each fully (catch-up included) before the next starts.
    // on_commit() validates and queues; a SyncRSCommitLSN's state change (its verdicts and watermarks) is made there
    // too, also in log order, so its fences take effect at commit rather than when the queue reaches it. The drainer
    // starts inline in on_commit() and runs until the queue empties. The queue is unbounded: on a follower whose
    // catch-up keeps timing out, later entries pile up behind it.
    struct PendingApply {
        int64_t lsn{-1};
        CraftEntryType type{};
        int64_t rs_commit_lsn{-1}; // SyncRSCommitLSN, InternalLogin
        uint64_t client_token{0};
        // Slots whose blocks the apply frees. SyncRSCommitLSN: held slots its verdicts voided. InternalLogin: journaled
        // slots its truncation dropped.
        std::vector< int64_t > to_free{};
        // InternalLogin: its new term. SyncRSCommitLSN: the session it was proposed in.
        uint64_t term{0};
        uint64_t login_term{0}; // SyncRSCommitLSN: the login attempt's term, for a login's Sync (decided at commit)
        intrusive< homestore::repl_req_ctx > ctx{}; // this member's own proposal, if any; completed once applied
        std::vector< int64_t > empty_slots{};       // SyncRSCommitLSN: its verdicts (CraftPendingEntry::empty_slots)

        // As the durable image holds it (CraftDurableState::pending).
        CraftPendingEntry as_pending() const {
            return CraftPendingEntry{.raft_idx = lsn,
                                     .type = type,
                                     .rs_commit_lsn = rs_commit_lsn,
                                     .client_token = client_token,
                                     .term = term,
                                     .to_free = to_free,
                                     .empty_slots = empty_slots,
                                     .login_term = login_term};
        }
    };
    // Admits a committed entry: unless the queue is stopped, makes its commit-time effects (a Sync's state change from
    // empty_slots, or its rejection if a committed login replaced its session; a newer InternalLogin's write fence and
    // truncation, or its rejection if a committed Sync is past its watermark) and queues the rest. Under apply_mu_, so
    // once stop_apply() has run, nothing changes.
    // `replay`: one held during an install, decided now (see install_held_): the front of install_held_, which this
    // takes off the list as it decides it, or one stop_apply() has dropped meanwhile, which is left alone.
    void enqueue_apply(PendingApply entry, std::vector< int64_t > const& empty_slots = {}, bool replay = false);
    // Decides the entries held during an install, in log order, on the state it left (or the one a lowered barrier
    // kept), then stops holding.
    void release_install_held_commits();
    std::optional< PendingApply > next_apply();
    // login(): resumes once a login at `term` or newer has applied here (state_.term >= term), or a LoginAborted for
    // it has (aborted_upto_ >= term). Fails INTERNAL_ERROR on a faulted partition, operation_canceled once the queue is
    // stopped, and timed_out if `cancel` ends the wait (the login deadline).
    async_status wait_login_applied(uint64_t term, Canceller& cancel);
    // Resumes the login waiters to re-check (after an InternalLogin applies, the queue goes idle, or it stops). Call it
    // without apply_mu_. Each waiter comes off the list just before it resumes, and one pass runs at a time, as in
    // release_slot_write(): a login resumed first may destroy another still waiting, whose guard then takes it off the
    // list, so nothing resumes its destroyed frame.
    void wake_login_waiters();
    std::vector< std::shared_ptr< sisl::async::value_awaitable< bool > > > login_apply_waiters_; // apply_mu_
    bool waking_logins_{false};     // apply_mu_: a wake_login_waiters() pass is running
    bool wake_logins_again_{false}; // apply_mu_: another wake came in meanwhile; the running pass does one more
    async_status drain_apply();
    async_status apply_one(PendingApply const& entry);

    std::mutex apply_mu_;
    std::deque< PendingApply > apply_queue_; // guarded by apply_mu_
    bool apply_running_{false};              // guarded by apply_mu_: a drainer is active
    bool apply_stopped_{false};              // guarded by apply_mu_
    bool apply_paused_{false};               // guarded by apply_mu_; set by stop(keep_queued) and pause_apply()
    // Behind an install barrier, the entries that commit are held here, undecided, until the install completes (or the
    // barrier is lowered): their commit-time rules (a login's fence, a logout's or a Sync's session check) are decided
    // against the control state, which the snapshot's tuple replaces or merges into. Decided before, a logout of the
    // snapshot's newer session would be rejected against the old one, and that client stay active. Durable: the image
    // holds them as held pending entries (CraftPendingEntry::held), because HomeStore's log replay skips the entries a
    // checkpoint covers, and a checkpoint can cover them. Each leaves the list in the same apply_mu_ section that
    // decides it (enqueue_apply() with `replay`), so an image holds it either held or decided, never neither.
    // Guarded by apply_mu_.
    struct InstallHeldCommit {
        PendingApply entry;
        std::vector< int64_t > empty_slots;

        // As the durable image holds it: undecided, with its payload's verdicts.
        CraftPendingEntry as_pending() const {
            auto p = entry.as_pending();
            p.to_free.clear();
            p.empty_slots = empty_slots;
            p.held = true;
            return p;
        }
    };
    bool holding_for_install_{false};
    std::deque< InstallHeldCommit > install_held_;
    bool apply_idle_wanted_{false}; // guarded by apply_mu_: stop_apply() is waiting on apply_idle_
    sisl::async::value_awaitable< bool > apply_idle_;
    // RAFT entries at or below this were applied before the restart, or are queued again from the restored image: the
    // log replay delivers some of them again, and they are skipped. Guarded by apply_mu_; -1 = nothing restored.
    int64_t restored_raft_idx_{-1};
    // The entry being applied, until the image records it as applied: an image taken meanwhile holds it as pending.
    // Guarded by apply_mu_.
    std::optional< CraftPendingEntry > applying_;

    // A SyncRSCommitLSN's state change, made at commit: the range and index checks, its Empty verdicts (their slots
    // stop being readable now), the newly spanned missing range, last_append_lsn and applied_sync_lsn_. Returns the
    // held slots its verdicts voided, whose blocks finish_sync_rs_commit_lsn() frees. A verdict for an indexed slot
    // faults the partition and sets fault_pending: the caller then marks the record (fault()) once it has released its
    // locks.
    result< std::vector< int64_t > >
    install_sync_rs_commit_lsn(int64_t rs_commit_lsn, std::vector< int64_t > const& empty_slots, bool& fault_pending);
    // Its I/O, run by the apply queue: frees the voided slots' blocks, hands the slots still missing at or below
    // rs_commit_lsn to the catch-up runner (request_catch_up()), and advances commit_lsn through commit(), which
    // applies each slot it passes to the index.
    async_status finish_sync_rs_commit_lsn(int64_t rs_commit_lsn, uint64_t client_token,
                                           std::vector< int64_t > to_free);

    // ── follower catch-up (docs/craft/resync.md §4.3) ──
    // One runner per partition fetches the slots still missing at or below catch_up_target_ (the highest applied Sync
    // watermark) and installs them, off the apply queue, because a slow or unreachable peer must not hold back the
    // logins and Syncs queued behind a Sync. A Sync's apply raises the target and starts the runner if none is active
    // or waiting out a backoff; a runner already active picks the raised target up before it stops. Its fills are safe
    // without the queue's ordering: each slot is at or below a committed Sync's watermark, which no later login can
    // drop (a login below one is rejected at commit), and it claims each slot as write() does, so a login's drain
    // waits for an install in progress.
    void request_catch_up(int64_t target);
    // Starts the runner if its backoff (catch_up_retry_at_) has passed by `now`. Called by expire_overdue(), because
    // iomgr's one-shot timers can't carry a per-partition delay: HomeBlocks' recurring 1 s timer sweeps it instead.
    void retry_catch_up(std::chrono::steady_clock::time_point now);
    async_status run_catch_up();
    // Starts run_catch_up() through the journal backend's spawn(), off the caller (the apply queue).
    void start_catch_up_runner();
    // A runner that couldn't start, or threw past its handlers: clears catch_up_running_ and resumes a waiting stop().
    void abandon_catch_up_run();
    // One pass over `ranges` (the missing slots at or below the target): fetch_range requests of at most
    // catch_up_max_slots_ slots, each followed through its continuation, every returned slot installed. Returns how
    // many slots were resolved; fails only once the partition has faulted.
    async_result< size_t > catch_up_pass(std::vector< LsnRange > ranges);
    // Installs one fetched slot. True if the slot is resolved afterwards (installed, Empty, or already held), false if
    // it is still missing (a local alloc or write failure, or a client write still owns it); fails, having faulted the
    // partition, on a journal write that timed out or blocks that can't be committed, as write() does.
    async_result< bool > install_fetched_slot(JournalSlot& slot);
    // stop(): no runner starts anymore and no retry is pending (refuse_catch_up()), and the active one is waited for.
    void refuse_catch_up();
    sisl::async::task< void > stop_catch_up();
    // Both halves back to back, for tests that apply a Sync without the queue.
    async_status apply_sync_rs_commit_lsn(int64_t rs_commit_lsn, uint64_t client_token,
                                          std::vector< int64_t > empty_slots);
    // What truncate_tail_locked() dropped: the journaled slots, whose blocks the caller frees.
    struct TailTruncation {
        std::vector< int64_t > slots;
    };
    // truncate()'s state change, under state_mu_: InternalLogin's at its commit, so it lands in log order before a
    // later Sync's install. Also marks writes in flight above lsn in truncated_in_flight_. Fails with
    // invalid_argument, changing nothing, below a slot already indexed or being indexed. Install cleanup may bypass
    // this guard only while the install barrier is up, to repeat a truncation after a failed completion save.
    result< TailTruncation > truncate_tail_locked(int64_t lsn, bool install_cleanup = false);
    // truncate()'s I/O, after truncate_tail_locked(): waits for writes in flight and frees the dropped slots (to_free).
    // `who` prefixes its logs.
    async_status finish_tail_truncation(std::vector< int64_t > const& to_free, std::string_view who);
    // Frees each slot's blocks; a failure is logged, and the blocks leak.
    sisl::async::task< void > free_slots(std::vector< int64_t > const& lsns, std::string_view who);
    // InternalLogin's apply, run by the apply queue: makes the new session durable, then finish_tail_truncation() for
    // what its commit dropped (to_free), then admits the session. STALE_TERM if the entry's term isn't newer, and it
    // was ignored.
    async_status apply_internal_login(uint64_t client_token, uint64_t term, std::vector< int64_t > const& to_free);

    // Advance commit_lsn toward upto_lsn by applying each committable slot to the index (internal
    // helper; never a wire op -- there is no standalone commit verb on the CRAFT wire). Stalls
    // (returns without reaching upto_lsn) at the first gap in missing_lsns_ -- not an error, just the
    // achieved commit_lsn. At most one run is ever active at a time (commit_mu_); a concurrent
    // caller is a safe no-op since the in-flight run covers the same ground and every subsequent
    // write()/keep_alive() retries the advance. Callers: write()'s post-flight piggyback (best-effort,
    // every outcome including real errors is ignored) and keep_alive() (propagates real errors, since
    // advancing the frontier is its entire purpose -- a stall is still not an error there either).
    // Without an index (write-path-only tests) it applies nothing and leaves commit_lsn where it is.
    async_result< int64_t > commit(int64_t upto_lsn);

    // A SyncRSCommitLSN apply's commit advance up to rs_commit_lsn: waits for a running commit (commit_mu_), then runs
    // its own through commit_impl(), so each slot it steps over reaches the index. Best effort: an indexing failure
    // stops it just below the failing slot, logged, and the apply still succeeds (index_failed, if given, is set).
    // Fails INTERNAL_ERROR if the partition faults before or during the run. Returns at once if commit_lsn has already
    // reached rs_commit_lsn.
    async_status advance_commit_for_sync(int64_t rs_commit_lsn, bool* index_failed = nullptr);
    // commit_impl() for every caller: records a failed run's stop in last_commit_stop_ (and in `stop`, if given), and
    // clears it once a run gets past that slot.
    async_result< int64_t > run_commit(AsyncMutex::Lock const& lock, int64_t upto_lsn, IndexOps const* index,
                                       CommitStop* stop = nullptr);

    // Core apply-one-slot algorithm behind every commit_lsn advance, under commit_mu_ (`lock`); only its run writes
    // commit_lsn. `index` is the index to apply each slot to: the volume's (commit(), a Sync's advance), a test
    // double (commit_with(), use_test_index()), or null with no index (write-path-only tests), where it only steps
    // over each slot and retires its overlay entry.
    async_result< int64_t > commit_impl(AsyncMutex::Lock const& lock, int64_t upto_lsn, IndexOps const* index);
    // The index commits apply to, or null with none.
    IndexOps const* index_ops() const { return index_ops_ ? &*index_ops_ : nullptr; }

    // Must be called with state_mu_ held. Returns true if commit_lsn_snapshot has crossed
    // checkpoint_lsn_interval_ since last_checkpoint_lsn_ -- and if so, updates last_checkpoint_lsn_ to
    // commit_lsn_snapshot before returning, so an overlapping caller under the same lock observes the
    // new value rather than racing on a stale one. Split from fire_checkpoint_trigger() because that
    // awaits (via detail::detach) and must not run with the lock held.
    bool checkpoint_interval_crossed_locked(int64_t commit_lsn_snapshot);

    // Fires checkpoint_trigger_ detached (fire-and-forget); unforced, it coalesces with any flush already in
    // flight. Call only when checkpoint_interval_crossed_locked() just returned true for the same
    // commit_lsn_snapshot, or from retry_checkpoint(). Safe without state_mu_ held. Run at the end of every
    // commit_impl() run, which every commit_lsn advance goes through.
    void fire_checkpoint_trigger(int64_t commit_lsn_snapshot, bool force = false);
    // Fires the trigger again, forced, for the frontier of one that didn't checkpoint (checkpoint_retry_lsn_), from
    // expire_overdue(): a partition that goes idle would otherwise pin its journal and superseded blocks. HomeBlocks'
    // sweep retries every partition in one pass, and the forced triggers that find a flush running share the one
    // checkpoint HomeStore runs after it: partitions whose triggers coalesced together don't take one checkpoint each,
    // every one saving every partition's state.
    void retry_checkpoint();

    // ── durable state (S8) ──
    // Makes the in-memory image (durable_) durable. Callers update durable_ under state_mu_, await this, then make the
    // change it protects (write-ahead). Concurrent calls share one writer: each returns once an image taken after its
    // call has been persisted, and fails if that write failed. A no-op without a state store.
    async_status persist_state();
    async_status run_persist();
    // A checkpoint that started after every slot <= lsn was applied to the index has completed: records lsn as the
    // durable commit frontier, then frees the blocks those slots superseded.
    async_status advance_durable_commit(int64_t lsn);
    // A shutdown's last step on the frontier, once nothing commits any more: one forced checkpoint, then the frontier
    // at commit_lsn (advance_durable_commit()). Logged if the checkpoint doesn't complete.
    sisl::async::task< void > advance_frontier_to_commit();
    // Restart recovery, before rebuild_overlay(): loads the image and restores state_ from it and the journal tail.
    // Returns the image's pending entries, for requeue_pending() once the overlay is rebuilt.
    async_result< std::vector< CraftPendingEntry > > restore_state();
    // Frees blocks an index write superseded: at once without a state store, otherwise once the durable commit frontier
    // reaches replacing_lsn (until then a restart re-applies older slots, which may still need them).
    async_status release_superseded(int64_t replacing_lsn, std::vector< homestore::blk_id > blocks);
    // Frees the superseded blocks whose replacing slot is under the durable frontier and whose owner's record is under
    // the persisted journal floor.
    async_status release_held_blocks();
    // After a restart, refills journal_blocks_ from the records in (floor, commit_lsn], and puts back on
    // deferred_frees_ the blocks of those records the index no longer maps: superseded before the restart, owned by
    // their records. Takes no locks across its index and journal reads.
    async_status hold_superseded_blocks(read_index_fn_t const* read_fn = nullptr);
    // Whether a slot's bytes can be served through the block in its record: its blocks are held (not freed and handed
    // out again) while the slot is live in the journal. Checked again after the read: a free happens only after the
    // change that makes the slot unservable (reclaim, an Empty verdict, a login's drop), so a read that still finds it
    // servable read none of a block freed since.
    bool payload_servable_locked(int64_t lsn, uint64_t term) const;
    // journal_blocks_: a data record's blocks once it is published (above holding's start), forgotten when its blocks
    // are freed with it (a drop, an Empty verdict) or once the persisted journal floor passes it.
    void note_journal_blocks_locked(int64_t lsn, homestore::multi_blk_id const& blkid);
    void forget_journal_blocks_locked(int64_t lsn);
    void forget_journal_blocks_upto_locked(int64_t floor);
    // The dLSN of the journalled record above the floor that names `block`, or -1.
    int64_t journal_owner_locked(homestore::blk_id const& block) const;
    // undurable_owners_: drops those whose replacing slot the persisted frontier has passed.
    void prune_undurable_owners_locked();
    // Puts a superseded block on deferred_frees_, once; listed, also on the image's held_blocks.
    void hold_block_locked(int64_t replacing, int64_t owner, homestore::blk_id const& block, bool listed);
    // Reads a data slot's bytes into slot.data / slot.owned_data, if payload_servable_locked() holds before and after.
    // Leaves the slot without them otherwise, or on a read error.
    sisl::async::task< void > fill_payload(JournalSlot& slot);
    // For slot lsn applied again after a restart: removes from blocks the ones a replay-window slot at or above lsn
    // owns (replay_blocks_), which the index still needs. Takes state_mu_.
    void keep_replay_owned(int64_t lsn, std::vector< homestore::blk_id >& blocks);
    async_status free_blocks(int64_t lsn, std::vector< homestore::blk_id > blocks);
    // Frees the blocks of a write or fill an Empty verdict voided or a committed login dropped at lsn, once the image
    // holding the verdict or the login is durable; leaks them if it can't be made durable (see the .cpp).
    async_status free_once_durable(int64_t lsn, homestore::multi_blk_id blkid);

    // ── journal reclaim (S8) ──
    // The journal is reclaimed up to floor = min(durable commit frontier as persisted, all_committed_lsn), and below
    // every slot a committed Sync still has to free:
    //   - below the persisted frontier the index is durable, so a restart no longer applies those slots again;
    //   - below all_committed_lsn every member has committed, so no member's catch-up needs them. It is the client's
    //     word: taking the min with our own durable frontier keeps a wrong value from reclaiming anything a restart
    //     here still needs. One that is too large can leave a lagging member unable to catch up (liveness, not
    //     safety: a fetch of a reclaimed slot fails, it never reads as not held);
    //   - a Sync's verdicts let the commit, and so both of the above, step over the slots they void long before its
    //     apply frees their blocks, which it reads from the slots' journal records (awaiting_free_).
    // all_committed_lsn is the one input the retention cap (craft_journal_retention_slots) relaxes: a silent member's
    // stale commit_lsn holds it back, and past the cap that member is left to a snapshot
    // (retained_all_committed_locked()). Recomputed when a durable frontier is persisted, on each keep_alive, after a
    // Sync's frees, and every second from expire_overdue(), which catches a floor writes and reads raised; one runner
    // at a time. Never without a state store (the journal is then the only copy), nor once the partition faulted.
    int64_t reclaim_floor_locked() const;
    void request_reclaim(bool release = false);
    // all_committed_lsn as the floor takes it: raised, while the cap is on, to keep at most
    // craft_journal_retention_slots slots below last_append_lsn, though not past the newest Sync this member applied
    // (sync_marks_), nor at all without one. Under state_mu_.
    int64_t retained_all_committed_locked() const;
    // Logs the cap starting, or ceasing, to raise all_committed_lsn. Under state_mu_.
    void note_retention_cap_locked();
    // Records a committed Sync's watermark and RAFT index for claim_log_compaction(), at its commit. Under state_mu_.
    void note_sync_mark_locked(int64_t watermark, int64_t raft_idx);
    // Drops the Syncs below the reclaim. Under state_mu_.
    void pop_reclaimed_sync_marks_locked();
    // Raises all_committed_lsn, the reclaim floor's input, to a client's value: never lowers it, so a stale or
    // reordered message can't. -1 means unset and any other negative value is malformed: both are ignored. Nothing
    // bounds a value that is too large here: the floor takes the min with the persisted durable commit frontier. Under
    // state_mu_.
    void raise_all_committed_locked(int64_t lsn) {
        if (lsn >= -1) state_.all_committed_lsn = std::max(state_.all_committed_lsn, lsn);
    }
    async_status run_reclaim();

    // Core algorithm behind read(), parameterized by the index read operation (read_index_fn_t,
    // declared at the top of this class) so tests can exercise it against a fake index instead of a
    // real VolumeIndexTable. read() binds this to indx_tbl_'s real read_from_index; read_with()
    // (test-only) binds a test double. Merges the index's committed state with the journal-tail
    // overlay (each LBA's newest version <= read_lsn), reads every data-carrying LBA via
    // journal_->read_data(), verifies each LBA's checksum, and collapses any all-zero-content LBA to
    // a hole extent at read time (never at write time).
    async_result< craft::read_result > read_impl(int64_t read_lsn, uint64_t addr, uint64_t len, sisl::sg_list dest,
                                                 read_index_fn_t const& read_fn);
    // read_impl() for a read from the session at `term`: STALE_TERM if a login committed while it ran.
    async_result< craft::read_result > read_in_session(uint64_t term, int64_t read_lsn, uint64_t addr, uint64_t len,
                                                       sisl::sg_list dest, read_index_fn_t const& read_fn);

    // Core overlay-population rule shared by write()'s post-flight update and rebuild_overlay():
    // adds dlsn's version of each LBA alongside any others. all_zeros populates the all_zeros marker (no blkid);
    // otherwise blkid is decomposed via multi_blk_id::iterate() into one single-block OverlayEntry
    // per LBA, paired with its csums[] entry.
    void populate_overlay(int64_t dlsn, lba_t start_lba, uint32_t nlbas, bool all_zeros,
                          homestore::multi_blk_id const& blkid, std::vector< homestore::csum_t > const& csums);

    // populate_overlay() for one journaled slot. blkid is this replica's own block reference for it (a fetched slot's
    // blkid is the peer's). A slot shorter than a page is a malformed record: logged, no entry.
    void populate_overlay_from_slot(int64_t lsn, JournalSlot const& slot, homestore::multi_blk_id const& blkid);

    // Retires retiring_lsn's overlay version of each LBA in [start_lba, end_lba]; other versions survive.
    // Used when commit applies a slot or skips an Empty one, and when apply frees an Empty slot's blocks.
    void retire_overlay_range(lba_t start_lba, lba_t end_lba, int64_t retiring_lsn);
    // Retires every overlay version lsn still holds, over the range it was published over (no overlay scan, no I/O).
    void retire_overlay_slot(int64_t lsn);

    // Claims lsn for one journal write, so pre-resolution, apply catch-up and write() never journal the same slot
    // (H1). in_flight: another write is outstanding; held: the slot is already journaled or Empty. Caller holds
    // state_mu_; a claim is released by a SlotWriteClaim.
    enum class SlotClaim { claimed, in_flight, held };
    SlotClaim claim_slot_write_locked(int64_t lsn);
    // What claim_slot_write_locked() would return, without claiming (claimed: free to claim). Caller holds state_mu_.
    SlotClaim peek_slot_write_locked(int64_t lsn) const;
    // True if journaling lsn would open a new gap while missing_lsns_ is at capacity. Filling a gap, or appending
    // right after the frontier, is always allowed so the set can drain. Caller holds state_mu_.
    bool missing_at_capacity_locked(int64_t lsn) const;
    // True if term is the current session and no newer login has committed. Caller holds state_mu_.
    bool session_current_locked(uint64_t term) const { return term == state_.term && term >= login_fence_term_; }
    // True if a committed login dropped slot lsn as written at term: the first one after term has a watermark below
    // lsn. That one is enough, as committed logins' watermarks never decrease (a login below a committed Sync's or an
    // earlier login's is rejected at commit). Caller holds state_mu_.
    // A journal record a snapshot install dropped and nothing wrote over since (CraftDurableState::install_voided).
    bool voided_by_install_locked(int64_t lsn) const { return durable_.install_voided.contains(lsn); }
    bool dropped_by_login_locked(int64_t lsn, uint64_t term) const {
        auto const first_after = login_rs_.upper_bound(term);
        return first_after != login_rs_.end() && lsn > first_after->second;
    }
    // Erases the fetched slots a committed login dropped (dropped_by_login_locked()), which a peer that missed the
    // login still holds, and logs them under `who`. Takes state_mu_.
    void erase_login_dropped(std::vector< JournalSlot >& slots, std::string_view who);
    // True if a login poll has quiesced writes at term. Caller holds state_mu_.
    // A logout counts too, because after it no client owns the volume: a write still in flight from the old session
    // must not be acked, as for a fenced one.
    bool write_quiesced_locked(uint64_t term) const { return term < fence_term_ || logged_out_at_locked(term); }
    // True if a committed InternalLogout ended the session at term. Caller holds state_mu_.
    bool logged_out_at_locked(uint64_t term) const { return term != 0 && term <= logged_out_term_; }
    bool logged_out_locked() const { return logged_out_at_locked(state_.term); }
    // The session term when no client is in session (settle_joiner_without_session()). Requires state_mu_.
    std::optional< uint64_t > clientless_term_locked() const;
    // Releases lsn's write claim. The release that empties in_flight_write_dlsns_ resumes the drain_writes() callers on
    // this thread, one at a time; a release made while it does leaves them to it.
    void release_slot_write(int64_t lsn);
    // Waits until no journal write is in flight. The caller fences new writes first, or the wait may not end.
    sisl::async::task< void > drain_writes();
    // Waits until no write of a session at or below `upto_term` is in flight (fills count as every session's): a newer
    // session's writes don't hold it. False if `cancel` ended the wait first (the login deadline).
    sisl::async::task< bool > drain_writes(uint64_t upto_term, Canceller& cancel);
    // A write of a session at or below upto_term (or any write, without one) is in flight. Caller holds state_mu_.
    bool writes_in_flight_locked(std::optional< uint64_t > upto_term) const;
    struct SlotWriteClaim {
        CraftReplDev* dev;
        int64_t lsn;
        ~SlotWriteClaim() { dev->release_slot_write(lsn); }
    };

    // Records write()/keep_alive() activity for the watchdog. No-ops if the watchdog is disabled
    // (craft_watchdog_timeout_ms == 0 at construction) or before the first successful login (state_.term == 0).
    void touch_watchdog();

    // If last_contact_ns_ is older than watchdog_timeout_ns_, proposes a SyncRSCommitLSN entry via append(),
    // fire-and-forget (detail::detach: a tick is a plain callback, not a coroutine caller awaiting a result).
    // Runs under watchdog_tick_mu_.
    void on_watchdog_tick();

    // ── detached operation (docs/craft/resync.md 4.10, Case 9) ──
    // login(), with the canceller that ends its waits at its deadline (the stand-in's, stop() cancels too). `stand_in`:
    // the logged-out session the leader stands in for (check_lease()); none for a client's login (run_login()).
    async_result< craft::LoginResult > login_with(uint64_t client_token, std::shared_ptr< Canceller > cancel,
                                                  std::optional< uint64_t > stand_in = std::nullopt);
    // The leader's next step for a session whose client has gone, from HomeBlocks' timer (expire_overdue()), while
    // craft_lease_timeout_ms is set. One runs at a time (detached_running_):
    //   logout:   the client has been quiet for the lease here: unless another member heard from it within the lease,
    //             InternalLogout (lease_logout()), then the stand-in.
    //   stand_in: a logged-out session, quiet for the lease: a login with no client (stand_in()).
    //   heal:     the stand-in's session: re-propose its watermark while a member is behind it (heal_detached()).
    // A heal, or a step that failed, isn't followed by another for a lease; a session another member vouched for is
    // looked at again once that member's word is a lease old.
    enum class DetachedStep { logout, stand_in, heal };
    void check_lease(std::chrono::steady_clock::time_point now);
    async_status run_detached_step(DetachedStep step, uint64_t term, int64_t lease_ns,
                                   std::shared_ptr< Canceller > cancel);
    // True once its own InternalLogout for the session at term committed; false if it found nothing to do: the session
    // ended or was replaced, its client came back here, or another member heard from the client within the lease.
    async_result< bool > lease_logout(uint64_t term, int64_t lease_ns, Canceller& cancel);
    // The stand-in's login for the logged-out session at term; nothing to do (ok) once that session is replaced.
    async_status stand_in(uint64_t term, std::shared_ptr< Canceller > cancel);
    async_status heal_detached(uint64_t term);
    // Proposes InternalLogout for the session at term (logout(), lease_logout()).
    async_status propose_logout(AsyncMutex::Lock const& lock, uint64_t client_token, uint64_t term);
    // The client's term-valid op (write, read, keep_alive, Resolve, login, logout): the lease starts again.
    void note_client_contact() {
        lease_contact_ns_.store(std::chrono::steady_clock::now().time_since_epoch().count(), std::memory_order_relaxed);
    }
    // Milliseconds since the client's last term-valid op here (note_client_contact()), -1 if none since this member
    // started: this member's answer to a leader's poll (RsCommitLsnReply::client_quiet_ms).
    int64_t client_quiet_ms() const {
        auto const at = lease_contact_ns_.load(std::memory_order_relaxed);
        if (at == 0) return -1;
        auto const quiet =
            std::chrono::steady_clock::duration{std::chrono::steady_clock::now().time_since_epoch().count() - at};
        return std::max< int64_t >(0, std::chrono::duration_cast< std::chrono::milliseconds >(quiet).count());
    }
    // When the lease started: the client's last term-valid op, or when this member started or became the leader,
    // whichever is later, so a new leader gives the client a whole lease.
    int64_t lease_start_ns() const {
        return std::max(lease_contact_ns_.load(std::memory_order_relaxed),
                        leader_since_ns_.load(std::memory_order_relaxed));
    }

    // Queues again, in log order, the entries an image held as committed but not applied (those above its
    // last_applied_raft_idx); the log replay skips them from then on. See the .cpp for what applying them again leaves
    // out.
    void requeue_pending(std::vector< CraftPendingEntry > pending);

    volume_id_t vol_id_;
    unique< CraftJournalBackend > journal_;
    uint32_t lba_size_;
    shared< VolumeIndexTable > indx_tbl_;
    CraftPartitionState state_;
    // TODO: Can this be replaced with boost::icl::interval_set? Particularly helpful when a write
    // comes in with a huge gap -- gap-fill loops (write(), apply_sync_rs_commit_lsn()) currently
    // insert one LSN at a time under state_mu_, which is O(gap width) instead of O(log ranges).
    std::set< int64_t > missing_lsns_;   // gaps between commit_lsn and last_append_lsn
    size_t max_missing_lsns_{2'000'000}; // see missing_at_capacity_locked(); overridden only by tests
    std::set< int64_t > empty_lsns_;     // slots positively verdicted Empty by a prior SyncRSCommitLSN (S5)
    // Held by the one commit_impl() run allowed at a time, the only writer of commit_lsn: a piggybacked commit
    // try_lock()s and skips, a Sync's advance (unless commit_lsn already covers its watermark) lock()s and waits its
    // turn.
    AsyncMutex commit_mu_;
    // indx_tbl_'s operations, built once in the constructor; or the test double use_test_index() set; or none
    // (write-path-only tests).
    std::optional< IndexOps > index_ops_;
    // Highest slot commit_impl() has started indexing, so apply's Empty guard sees it before commit_lsn moves. Reset
    // to commit_lsn when the run ends. Guarded by state_mu_.
    int64_t indexing_lsn_{-1};
    // Where the last failed commit run stopped (run_commit()), until a later run gets past that slot or a truncation
    // drops it. Names the slot in login_sync()'s failure. Guarded by state_mu_.
    std::optional< CommitStop > last_commit_stop_;
    // dlsns with a journal write outstanding, from write(), pre-resolution or apply catch-up -- see
    // write()'s doc comment at the in_flight_write_dlsns_.contains() check for why this exists.
    std::set< int64_t > in_flight_write_dlsns_;
    // In-flight writes above a committed login's watermark: the login dropped their slots, so each discards itself
    // when it lands. Erased with the claim.
    std::set< int64_t > truncated_in_flight_;
    // The session term of each client write in in_flight_write_dlsns_ (a fill has none: it counts as every session's),
    // for drain_writes(upto_term). Erased with the claim.
    std::map< int64_t, uint64_t > in_flight_write_terms_;
    // A drain_writes() caller: resumed with true once no write it waits for is in flight, false if cancelled.
    struct DrainWaiter {
        std::shared_ptr< sisl::async::value_awaitable< bool > > drained;
        std::optional< uint64_t > upto_term; // nullopt: every write
    };
    std::vector< DrainWaiter > drain_waiters_; // drain_writes() callers
    bool resuming_drains_{false};              // a release_slot_write() is resuming drain_waiters_
    mutable std::mutex state_mu_;              // guards state_, missing_lsns_, empty_lsns_, in_flight_write_dlsns_,
                                  // truncated_in_flight_, drain_waiters_, resuming_drains_, last_checkpoint_lsn_,
                                  // client_commit_lsn_, and the durable-state members (durable_ and its bookkeeping)

    // Every unapplied version of each LBA in (commit_lsn, last_append_lsn], by lsn: makes an appended-
    // but-not-yet-committed write locally readable ahead of commit() applying it to the index. Older versions
    // stay because a read at a horizon below a newer, unresolved write must still find them.
    //
    // Size is bounded by the blocks written since commit_lsn, which grows without bound only if commit() never
    // advances (a permanently missing journal hole, or a client that stops calling keep_alive()/write()). There is
    // deliberately no eviction/cap here: capping would mean either serving stale index data for an
    // evicted LBA that is genuinely only correct in the overlay, or rejecting new writes outright --
    // both are new backpressure semantics outside S3's scope. In practice this is kept in check by
    // the watchdog forcing periodic commit() progress via SyncRSCommitLSN proposals (S5) whenever a
    // client goes quiet, and by the client's own commit_lsn piggyback on every write/keep_alive.
    struct OverlayEntry {
        int64_t lsn{-1};
        homestore::blk_id blkid{};
        homestore::csum_t csum{0};
        bool all_zeros{false};
    };
    using OverlayVersions = std::map< int64_t, OverlayEntry >; // by lsn
    std::unordered_map< lba_t, OverlayVersions > overlay_;
    // The LBA range each lsn was published over, kept while the lsn still owns an overlay entry, so
    // retire_overlay_slot() visits only that range. Bounded by the overlay itself. Guarded by overlay_mu_.
    struct OverlayExtent {
        lba_t start_lba{0};
        uint32_t nlbas{0};
        uint32_t live{0}; // overlay entries the lsn still owns; the extent goes when this reaches 0
    };
    std::unordered_map< int64_t, OverlayExtent > overlay_extent_;
    mutable std::mutex overlay_mu_; // lock order: state_mu_ before overlay_mu_

    // Every overlay_ insert and erase goes through these, which keep overlay_extent_'s counts. Caller holds
    // overlay_mu_. The first publishes entry as a version of lba (an lsn published over [start_lba, start_lba +
    // nlbas)), keeping a version already published at that lsn; the others erase one version.
    void set_overlay_entry_locked(lba_t lba, OverlayEntry entry, lba_t start_lba, uint32_t nlbas);
    void drop_overlay_version_locked(lba_t lba, int64_t lsn);
    OverlayVersions::iterator drop_overlay_version_locked(OverlayVersions& versions, OverlayVersions::iterator it);

    bool login_in_progress_{false};
    std::mutex login_mu_;
    CraftRaftListener raft_listener_;
    // Background work (pre-resolution, the watchdog, apply catch-up) uses the fetcher after awaits while holding only
    // the device, so production's is owned here.
    unique< CraftPeerFetcher > owned_peer_fetcher_;
    CraftPeerFetcher* peer_fetcher_{nullptr};
    uint32_t peer_fetch_timeout_ms_{5000}; // deadline for fetch_data; overridden via set_peer_fetch_timeout_ms()
    // The proposer every round uses: the one create() was given, which the device owns, or a test's
    // (set_raft_proposer). Null: nothing is proposed.
    unique< CraftRaftProposer > owned_raft_proposer_;
    CraftRaftProposer* raft_proposer_{nullptr};
    // Held by whoever may propose a SyncRSCommitLSN, i.e. move the replica-set watermark: one append() round, or a
    // login from its poll through its InternalLogin. Background rounds try_lock() and skip; login and Resolve lock()
    // and wait their turn.
    AsyncMutex watermark_mu_;
    std::atomic< bool > watchdog_round_in_flight_{false}; // single-flight gate for a whole watchdog_sync() round
    // One login at a time on this member: a second gets device_or_resource_busy (S7 / C2).
    std::atomic< bool > login_running_{false};
    // Unfinished-login cleanups requested (on_become_leader()) and the last request a cleanup succeeded for: one is
    // pending while requested > done, and HomeBlocks' timer retries it. One runs at a time.
    std::atomic< uint64_t > unfinished_login_requested_{0};
    std::atomic< uint64_t > unfinished_login_done_{0};
    // The latest request an attempt finished for, failed or not (unfinished_login_unattempted()).
    std::atomic< uint64_t > unfinished_login_attempted_{0};
    // Guarded by state_mu_: a cleanup is running; stop() refuses new ones and waits for the running one
    // (unfinished_login_idle_), because a cleanup outliving the device would use its peer fetcher freed. The next
    // retry isn't before unfinished_login_retry_at_ once a voter didn't reply, because each retry polls every member
    // and lasts its whole timeout while one is down.
    bool unfinished_login_running_{false};
    bool unfinished_login_stopped_{false};
    shared< sisl::async::value_awaitable< bool > > unfinished_login_idle_;
    std::chrono::steady_clock::time_point unfinished_login_retry_at_{};
    std::shared_ptr< Canceller > unfinished_login_cancel_; // the running cleanup's; stop() cancels it
    // Guarded by state_mu_, as the cleanup's are: a detached step (check_lease()) is running, with its canceller, which
    // stop() cancels before it waits for the step (detached_idle_). No step starts before detached_retry_at_ns_.
    bool detached_running_{false};
    bool detached_stopped_{false};
    shared< sisl::async::value_awaitable< bool > > detached_idle_;
    std::shared_ptr< Canceller > detached_cancel_;
    int64_t detached_retry_at_ns_{0};
    // The lease's clock (lease_start_ns()): the client's last term-valid op (0: none since this member started), and
    // when this member started or last became the leader. steady_clock ticks, as last_contact_ns_'s.
    std::atomic< int64_t > lease_contact_ns_{0};
    std::atomic< int64_t > leader_since_ns_{std::chrono::steady_clock::now().time_since_epoch().count()};
    // Guarded by state_mu_: the terms of logins this member led whose LoginAborted didn't commit. Retried by the
    // cleanup even once this member no longer leads (propose() forwards it), because an old leader's poll still in
    // flight can fence a member after a new leader's cleanup looked, and only this abort (or a later login) ends it.
    // Each is kept until its own abort commits or a session at or above it is installed, not until aborted_upto passes
    // it, because a higher term's abort doesn't lift a fence at this one.
    std::set< uint64_t > own_aborts_pending_;
    // The running login's new term, and whether its poll raised a fence yet. Read by login() when run_login() throws,
    // because an exception skips give_up(): a raised fence is then recorded as an own pending abort, or it would stay
    // up until the next login or election. Written only by the one running login (login_running_).
    uint64_t login_attempt_term_{0};
    bool login_fenced_{false};
    // Guarded by state_mu_: the highest session term a committed InternalLogout ended, 0 if none. No client owns the
    // volume at that term, and a session above it needs a newer login. Set at commit, in log order, so it can be above
    // state_.term: a login that committed but waits to apply, logged out behind it, applies already ended. A term
    // rather than a flag, because the flag would be cleared when that login applies, admitting the ended session
    // again. The term itself is kept (C3): terms only increase, and a cleared one would let a later login reuse it.
    uint64_t logged_out_term_{0};
    // The highest RAFT term of the CRAFT entries committed here (note_raft_term()); durable_.raft_term under state_mu_.
    std::atomic< uint64_t > raft_term_{0};
    // The highest RAFT term this member sent a request at as the leader ready for traffic (peer_request_raft_term()).
    mutable std::atomic< uint64_t > led_raft_term_{0};
    static constexpr std::chrono::seconds k_unfinished_login_backoff{30};
    // Runs the pending cleanup, if this member leads and can serve, and none is running.
    void try_unfinished_login_cleanup();
    // While a login holds watermark_mu_: its deadline, which bounds its proposals too (propose_entry()), because the
    // login's Canceller ends only its waits, not a proposal waiting for a quorum.
    std::optional< std::chrono::steady_clock::time_point > login_proposal_deadline_;
    // The running login's deadline (craft_login_timeout_ms) and how to end its waits, swept by expire_overdue().
    struct LoginDeadline {
        std::shared_ptr< Canceller > cancel;
        std::chrono::steady_clock::time_point at;
    };
    std::mutex login_deadline_mu_;
    std::optional< LoginDeadline > login_deadline_; // guarded by login_deadline_mu_
    // Cancels the running login's waits once its deadline has passed.
    void expire_login_deadline(std::chrono::steady_clock::time_point now);
    int64_t last_proposed_sync_lsn_{-1}; // highest SyncRSCommitLSN this leader committed: append()'s or a login's
                                         // (guarded by state_mu_)
    int64_t applied_sync_lsn_{-1};       // highest SyncRSCommitLSN watermark applied here (guarded by state_mu_)
    int64_t last_periodic_sync_lsn_{-1}; // last_append_lsn at the last periodic trigger (guarded by state_mu_)
    // Highest commit_lsn the current session has piggybacked on write/read/keep_alive: the client's
    // resolved prefix, so nothing at or below it is still in flight.
    // Reset when InternalLogin starts a new session. Guarded by state_mu_.
    int64_t client_commit_lsn_{-1};
    // The term of the latest committed InternalLogin, raised at commit ahead of its apply: writes, reads and leader
    // rounds at a lower term are rejected (STALE_TERM), so the old session can't act while the login waits in the apply
    // queue. keep_alive changes over at the apply. Guarded by state_mu_.
    uint64_t login_fence_term_{0};
    // The clientless session term a joiner settled at (settle_joiner_without_session()); not saved: after a restart it
    // settles again. Guarded by state_mu_.
    std::optional< uint64_t > clientless_settled_term_;
    // Each committed login's watermark by term, recorded at its commit with its truncation; rejected and not-newer
    // logins aren't. dropped_by_login_locked() reads it. The image keeps it too (durable_.logins), with the Empty
    // verdicts: recovery tells a dead journal record by both. Never pruned. Guarded by state_mu_.
    std::map< uint64_t, int64_t > login_rs_;
    // The login fence (resync.md §4.6 "Terms"): the new session's term of the latest login poll here. Writes below it
    // are quiesced (STALE_TERM); reads, keep_alive and leader rounds go on. It lifts only through a committed outcome:
    // the login's InternalLogin (the session reaches it) or its LoginAborted (lowered back to the session). Persisted
    // (durable_.fence_term), so a restart doesn't lift it. Guarded by state_mu_.
    uint64_t fence_term_{0};
    // The highest term a committed LoginAborted ended: final, so an InternalLogin at or below it is rejected, and no
    // login takes it again. Persisted (durable_.aborted_upto). Guarded by state_mu_.
    uint64_t aborted_upto_{0};
    // The highest fence a login poll found on another member (an unfinished login there): the next login's term goes
    // above it. In memory. Guarded by state_mu_.
    uint64_t seen_fence_term_{0};
    int64_t sync_lsn_interval_{128}; // periodic trigger cadence; from sync_rs_commit_lsn_interval

    // Set by CraftRaftListener::on_restart() before detaching recover(), cleared by recover()
    // ONLY on a successful rebuild_overlay() (see faulted_ below for the failure path) --
    // write()/read()/keep_alive() all reject with volume_error::OFFLINE while this is set, per
    // SDSTOR-22905: the overlay must be fully rebuilt before the volume accepts new client I/O.
    //
    // Two caveats, both accepted rather than engineered around (see below for why):
    //   - This is a load-and-go gate, not a lock held for a call's full duration: a write()/read()/
    //     keep_alive() that loads recovering_==false can still be suspended (at a co_await point) and
    //     resume concurrently with a THEN-started rebuild_overlay() populating overlay_. Safe from data
    //     races (overlay_mu_ still serializes actual access) but not from serving a value rebuild_overlay()
    //     was about to correct. This is bounded entirely by HomeStore's restart contract: on_restart()
    //     fires before any client can be connected, so in production no live write()/read()/keep_alive()
    //     call can be in flight when it fires. Held to be an acceptable, explicitly documented limitation
    //     rather than adding suspension-point-granularity re-checks for a window that cannot occur under
    //     that contract; revisit if HomeStore's on_restart() timing guarantee ever changes.
    //   - login() is gated by this flag (OFFLINE). An InternalLogin can't commit during recovery: no RAFT entry
    //     reaches the device before recover() completes (the volume's listener holds them, see recover()).
    //
    // A plain atomic bool suffices for the single-writer part: on_restart()/recover() are the only
    // writers, and HomeStore's OWN calling contract (not a runtime property of this class) is what
    // ensures they run as one complete cycle before any next one -- see recover()'s comment.
    std::atomic< bool > recovering_{false};
    // Set (never cleared) when this partition can no longer serve correct data:
    //   - recover(), if restore_state() can't read the durable image or the journal tail: restarting empty would
    //     forget the session and the verdicts;
    //   - recover(), if rebuild_overlay() fails: overlay_ is silently INCOMPLETE (some LSNs applied,
    //     then it bailed), so resuming client I/O could serve stale pre-write data with no error at all;
    //   - apply_sync_rs_commit_lsn(), if an Empty verdict names a slot already applied to the index, or one
    //     commit_impl() is indexing: freeing it would leave the index pointing at free blocks.
    // write()/read()/keep_alive()/request_resolution() check this FIRST, ahead of recovering_, and reject
    // with volume_error::INTERNAL_ERROR permanently -- an honest, fail-closed fault rather than fail-open
    // data corruption. fetch_data()/get_rs_commit_lsn() reject too, so peers treat it as down, and append()
    // and the watchdog stop proposing. Its journal is reclaimed no further, a reclaim already running included, and it
    // triggers no checkpoint. There is deliberately no self-recovery path: an operator (or a future
    // re-sync-from-peer mechanism) must intervene. Set through fault(), which also marks the state record, so a
    // restart doesn't bring the partition back from an image that lacks what it applied since; and from then on
    // nothing is persisted. install_sync_rs_commit_lsn() sets it under its locks and tells its caller, which calls
    // fault() once they are released.
    std::atomic< bool > faulted_{false};
    void fault();

    uint64_t watchdog_timeout_ns_{0}; // ns; 0 = disabled; set from craft_watchdog_timeout_ms config at construction
    // Updated (relaxed store) on every touch_watchdog() call; read (relaxed load) by on_watchdog_tick()
    // to decide staleness. A plain atomic timestamp -- steady_clock::now().time_since_epoch().count()
    // -- rather than std::atomic<steady_clock::time_point>, since int64_t is unambiguously lock-free
    // and trivially comparable, with no reliance on time_point's own atomicity properties.
    std::atomic< int64_t > last_contact_ns_{0};
    std::mutex watchdog_tick_mu_;
    bool watchdog_stopped_{false};     // under watchdog_tick_mu_
    int64_t last_watchdog_tick_ns_{0}; // under watchdog_tick_mu_; steady_clock, as last_contact_ns_
#ifdef _PRERELEASE
    std::atomic< int > watchdog_fire_count_{0}; // test-only; never present in production binaries
#endif
    checkpoint_trigger_fn_t checkpoint_trigger_{}; // empty until production wiring; unit tests inject a mock
    int64_t checkpoint_lsn_interval_{128};         // commit_lsn delta between checkpoint triggers; see
                                                   // set_checkpoint_lsn_interval()
    int64_t last_checkpoint_lsn_{-1};  // commit_lsn as of the last triggered checkpoint (guarded by state_mu_);
                                       // restore_state() seeds it with the restored commit_lsn
    int64_t checkpoint_retry_lsn_{-1}; // a trigger's frontier that didn't checkpoint, for retry_checkpoint() (guarded
                                       // by state_mu_)

    // ── durable state (S8) ──
    unique< CraftStateStore > state_store_; // null: nothing persisted, nothing restored
    CraftDurableState durable_;             // the image persist_state() writes (guarded by state_mu_)
    // persist_state()'s next round: the callers that joined it share the image the writer takes when it starts it, and
    // the round completes with whether that image was written. Null until a caller joins. Guarded by state_mu_.
    shared< sisl::async::shared_awaitable< bool > > persist_next_;
    bool persist_running_{false}; // a writer (run_persist) is active (guarded by state_mu_)
    // Slots at or below this were journalled before the restart and may already be in the durable index: a checkpoint
    // can run between our triggers, so the index can be ahead of durable_commit_lsn. Applying one again must not free
    // the block it replaces if that block is its own or a NEWER slot's the index already holds (the replay applies it
    // next): replay_blocks_ says which. Anything else it replaces it supersedes, and frees as usual. Guarded by
    // state_mu_.
    int64_t replay_upto_{-1};
    // The blocks of the live slots at or below replay_upto_, by (chunk, first block) -> (block count, slot), recorded
    // by the overlay rebuild at a restart and dropped once commit_lsn passes replay_upto_. Guarded by state_mu_.
    std::map< std::pair< homestore::chunk_num_t, homestore::blk_num_t >, std::pair< homestore::blk_count_t, int64_t > >
        replay_blocks_;
    // Blocks an index write superseded, each with the slot that replaced it, until the journal has reclaimed past that
    // slot (release_held_blocks()). Rebuilt after a restart (hold_superseded_blocks()). Guarded by state_mu_.
    // A superseded block, held until both the slot that replaced it is under the durable frontier and the record of the
    // slot that wrote it (owner) is under the persisted journal floor (release_held_blocks()). owner is -1 when no
    // journalled record above the floor names the block: it was reclaimed already (an overwrite of cold data), or
    // journalled before holding started.
    struct HeldBlock {
        int64_t replacing{-1};
        int64_t owner{-1};
        homestore::blk_id block{};
        bool listed{false}; // in durable_.held_blocks: out of it, saved, before the block is freed
    };
    std::vector< HeldBlock > deferred_frees_;
    // The blocks on deferred_frees_, so a block is held once: a restart can find one again through the image, its
    // record and the replay. Guarded by state_mu_.
    std::set< std::pair< homestore::chunk_num_t, homestore::blk_num_t > > held_keys_;
    // A release whose save failed put its listed blocks back: the next successful save releases them again, frontier
    // and floor moved or not. Guarded by state_mu_.
    bool release_retry_{false};
    // A release asked for while the reclaim runner was busy: the runner releases again before it goes idle, so the ask
    // isn't lost if its own release was already done. Guarded by state_mu_.
    bool release_requested_{false};
    // Held blocks a snapshot install took over and couldn't free yet, because the image without them couldn't be
    // saved: still listed in the image, not on deferred_frees_ (only the install frees them), retried by its next
    // release_snapshot_frees(). Back on the held list once the install completes. Guarded by state_mu_.
    std::vector< HeldBlock > install_delists_;
    // The blocks each journalled data record above the persisted journal floor names, by (chunk, first block) ->
    // (block count, its dLSN), and each such record's keys: so a block an index write supersedes is known to be that
    // record's (journal_owner_locked()). Derived from the journal and rebuilt from it at a restart (rebuild_overlay(),
    // hold_superseded_blocks()); kept with a state store only. Guarded by state_mu_.
    std::map< std::pair< homestore::chunk_num_t, homestore::blk_num_t >, std::pair< homestore::blk_count_t, int64_t > >
        journal_blocks_;
    std::map< int64_t, std::vector< std::pair< homestore::chunk_num_t, homestore::blk_num_t > > > journal_block_keys_;
    // The owners of held blocks whose replacing slot is above the persisted frontier, by replacing slot, and the same
    // owners sorted: the reclaim stays below them (reclaim_floor_locked()). Until the frontier passes the replacing
    // slot, a restart may find the index already flushed past it, so replaying it supersedes nothing: the owner's
    // record is then the block's only way back. Guarded by state_mu_.
    std::multimap< int64_t, int64_t > undurable_owners_;
    std::multiset< int64_t > undurable_owner_lsns_;
    // The journal floor as last persisted in the image (journal_floor): superseded blocks are freed only below it,
    // as the log store's own truncation can come back after a crash. Guarded by state_mu_.
    int64_t persisted_reclaim_floor_{-1};
    // Holding turned off (a journal that can't reclaim, hold_superseded_from unknown) is in a persisted image: the
    // blocks records name can go at the frontier. Guarded by state_mu_.
    bool hold_off_durable_{false};
    std::atomic< uint64_t > blocks_freed_epoch_{0};

    // ── snapshot install ──
    // Ops in progress, counted by admit_op(); installing_ refuses new ones. Both seq_cst: an op either sees the
    // barrier, or the barrier's drain sees the op.
    std::atomic< int64_t > active_ops_{0};
    std::atomic< uint64_t > commit_calls_begun_{0}, commit_calls_ended_{0}; // see commit_calls()
    std::atomic< int64_t > last_commit_call_lsn_{-1};                       // see commit_calls()
    std::atomic< bool > installing_{false};
    std::atomic< uint64_t > install_regions_installed_{0}, install_regions_{0}; // note_install_progress()
    std::atomic< int > install_alloc_failures_{0};                              // see fail_install_allocs_for_test()
    int64_t read_gate_{-1};                                                     // guarded by state_mu_
    std::vector< homestore::blk_id > snapshot_frees_;                           // guarded by state_mu_
    class OpAdmission {
    public:
        explicit OpAdmission(CraftReplDev* dev) : dev_{dev} {}
        OpAdmission(OpAdmission&& o) noexcept : dev_{std::exchange(o.dev_, nullptr)} {}
        OpAdmission(OpAdmission const&) = delete;
        OpAdmission& operator=(OpAdmission const&) = delete;
        ~OpAdmission() {
            if (dev_) dev_->active_ops_.fetch_sub(1);
        }
        explicit operator bool() const { return dev_ != nullptr; }

    private:
        CraftReplDev* dev_;
    };
    OpAdmission admit_op() {
        active_ops_.fetch_add(1);
        if (installing_.load()) {
            active_ops_.fetch_sub(1);
            return OpAdmission{nullptr};
        }
        return OpAdmission{this};
    }
    // Nothing runs that could change the journal, the index or the state: the install barrier's drain waits for it.
    bool snapshot_drained();
    // Starts the apply drainer if entries wait and nothing pauses or stops it.
    void resume_apply_if_queued();

    // RetainFrom pins and when each was taken here, by transfer identity (guarded by state_mu_).
    struct RetainPinState {
        int64_t w{-1};
        std::chrono::steady_clock::time_point since{};
        int64_t entry{-1}; // CraftRetainPin::entry
    };
    std::map< std::pair< int64_t, uint32_t >, RetainPinState > retain_pins_;
    // An owner's pin as its committed RetainOwner decided it (in log order, the same on every member), and the
    // RetainOwners appended but not yet committed (each protects its W meanwhile, and decides nothing).
    struct OwnerPinState {
        std::optional< std::pair< int64_t, int64_t > > committed; // {W, entry}
        std::map< int64_t, int64_t > appended;                    // entry -> W
        bool empty() const { return !committed && appended.empty(); }
        // As reported: the committed pin, else the earliest appended.
        std::optional< std::pair< int64_t, int64_t > > view() const {
            if (committed) return committed;
            if (appended.empty()) return std::nullopt;
            return std::pair{appended.begin()->second, appended.begin()->first};
        }
    };
    std::map< boost::uuids::uuid, OwnerPinState > owner_pins_;
    // The W each owner's pin was last pruned at here (prune_owner_pins_locked()), and how many were, since this process
    // started (MetricsSample::owner_pins_pruned).
    std::map< boost::uuids::uuid, int64_t > owner_pins_pruned_at_;
    int64_t owner_pins_pruned_{0};
    std::atomic< bool > own_pin_in_flight_{false};
    void sync_durable_owner_pins_locked();
    // Drops the owner pins, committed or only appended, that hold more than craft_retain_max_slots journal slots;
    // refreshes durable_.owner_pins. Under state_mu_.
    void prune_owner_pins_locked();
    void save_state_detached(char const* what);
    // Drops the pins past their age or slot cap; refreshes durable_.retain_pins. Under state_mu_.
    void prune_retain_pins_locked();
    void sync_durable_pins_locked();

    // ── journal reclaim (S8), all guarded by state_mu_ ──
    int64_t reclaimed_upto_{-1};           // journal entries at or below this are gone
    int64_t persisted_durable_commit_{-1}; // durable_commit_lsn as last persisted: the floor's input
    bool reclaim_running_{false};          // a run_reclaim() is active
    // The floor the running reclaim works to, reclaimed_upto_ when none runs. A slot at or below it is treated as
    // reclaimed already, because a pin can't stop a reclaim that captured its floor before the pin came.
    int64_t reclaim_target_{-1};
    // The dLSNs a write or fill took out of durable_.install_voided since the last image that holds that: a write to
    // one acks only once an image without it is durable, a duplicate of that write included (write()).
    std::set< int64_t > unvoided_unsaved_;
    // Whether the install barrier, with its voided records, is durable (begin_snapshot_install()). A restart that found
    // one in progress restored it from the image.
    bool install_barrier_durable_{false};
    // The slots the queued entries a completing install covered free (complete_snapshot_install()): freed once the
    // completed state is durable, and kept here until then, because a completion whose save failed is retried. Guarded
    // by state_mu_.
    std::vector< int64_t > install_covered_frees_;
    bool reclaim_unsupported_{false}; // the backend said not_supported: stop asking
    bool reclaim_stopped_{false};     // stop(): no reclaim runs anymore
    // The slots committed Syncs void and free when they apply (from the commit, or the re-queue at a restart, until the
    // frees are done): the reclaim stays below them.
    std::multiset< int64_t > awaiting_free_;
    // fire_checkpoint_trigger()'s detached rounds still running: after its flush, one persists the frontier and frees
    // blocks, so stop() waits for them. Guarded by state_mu_.
    int checkpoints_running_{0};
    bool checkpoints_stopped_{false}; // stop(): none starts anymore
    shared< sisl::async::value_awaitable< bool > > checkpoints_idle_;
    void checkpoint_done();
    // Completed when the running reclaim ends, for a stop() waiting for it.
    shared< sisl::async::value_awaitable< bool > > reclaim_idle_;

    // ── RAFT log compaction after the retention cap (claim_log_compaction()), all guarded by state_mu_ ──
    bool retention_capped_{false}; // the cap raised all_committed_lsn when the floor was last requested
    // Each committed Sync that raised the watermark, in log order: the ones below the reclaim go, so the front is the
    // first at or above it, which claim_log_compaction() looks for. Past k_max_sync_marks, every other one behind the
    // front goes: a member is then taken for behind a Sync a little later than the first at or above the reclaim.
    struct SyncMark {
        int64_t watermark{-1};
        int64_t raft_idx{-1};
    };
    static constexpr size_t k_max_sync_marks = 1024;
    std::deque< SyncMark > sync_marks_;
    // Through what a compaction is done, a snapshot to serve taken at or past it: claims are made only past it. And
    // through what one ran, done or not, at or past that: the log may be compacted through it (log_compaction_done()).
    int64_t log_compacted_through_{-1};
    int64_t log_compaction_ran_through_{-1};
    int64_t log_compaction_claimed_{-1}; // through what the claim running compacts; -1 if none runs
    std::chrono::steady_clock::time_point next_log_compaction_{}; // no claim before this
    // This member's last on_become_leader(), or its first claim as leader if no notice came, each member's index read
    // after that (none off the leader, nor without a notice), and its last RAFT log index read after those (-1 if
    // unknown): claim_log_compaction() trusts a member's index once it replied since and, if recorded, changed since.
    std::chrono::steady_clock::time_point led_since_{};
    int64_t elected_log_idx_{-1};
    std::map< craft::peer_id_t, int64_t > elected_peer_idx_;
    // The retention round committed last (begin_retention_round()): its CompactThrough's log index, the members named
    // behind, and every member that said it compacted, with its commit_lsn then.
    struct RetentionRound {
        int64_t entry{-1};
        int64_t through{-1};
        int64_t cut{-1};
        std::set< craft::peer_id_t > behind;
        std::map< craft::peer_id_t, int64_t > compacted;
        // Named behind, the highest W of a snapshot it pinned since (commit_owner_pin()), or before: one at or past the
        // cut applied isn't recorded behind.
        std::map< craft::peer_id_t, int64_t > returned;
        std::chrono::steady_clock::time_point since; // committed here
        bool cut_applied{false};
    };
    std::optional< RetentionRound > retention_round_;
    int64_t retention_cut_{-1};                  // apply_retention_cut()
    int64_t installed_through_{-1};              // the highest RAFT index a snapshot installed here covered
    std::atomic< uint64_t > elections_noted_{0}; // note_election()
    uint64_t elections_handled_{0};              // the elections on_become_leader() ran for
    bool election_baseline_{
        false}; // on_become_leader() captured the members' indexes: the retention rounds wait for it
    // The last round whose cut this member applied while leading: its CompactThrough's log index, its `through` and
    // cut, and the members it named behind that didn't say they compacted for it nor pinned a snapshot at or past the
    // cut. Kept apart from retention_round_, which a newer round replaces before it completes, and for this leadership
    // only. Such a member is known behind while silent since the cut, until it says it compacted for this round or a
    // later one, or pins a snapshot since (commit_owner_pin()).
    struct CompletedBehind {
        int64_t entry{-1};
        int64_t through{-1};
        int64_t cut{-1};
        std::set< craft::peer_id_t > members;
        uint64_t gen{0};                            // the leadership that cut: another's doesn't use it
        std::chrono::steady_clock::time_point at{}; // applied here
    };
    std::optional< CompletedBehind > completed_behind_;
    // The cut this member proposed last, and the leadership it proposed it in (tend_retention()).
    struct CutProposed {
        int64_t round{-1};
        uint64_t gen{0};
    };
    std::optional< CutProposed > cut_proposed_;
    // Whether this leadership's last completed round named `m` behind, at or before `through`, and it hasn't said it
    // compacted since.
    bool recorded_behind_locked(craft::peer_id_t const& m, int64_t through) const;
    // Recorded, and silent since the cut by its position `p` read at `read` (no position: silent).
    bool was_behind_locked(craft::peer_id_t const& m, int64_t through, CraftRaftProposer::PeerLogPosition const* p,
                           std::chrono::steady_clock::time_point read) const;
    // A leader's round, planned and compacted for before it proposes it (tend_retention()), under the leadership that
    // planned it.
    struct RetentionPlan {
        int64_t through{-1};
        int64_t cut{-1};
        std::vector< craft::peer_id_t > behind;
        uint64_t gen{0};
    };
    std::optional< RetentionPlan > retention_plan_;
    std::atomic< bool > retention_in_flight_{false}; // tend_retention()'s proposal
    // claim_log_compaction()'s parts: a round's compaction on any member, and a leader's plan of a new round.
    std::optional< int64_t > claim_round_compaction_locked(craft::peer_id_t const& me,
                                                           std::chrono::steady_clock::time_point now);
    std::optional< int64_t > claim_retention_plan(CraftRaftProposer& proposer,
                                                  std::chrono::steady_clock::time_point now);
    // The members named behind, each either seen below `through` by this leadership or behind in the last completed
    // round and silent since; nullopt if one isn't. `unmoved` is set when one that isn't replied since the election
    // but its index hasn't moved since: an index nudge moves it on an idle partition. Under state_mu_.
    std::optional< std::vector< craft::peer_id_t > >
    behind_members_locked(CraftRaftProposer const& proposer,
                          std::vector< CraftRaftProposer::PeerLogPosition > const& positions,
                          std::vector< craft::peer_id_t > const& members, int64_t through,
                          std::chrono::steady_clock::time_point read, bool* unmoved = nullptr) const;
    // A compaction a move asked for (log_ready_for_joiner()): for which member, whether the claim running is it, and
    // the member the last one done was for.
    std::optional< craft::peer_id_t > trim_for_;
    std::map< craft::peer_id_t, std::chrono::steady_clock::time_point > joining_; // note_joining(): when noted
    // The target when trim_for_ was set: the index the members claim_joiner_trim() waits for must reach. Fixed for the
    // move, so that a member one Sync behind under steady writes isn't waited for forever as the target moves.
    int64_t trim_frontier_{-1};
    // take_index_nudge()'s: due, and not again before.
    bool index_nudge_due_{false};
    std::chrono::steady_clock::time_point next_index_nudge_{};
    // The joiner a running compaction was claimed for, and the leadership (counted by on_become_leader()) that claimed
    // it: log_compaction_done() credits only that joiner, only under that leadership.
    std::optional< craft::peer_id_t > trim_claimed_for_;
    uint64_t trim_claimed_gen_{0};
    uint64_t leadership_gen_{0};
    std::optional< craft::peer_id_t > trimmed_for_;
    // The last RAFT entry decided before this process started (the image's last_applied_raft_idx, or the last entry it
    // held pending, which requeue_pending() queues again): their Syncs left no mark in sync_marks_, as the log replay
    // skips them. Under state_mu_; -1 = none.
    int64_t applied_before_restart_{-1};
    // The index to compact through for a joiner: the newest Sync (or the last entry applied before a restart, whose
    // Syncs left no mark), kept below a pinned snapshot; nullopt if there is none or the log is compacted through it
    // already. Under state_mu_.
    std::optional< int64_t > joiner_trim_target_locked();
    // claim_log_compaction()'s claim for log_ready_for_joiner(). A member behind the move's frontier (trim_frontier_)
    // that replied within the interval is replaying the log and is waited for; one silent that long, once this member
    // has led that long, isn't: back, it is behind the log and gets a snapshot. The joiner is never waited for. Once
    // every other member is past the frontier, the compaction goes through the target, but not past a member short of
    // it: that one would get a snapshot only for lagging an append or two.
    std::optional< int64_t > claim_joiner_trim(CraftRaftProposer& proposer, std::chrono::steady_clock::time_point now);
    // Whether `p`'s index is of this leadership, `led_for` after led_since_: the member replied since and, if the
    // election recorded its index, the index moved since. Neither alone does: nuraft keeps a member's last accepted
    // index across terms, so one of an earlier leadership may be of entries the log lost since, and any reply resets
    // the time since, a vote's included. Under state_mu_.
    bool peer_index_current_locked(CraftRaftProposer::PeerLogPosition const& p,
                                   std::chrono::microseconds led_for) const {
        auto const at_election = elected_peer_idx_.find(p.id);
        return p.since_reply <= led_for && (at_election == elected_peer_idx_.end() || p.idx != at_election->second);
    }

    // ── follower catch-up (see request_catch_up()), all guarded by state_mu_ ──
    int64_t catch_up_target_{-1}; // highest Sync watermark handed to the runner
    bool catch_up_running_{false};
    bool catch_up_stopped_{false}; // stop(): no runner starts anymore
    // begin_snapshot_install() to the install's end: no runner starts, and a running one installs nothing more and
    // ends.
    bool catch_up_held_{false};
    // When the next pass is due, after one that made no progress; nullopt while none is pending. Kept outside the
    // runner, which ends while it waits, so a stop() has nothing to cancel.
    std::optional< std::chrono::steady_clock::time_point > catch_up_retry_at_;
    std::chrono::milliseconds catch_up_backoff_{k_catch_up_min_backoff};
    int catch_up_failed_passes_{0};
    // Slots below this were reported reclaimed by a responder during the current run: they need a baseline
    // (snapshot, §4.9) and are left out of later passes. Reset when a run starts from idle, because it may reach a
    // different responder.
    int64_t catch_up_reclaimed_below_{-1};
    // The runner's last final advance failed in the index (commit_lsn below the target with nothing missing): a Sync
    // starts a runner for it as for a missing slot.
    bool catch_up_index_pending_{false};
    uint64_t catch_up_max_bytes_{8ull * 1024 * 1024}; // per fetch_range response
    size_t catch_up_max_slots_{4096};                 // per fetch_range request, which is itself a message
    // Completed when the active runner ends, for a stop() waiting for it.
    shared< sisl::async::value_awaitable< bool > > catch_up_idle_;
};

} // namespace homeblocks
