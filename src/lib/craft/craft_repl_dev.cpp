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

#include "craft_repl_dev.hpp"
#include "../coro_helpers.hpp"

#include <stdexcept>
#include <algorithm>
#include <coroutine>
#include <cstring>
#include <limits>

#include <homestore/blkdata_service.hpp>    // data_service(), async_alloc_write, blk_alloc_hints
#include <homestore/crc.hpp>                // crc16_t10dif -- same routine and seed volume.cpp uses
#include <homestore/checkpoint/cp_mgr.hpp>  // cp_mgr(), CPManager::trigger_cp_flush()
#include <thread>                           // snapshot install: the barrier drain polls
#include <homestore/logstore/log_store.hpp> // home_log_store, logstore_seq_num_t, log_write_comp_cb_t
#include <homestore/logstore_service.hpp>   // logstore_service().flush_reactor()
#include <iomgr/iomgr.hpp>                  // iomanager singleton, reactor_regex
#include <sisl/async/value_awaitable.hpp>   // value_awaitable<T>: lock-free completion-before-suspend-safe bridge

#include <optional>
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <homestore/homestore.hpp>         // hs() -- index_table.hpp calls it, relying on this being included first
#include <homestore/index/index_table.hpp> // IndexTable -- prerequisite index_fixed_table.hpp relies on
                                           // being already visible (volume.hpp provides both of these,
                                           // in this order, before including index_fixed_table.hpp;
                                           // that header isn't self-contained)
#include "../volume/index_fixed_table.hpp" // VolumeIndexTable::write_to_index / delete_lba_range
#include "home_blks_config.hpp"            // HB_DYNAMIC_CONFIG -- watchdog timeout from settings

namespace homeblocks {

// ─── Journal entry on-disk format ─────────────────────────────────────────────

namespace {
// fetch_data's contract is one entry per requested LSN (never one that wasn't asked for, never
// repeated). Returns the first response LSN that violates it (unrequested or duplicated), or nullopt if
// every entry matches exactly one requested LSN. Erasing from `pending` as we go catches duplicates for
// free: a repeated lsn finds nothing left to erase the second time.
std::optional< int64_t > validate_fetch_response(std::vector< int64_t > const& requested,
                                                 std::vector< JournalSlot > const& response) {
    std::unordered_set< int64_t > pending{requested.begin(), requested.end()};
    for (auto const& slot : response) {
        if (pending.erase(slot.lsn) == 0) return slot.lsn;
    }
    return std::nullopt;
}

// A fetch_range response must be strictly ascending, inside the requested ranges, and below `next` when `next` is set
// (the responder covered everything before it). `next` itself is -1 or a dLSN inside the requested ranges, because the
// requester trims its request to it, and one outside would have it skip slots or ask again for ones it was given.
// `reclaimed_below` is -1 or at most one past the request's last dLSN, because a floor above the request would have
// the requester set aside, for a baseline, missing slots it never asked about. Returns the first offending dLSN
// (`next` or `reclaimed_below`, if that is what's wrong), if any.
std::optional< int64_t > validate_range_response(std::vector< LsnRange > const& requested,
                                                 FetchRangeResult const& response) {
    int64_t const next = response.next;
    auto const inside = [next](LsnRange r) { return r.first <= next && next <= r.second; };
    if (next != -1 && std::none_of(requested.begin(), requested.end(), inside)) return next;
    if (int64_t const floor = response.reclaimed_below;
        floor < -1 || (floor >= 0 && (requested.empty() || floor - 1 > requested.back().second)))
        return floor;
    int64_t prev = std::numeric_limits< int64_t >::min();
    size_t ri = 0;
    for (auto const& slot : response.slots) {
        if (slot.lsn <= prev) return slot.lsn;
        if (next >= 0 && slot.lsn >= next) return slot.lsn;
        while (ri < requested.size() && requested[ri].second < slot.lsn)
            ++ri;
        if (ri == requested.size() || slot.lsn < requested[ri].first) return slot.lsn;
        prev = slot.lsn;
    }
    return std::nullopt;
}

// Whether a fetched slot carries its whole payload: one buffer of exactly len_bytes, as write() requires of a client's.
// Request ranges a responder can walk slot by slot: each [lo, hi] with 0 <= lo <= hi < INT64_MAX, ascending and apart.
// Checked before any scan, because `++lsn` past INT64_MAX overflows, and ranges out of order or overlapping would have
// the responder serve a slot twice or report a continuation behind one it already passed.
bool scannable(std::vector< LsnRange > const& ranges) {
    int64_t prev = -1;
    for (auto const& [lo, hi] : ranges) {
        if (lo < 0 || lo <= prev || hi < lo || hi == std::numeric_limits< int64_t >::max()) return false;
        prev = hi;
    }
    return true;
}

// Counts one round's quorum replies by sender: only voters other than this member count, each once. Fails closed if
// the voter list is empty or excludes this member. Replies a correct transport never sends are logged under `round`.
class VoterTally {
public:
    // drop: this member's own reply. use: evidence but not a vote (a learner's, an untagged one, one outside
    // `eligible`, or a repeat, which merges with the member's first reply since "absent" is only a snapshot).
    // count: a distinct voter.
    enum class Reply { drop, use, count };

    // eligible, if set, narrows the votes further: a voter outside it is evidence, not a vote (login counts only the
    // members its poll quiesced).
    VoterTally(char const* round, craft::peer_id_t self, std::vector< craft::peer_id_t > voters,
               std::optional< std::vector< craft::peer_id_t > > eligible = std::nullopt) :
            round_{round}, self_{self}, voters_{std::move(voters)}, eligible_{std::move(eligible)} {
        if (!is_voter(self_))
            LOGW("{}: this member ({}) isn't among the {} voter(s) -- failing closed", round_,
                 boost::uuids::to_string(self_), voters_.size());
    }

    Reply add(craft::peer_id_t const& member) {
        if (member == self_) {
            LOGW("{}: dropping a reply from this member itself", round_);
            return Reply::drop;
        }
        if (member.is_nil()) {
            LOGW("{}: a reply carries no member id -- used as evidence, not counted", round_);
            return Reply::use;
        }
        if (!seen_.insert(member).second) {
            LOGW("{}: repeat reply from {} -- merged, not counted", round_, boost::uuids::to_string(member));
            return Reply::use;
        }
        if (!is_voter(member)) return Reply::use; // a learner
        if (eligible_ && std::ranges::find(*eligible_, member) == eligible_->end()) {
            LOGI("{}: {} isn't eligible to vote here (the login poll didn't quiesce it) -- used as evidence only",
                 round_, boost::uuids::to_string(member));
            return Reply::use;
        }
        ++counted_;
        return Reply::count;
    }

    // This member plus the counted voters are a majority of the voters.
    bool has_quorum() const { return is_voter(self_) && 1 + counted_ >= quorum_size(); }
    size_t counted() const { return counted_; }
    size_t quorum_size() const { return voters_.size() / 2 + 1; }

private:
    bool is_voter(craft::peer_id_t const& m) const {
        return std::find(voters_.begin(), voters_.end(), m) != voters_.end();
    }

    char const* round_;
    craft::peer_id_t self_;
    std::vector< craft::peer_id_t > voters_;
    std::optional< std::vector< craft::peer_id_t > > eligible_;
    std::set< craft::peer_id_t > seen_;
    size_t counted_{0};
};

// Logs a proposal of `what` that didn't apply. A timeout's outcome is unknown, and losing leadership or the session
// (an InternalLogin that lost its term included) is part of normal operation; anything else is an error.
void log_unapplied_proposal(std::string const& what, std::error_condition const& e) {
    if (e == std::errc::timed_out) {
        LOGW("{} proposal timed out -- outcome unknown, it may still commit", what);
    } else if (e == craft::make_error_condition(craft::craft_error::NOT_LEADER) ||
               e == craft::make_error_condition(craft::craft_error::STALE_TERM)) {
        LOGW("{} not applied: {}", what, e.message());
    } else {
        LOGE("{} proposal failed: {}", what, e.message());
    }
}
} // namespace

// Same CRC16 seed volume.cpp's non-CRAFT write/read path already uses -- keep both paths on one
// checksum algorithm rather than inventing a second one for CRAFT slots.
constexpr homestore::csum_t k_craft_crc16_seed = 0x8005;

// Empty and all-zeros slots carry none. A fetched data slot without it is refused and stays missing, never journalled,
// because alloc_write_data() would read past a short buffer, and an empty one would install a slot with no bytes
// under its checksums. So is one whose bytes don't match its checksums (one per LBA): journalled, they would be
// served and read back as the slot's, and every read would fail on them. A responder serves a slot's bytes only while
// its blocks are its own (CraftReplDev::fill_payload()); this is the requester's own check, in case one didn't.
bool carries_payload(JournalSlot const& slot, uint32_t lba_size) {
    if (slot.is_empty || slot.all_zeros) return true;
    if (slot.data.size != slot.len_bytes) return false;
    if (slot.len_bytes == 0) return true;
    if (slot.data.iovs.size() != 1 || slot.data.iovs[0].iov_len < slot.len_bytes) return false;
    if (lba_size == 0 || slot.len_bytes % lba_size != 0 || slot.csums.size() != slot.len_bytes / lba_size) return false;
    auto const* bytes = static_cast< uint8_t const* >(slot.data.iovs[0].iov_base);
    for (size_t i = 0; i < slot.csums.size(); ++i) {
        if (crc16_t10dif(k_craft_crc16_seed, bytes + i * lba_size, lba_size) != slot.csums[i]) return false;
    }
    return true;
}

// ─── HomeStore journal backend ────────────────────────────────────────────────
//
// Each log slot is: [CraftJournalEntry header][csum_t per LBA][serialized multi_blk_id bytes].
// The payload (HS_DATA_LINKED) is written directly to the data service; only the
// block reference is stored here. The checksum array is empty for all_zeros slots
// (no data, nothing to sum) and otherwise has exactly len/lba_size entries, computed
// on the write path while the data is still in memory (see CraftReplDev::write()).

static constexpr uint32_t k_journal_magic = 0xC4AF5AFE; // "CRAFT SAFE" — corrupt or non-CRAFT slots fail this
static constexpr uint8_t k_journal_version = 1;

// On-disk format: magic first so recovery can rule out corruption or log slots not written by
// this code before reading anything else. version follows so the rest of the layout can evolve
// without breaking the magic check. lsn is stored redundantly for self-describing recovery and
// cross-checking against the log-store sequence number. lba and len are BYTES (byte-addressed
// API contract), not block units.
//
// No CRC field: HomeStore's log_group_header already checksums the entire record body on every
// append and verifies it on read/recovery replay (LogGroup::compute_crc, log_group.cpp; checked
// in log_stream.cpp and log_dev.cpp, hard failure on mismatch) -- a CRAFT-level CRC would be
// redundant. magic/version only rule out a garbage or non-CRAFT slot, not a bit flip; that's
// covered one layer down instead of here.
#pragma pack(push, 1)
struct CraftJournalEntry {
    uint32_t magic;
    uint8_t version;
    uint64_t term;
    int64_t lsn;
    lba_t lba;
    lba_count_t len;
    uint8_t all_zeros;
};
#pragma pack(pop)
static_assert(sizeof(CraftJournalEntry) == 34,
              "CraftJournalEntry is a persisted on-disk format -- "
              "a layout change here is a format migration, not a code change");

// Upper bound on a single write()/read() request's byte length -- both are client-wire-reachable
// (S9 CraftConnector), so len is untrusted input. Three concrete failure modes this closes, all
// reachable from a single malformed/adversarial request without this bound:
//   - read_impl() would allocate O(nlbas) heap (a std::vector<Source>/<bool> sized to len/lba_size_)
//     with no cap -- a multi-terabyte len drives a multi-gigabyte allocation attempt (OOM) from one
//     request.
//   - write()'s len is narrowed to lba_count_t (uint32_t) before being journaled
//     (CraftJournalEntry::len is also uint32_t, an on-disk format constraint); an unbounded len could
//     silently truncate to a value whose own nlbas is 0, permanently stalling commit_impl() on that
//     slot forever (nlbas==0 there is a hard abort, not a skip).
//   - nlbas computed from an unbounded len can itself land on exactly 0 (len/lba_size_ truncating a
//     huge value down via uint32_t wraparound), which would underflow end_lba = start_lba + nlbas - 1
//     into a near-UINT64_MAX range fed straight to the index/BTree.
// Byte offset of the csum_t array within a slot's blob (right after the fixed header).
static constexpr uint32_t k_csum_array_offset = sizeof(CraftJournalEntry);

// Byte offset of the serialized multi_blk_id within a slot's blob, given how many csum_t entries
// precede it.
static uint32_t blkid_offset(uint32_t nlbas) {
    return k_csum_array_offset + nlbas * static_cast< uint32_t >(sizeof(homestore::csum_t));
}

// Total blob size for a slot: header + csum array + serialized blkid.
static uint32_t slot_blob_size(uint32_t nlbas, uint32_t blkid_sz) { return blkid_offset(nlbas) + blkid_sz; }

// ─── HomeStore journal backend ─────────────────────────────────────────────────
//
// Production backend: wraps a HomeStore home_log_store.

class HomeStoreCraftJournalBackend : public CraftJournalBackend {
public:
    explicit HomeStoreCraftJournalBackend(shared< homestore::home_log_store > logstore, uint64_t vol_ordinal,
                                          uint32_t lba_size) :
            logstore_{std::move(logstore)}, vol_ordinal_{vol_ordinal}, lba_size_{lba_size} {}

    // Allocate blocks via the HomeStore data service and write the payload: zero-copy when the bytes are one iovec of
    // exactly data.size bytes at an aligned address. application_hint routes the allocation to this volume's chunk
    // set via VolumeChunkSelector. Returns the allocated multi_blk_id on success.
    async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const& data,
                                                             lba_count_t /* len */) override {
        // HomeStore writes as many bytes as the iovecs hold (VirtualDev::async_writev() adds up their lengths), not
        // data.size; and with direct I/O, a device refuses a buffer that isn't aligned to its block (EINVAL). The
        // callers check for one iovec at least data.size long (write(), carries_payload()), and a fetched slot's bytes
        // sit wherever they landed in the peer's reply. So bytes in any other shape are copied into one iovec that
        // is, as HomeStore does with the bytes a peer pushes or serves it (repl_req_ctx::save_pushed_data(),
        // save_fetched_data()).
        auto const align = homestore::data_service().get_align_size();
        bool const as_is = data.iovs.size() == 1 && data.iovs[0].iov_len == data.size &&
            reinterpret_cast< uintptr_t >(data.iovs[0].iov_base) % align == 0;
        std::optional< sisl::io_blob_safe > copy;
        sisl::sg_list copied;
        if (!as_is) {
            if (data.size == 0 || data.size > std::numeric_limits< uint32_t >::max()) {
                LOGE("alloc_write_data: can't write {} bytes", data.size);
                co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            }
            copy.emplace(static_cast< uint32_t >(data.size), align);
            uint64_t off = 0;
            for (auto const& v : data.iovs) {
                if (off == data.size) break;
                auto const n = std::min< uint64_t >(v.iov_len, data.size - off);
                std::memcpy(copy->bytes() + off, v.iov_base, n);
                off += n;
            }
            if (off != data.size) {
                LOGE("alloc_write_data: the iovecs hold {} of {} bytes", off, data.size);
                co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            }
            copied = sisl::sg_list{.size = data.size, .iovs = {iovec{copy->bytes(), data.size}}};
        }
        homestore::blk_alloc_hints hints;
        hints.application_hint = vol_ordinal_;
        homestore::multi_blk_id blkid{};
        auto res = co_await homestore::data_service().async_alloc_write(as_is ? data : copied, hints, blkid);
        if (!res) {
            LOGE("async_alloc_write failed: {}", res.error().message());
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        co_return blkid;
    }

    status commit_data(homestore::multi_blk_id const& blkid, bool recovering) override {
        if (!blkid.is_valid()) return ok();
        if (!recovering) return commit_blks(blkid, false);
        // Only the blocks the allocator lost with the restart, those no checkpoint persisted (written after the last
        // one before a crash): it has held the rest since the load, and once HomeStore has started it refuses to
        // persist them again. Nothing else allocates in this volume's chunks before its recovery is done. recommit: the
        // recovery may run after HomeStore's start, when commit_blk() no longer reserves in memory.
        auto pieces = blkid.iterate();
        while (auto const piece = pieces.next()) {
            if (homestore::data_service().is_blk_alloced(*piece)) continue;
            if (auto r = commit_blks(homestore::multi_blk_id{*piece}, true); !r) return r;
        }
        return ok();
    }

    static status commit_blks(homestore::multi_blk_id const& blkid, bool recommit) {
        if (auto r = homestore::data_service().commit_blk(blkid, recommit); !r) {
            LOGE("commit_blk {} failed: {}", blkid.to_string(), r.error().message());
            return std::unexpected(r.error());
        }
        return ok();
    }

    // Serialize the journal entry (header + csum array + blkid) and write it to the log store.
    async_status write_slot(int64_t lsn, uint64_t term, lba_t lba, lba_count_t len, homestore::multi_blk_id blkid,
                            bool all_zeros, std::vector< homestore::csum_t > const& csums) override {
        CraftJournalEntry hdr{
            k_journal_magic, k_journal_version, term, lsn, lba, len, static_cast< uint8_t >(all_zeros)};
        uint32_t nlbas = static_cast< uint32_t >(csums.size());
        uint32_t blkid_sz = blkid.serialized_size();
        auto const blob = std::make_shared< sisl::io_blob_safe >(slot_blob_size(nlbas, blkid_sz));
        std::memcpy(blob->bytes(), &hdr, sizeof(CraftJournalEntry));
        if (nlbas > 0) {
            std::memcpy(blob->bytes() + k_csum_array_offset, csums.data(), nlbas * sizeof(homestore::csum_t));
        }
        sisl::blob blkid_blob = blkid.serialize(); // non-owning view — copy before blkid goes out of scope
        // Internal HomeStore-API contract, not client-reachable: serialize() must return exactly
        // serialized_size() bytes, or the memcpy below overreads blkid_blob's owned buffer.
        DEBUG_ASSERT_EQ(blkid_blob.size(), blkid_sz, "multi_blk_id::serialize() size mismatch");
        std::memcpy(blob->bytes() + blkid_offset(nlbas), blkid_blob.cbytes(), blkid_sz);
        // Bridge write_async (callback) to co_await via value_awaitable<bool>.
        //   • Deadlock-safe: the callback posts va->complete() to a worker reactor via run_on_forget,
        //     decoupling coroutine resume from LogDev::m_flush_mtx. Workers only: the flush runs on
        //     HomeStore's log flush reactor, and iomgr runs a message bound for the caller's own reactor
        //     inline (LogDev::on_flush_completion hands off to random_worker for the same reason). In production
        //     HomeBlocks always has the repl data service (homeblks_impl.cpp:310,317), so the callback fires
        //     synchronously inside flush() -> on_flush_completion(), which executes under flush_guard() (non-recursive
        //     std::unique_lock on m_flush_mtx, log_dev.hpp:718). LogDev::read(), rollback(), and
        //     truncate() all take flush_guard() unconditionally, so any journal op issued from the
        //     continuation would self-deadlock without this dispatch.
        //   • INLINE-safe: if write_async fires the callback before await_suspend returns (INLINE
        //     log-dev mode used by solo_repl_dev, append_async -> flush_if_necessary()), value_awaitable::
        //     await_suspend atomically detects k_done and returns false so the coroutine never suspends —
        //     no UB from frame destruction inside the callback.
        //   • blob lifetime: write_async keeps only a view of blob, until HomeStore flushes it -- which may be
        //     after this write timed out and returned (below). The completion callback owns blob, so it lives
        //     until then; a write HomeStore never completes leaks it, with the partition it faulted.
        //
        // KNOWN RISK (lost completion -> permanent suspension): write_async's callback isn't
        // guaranteed to fire, verified against homestore source (log_dev.cpp, log_store.cpp). Two
        // triggers, one failure mode:
        //   - shutdown: write_async returns -1 without invoking the callback when the log store or
        //     logdev is stopping (log_store.cpp:48,71; log_dev.cpp:293,301 -- append_async's own
        //     is_stopping() check). On success it returns LogDev's internal m_log_idx, which starts
        //     at 0 for a fresh logdev and is NOT the lsn/dLSN passed in -- only < 0 means stopping.
        //     Guarded below.
        //   - journal I/O error: the flush path returns on a sync_pwritev failure BEFORE calling
        //     on_flush_completion (log_dev.cpp:531-539) -- no return-value signal. Needs a HomeStore fix
        //     propagating the error into the completion path itself (SDSTOR-24993); until then the wait
        //     has a deadline (craft_journal_write_timeout_ms) and fails timed_out past it.
        auto w = std::make_shared< JournalWriteDeadlines::Wait >();
        auto write_ret = logstore_->write_async(
            static_cast< homestore::logstore_seq_num_t >(lsn), *blob, nullptr,
            [w, blob, lsn](homestore::logstore_seq_num_t, sisl::io_blob&, homestore::logdev_key, void*) mutable {
                DEBUG_ASSERT(!iomanager.am_i_worker_reactor(),
                             "journal write lsn={} completed by a flush on a worker reactor, which the hand-off below "
                             "can pick and run inline under the flush lock",
                             lsn);
                if (iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                                            [w = std::move(w)]() mutable { w->complete(true); }) == 0) {
                    LOGE("journal write lsn={} written, but no worker reactor took its resume: its deadline ends the "
                         "wait",
                         lsn);
                }
            });
        if (write_ret < 0) {
            LOGE("write_async rejected lsn={}: log store or logdev is stopping; callback will not fire", lsn);
            co_return std::unexpected(make_error_condition(std::errc::operation_not_supported));
        }
        // Never without one: a write HomeStore never completes would hold what awaits it, and a shutdown, forever.
        auto ms = HB_DYNAMIC_CONFIG(craft_journal_write_timeout_ms);
        if (ms == 0) ms = homeblkscfg::HomeBlksSettingsT{}.craft_journal_write_timeout_ms;
        deadlines_.add(w, JournalWriteDeadlines::clock::now() + std::chrono::milliseconds{ms});
        if (!co_await w->done) {
            LOGE("journal write lsn={} not completed within its deadline -- it may still land", lsn);
            co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
        }
        DEBUG_ASSERT(iomanager.this_reactor() != homestore::logstore_service().flush_reactor(),
                     "journal write lsn={} resumed on the log flush reactor, under its flush lock", lsn);
        co_return ok();
    }

    void expire_overdue() override { deadlines_.sweep(JournalWriteDeadlines::clock::now()); }

    // On one worker reactor other than the caller's, never inline, because a detached coroutine runs inline until its
    // first suspension: started from the apply queue, a runner whose fetch reads synchronously first (a journal read,
    // an in-process peer) would hold the queue, and every Sync and login behind it, for that whole read.
    //
    // random_worker sends to exactly one reactor (least_busy_io would send to every IO reactor, starting several
    // runners). iomgr runs a message inline when its target is the caller's own reactor, so such a delivery is
    // declined (draw_off_caller()) and another worker is drawn, up to k_spawn_draws times. If every draw is the caller
    // (it is the only worker, or unlucky), returns false and the runner starts from HomeBlocks' sweep instead
    // (start_catch_up_runner()): that timer runs on a user reactor, never a worker, so its first draw is never the
    // caller. Not a dedicated user reactor, because HomeBlocks' all_user timers would be registered on it too, and
    // iomgr can fire one there after its teardown. Throws if no reactor took a message.
    static constexpr int k_spawn_draws = 8;
    bool spawn(std::function< void() > fn) override {
        auto const task = std::make_shared< std::function< void() > >(std::move(fn));
        auto const deliver = [](auto const& msg) {
            return iomanager.run_on_forget(iomgr::reactor_regex::random_worker, msg);
        };
        for (int draw = 0; draw < k_spawn_draws; ++draw) {
            switch (draw_off_caller(deliver, task)) {
            case SpawnDraw::delivered:
                return true;
            case SpawnDraw::not_taken:
                throw std::runtime_error("catch-up spawn: no worker reactor took the runner");
            case SpawnDraw::ran_inline:
                break;
            }
        }
        return false;
    }

    // Reads and parses a slot's blob back into a JournalSlot. read_sync is a blocking call (no async
    // log-read API exists in HomeStore today) -- acceptable here: callers are commit/apply (inherently
    // serial) and startup-only overlay rebuild, neither of which needs concurrency on this path.
    async_result< JournalSlot > read_slot(int64_t lsn) override {
        homestore::log_buffer buf;
        try {
            // Throws std::out_of_range for a truncated or never-appended seq_num -- not an I/O error.
            buf = logstore_->read_sync(static_cast< homestore::logstore_seq_num_t >(lsn));
        } catch (std::out_of_range const&) {
            co_return std::unexpected(std::make_error_condition(std::errc::result_out_of_range));
        }

        // Validate-before-trust: check the blob is large enough for each region before reading any
        // length field out of it, so a truncated/corrupt record fails cleanly instead of overreading.
        if (buf.size() < sizeof(CraftJournalEntry)) {
            LOGE("read_slot lsn={} blob too small for header: size={}", lsn, buf.size());
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        CraftJournalEntry hdr;
        std::memcpy(&hdr, buf.bytes(), sizeof(CraftJournalEntry));
        if (hdr.magic != k_journal_magic || hdr.version != k_journal_version) {
            LOGE("read_slot lsn={} bad magic/version: magic={:#x} version={}", lsn, hdr.magic, hdr.version);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }

        JournalSlot slot;
        slot.lsn = hdr.lsn;
        slot.term = hdr.term;
        // Corruption / misplaced-record guard: hdr.lsn is a redundant copy of the seq_num this record
        // was written under. A mismatch means a corrupt on-disk blob (or, in principle, a misrouted
        // log-store sequence number) -- either way, trusting the record's other fields (lba/len/blkid)
        // from here on would be unsafe.
        if (hdr.lsn != lsn) {
            LOGE("read_slot lsn={} hdr.lsn={} mismatch -- corrupt or misplaced record", lsn, hdr.lsn);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        slot.all_zeros = hdr.all_zeros != 0;
        slot.lba_off_bytes = hdr.lba;
        slot.len_bytes = hdr.len;

        // A non-all_zeros slot's len must be a positive multiple of lba_size -- write() enforces this
        // at the client boundary, but a stale/legacy or corrupted on-disk record could still violate
        // it. Must be checked before nlbas is used to derive the csum-array and blkid offsets below:
        // an unvalidated len (e.g. 0, or not lba-aligned) would silently misalign both, deserializing
        // garbage rather than failing cleanly.
        if (!slot.all_zeros && (hdr.len == 0 || hdr.len % lba_size_ != 0)) {
            LOGE("read_slot lsn={} hdr.len={} not a positive multiple of lba_size={} -- malformed record", lsn, hdr.len,
                 lba_size_);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        uint32_t nlbas = slot.all_zeros ? 0 : (hdr.len / lba_size_);
        uint32_t csum_bytes = nlbas * static_cast< uint32_t >(sizeof(homestore::csum_t));
        if (buf.size() < k_csum_array_offset + csum_bytes) {
            LOGE("read_slot lsn={} blob too small for csum array: size={} need={}", lsn, buf.size(),
                 k_csum_array_offset + csum_bytes);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        if (nlbas > 0) {
            slot.csums.resize(nlbas);
            std::memcpy(slot.csums.data(), buf.bytes() + k_csum_array_offset, csum_bytes);
        }

        uint32_t blkid_off = blkid_offset(nlbas);
        if (buf.size() < blkid_off) {
            LOGE("read_slot lsn={} blob too small for blkid: size={} need>={}", lsn, buf.size(), blkid_off);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        sisl::blob blkid_blob{buf.bytes() + blkid_off, buf.size() - blkid_off};
        slot.blkid.deserialize(blkid_blob, /* copy = */ true);

        co_return slot;
    }

    async_status free_data(homestore::multi_blk_id blkid) override {
        auto res = co_await homestore::data_service().async_free_blk(blkid);
        if (!res) {
            LOGE("async_free_blk failed: {}", res.error().message());
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        co_return ok();
    }

    // Reads the raw local entry back off the log store -- the exact bytes write_slot wrote,
    // header + serialized blkid -- and hands the blkid to free_data. Never goes through
    // read_slot/JournalSlot: that type is wire-shared with craft::JournalSlot for peer fetch_data
    // responses and deliberately carries no blkid (meaningless to a remote peer).
    async_status free_slot(int64_t lsn) override {
        homestore::log_buffer buf;
        try {
            buf = logstore_->read_sync(static_cast< homestore::logstore_seq_num_t >(lsn));
        } catch (std::exception const& e) {
            LOGE("free_slot: read_sync failed lsn={}: {}", lsn, e.what());
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (buf.size() < sizeof(CraftJournalEntry)) {
            LOGE("free_slot: entry truncated lsn={} size={}", lsn, buf.size());
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        CraftJournalEntry hdr{};
        std::memcpy(&hdr, buf.bytes(), sizeof(CraftJournalEntry));
        if (hdr.magic != k_journal_magic || hdr.version != k_journal_version) {
            LOGE("free_slot: corrupt or foreign entry lsn={} magic={:#x} version={} -- refusing to free", lsn,
                 hdr.magic, hdr.version);
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (hdr.lsn != lsn) {
            LOGE("free_slot: lsn mismatch requested={} stored={} -- refusing to free", lsn, hdr.lsn);
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (hdr.all_zeros) co_return ok();

        // hdr.len bytes of real data means a non-empty csum array precedes the blkid in this
        // slot's blob -- [header][csums][blkid], not [header][blkid] -- so the blkid offset must
        // skip past the csum array, not assume it starts right after the fixed header.
        uint32_t nlbas = hdr.len / lba_size_;
        uint32_t blkid_off = blkid_offset(nlbas);
        if (buf.size() < blkid_off) {
            LOGE("free_slot: entry truncated lsn={} size={} need>={}", lsn, buf.size(), blkid_off);
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        homestore::multi_blk_id blkid{};
        blkid.deserialize(sisl::blob{buf.bytes() + blkid_off, buf.size() - blkid_off}, true /* copy */);
        co_return co_await free_data(blkid);
    }

    // dest.size must already be set by the caller to blkid's byte length (matches async_alloc_write's
    // own contract -- data_service() sizes the I/O from the sg_list, not from a separate parameter).
    async_status read_data(homestore::multi_blk_id blkid, sisl::sg_list& dest) override {
        auto res = co_await homestore::data_service().async_read(blkid, dest, dest.size, nullptr);
        if (!res) {
            LOGE("async_read failed: {}", res.error().message());
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        co_return ok();
    }

    // The log store's highest seq_num not rolled back: -1 for a store never written to (a new store starts at seq_num
    // 0). A reopened store has its tail once its log replay is done, which is before the device is attached to it.
    async_result< int64_t > tail_lsn() override { co_return static_cast< int64_t >(logstore_->tail_lsn()); }

    // home_log_store::truncate() drops every entry <= upto at once (reading one fails from then on). The log device
    // releases their space at its next device truncation, which HomeStore's resource manager runs periodically; a
    // crash before that brings them back, and the restart reports the older reclaim point, so the device reclaims
    // again. Not past the last entry: truncating beyond the tail would move it (HomeStore's baseline-resync path).
    async_status reclaim_upto(int64_t upto) override {
        upto = std::min< int64_t >(upto, logstore_->tail_lsn());
        if (upto <= static_cast< int64_t >(logstore_->truncated_upto())) co_return ok();
        // truncate() flushes on the calling thread, completing journal writes there: on the log flush reactor, as
        // every other flush, so their hand-off (write_slot) never lands back on this thread under the flush lock.
        auto const truncated = std::make_shared< sisl::async::value_awaitable< bool > >();
        auto const sent = iomanager.run_on_forget(
            homestore::logstore_service().flush_reactor(), [logstore = logstore_, upto, truncated] {
                // Off run_reclaim()'s own handler: a throw here would end this message and leave the reclaim waiting.
                bool ok = false;
                try {
                    ok = logstore->truncate(static_cast< homestore::logstore_seq_num_t >(upto));
                } catch (std::exception const& e) { LOGE("journal truncate to {} threw: {}", upto, e.what()); }
                if (iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                                            [truncated, ok]() mutable { truncated->complete(ok); }) == 0) {
                    // The reclaim has no deadline to end its wait; truncate() has released the flush lock by now.
                    LOGW("journal reclaim to {}: no worker reactor took its resume, resuming on the log flush reactor",
                         upto);
                    truncated->complete(ok);
                }
            });
        if (sent == 0) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
        if (!co_await *truncated) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        co_return ok();
    }
    int64_t reclaimed_upto() const override { return static_cast< int64_t >(logstore_->truncated_upto()); }

private:
    shared< homestore::home_log_store > logstore_;
    uint64_t vol_ordinal_;
    uint32_t lba_size_;
    JournalWriteDeadlines deadlines_;
};

unique< CraftJournalBackend > make_homestore_journal_backend(shared< homestore::home_log_store > logstore,
                                                             uint64_t vol_ordinal, uint32_t lba_size) {
    return std::make_unique< HomeStoreCraftJournalBackend >(std::move(logstore), vol_ordinal, lba_size);
}

// Thin wrapper over homestore::cp_mgr(). One instance is shared by every volume's CraftReplDev.
checkpoint_trigger_fn_t make_homestore_checkpoint_trigger_fn() {
    return [](bool force) -> async_result< bool > {
        // None while HomeStore starts: its data service registers for checkpoints only after the log replay, and a
        // partition reattached once its journal replays may already apply slots by then. Such a checkpoint wouldn't
        // persist their blocks' allocations, yet the durable commit frontier it advanced would keep a restart from
        // committing them again. As if coalesced: a later trigger moves the frontier.
        if (homestore::hs()->is_initializing()) co_return false;
        // true: this call switched over a new checkpoint and its flush completed.
        if (co_await homestore::cp_mgr().trigger_cp_flush(force)) co_return true;
        // cp_mgr().trigger_cp_flush() returns false, synchronously, when a flush is already in
        // progress (cp_mgr.cpp: m_in_flush_phase). That's expected and harmless when force=false
        // (fire_checkpoint_trigger coalesces with any in-flight flush on purpose). Only a force=true
        // false return is a real failure worth surfacing.
        if (!force) co_return false;
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    };
}

// ─── HomeStore RAFT proposer ──────────────────────────────────────────────────

namespace {
// One in-flight proposal: the completion its entry's apply (or the proposal's failure) fulfils.
struct craft_propose_ctx : public homestore::repl_req_ctx {
    sisl::async::value_awaitable< status > promise_;
    std::atomic< bool > completed_{false}; // value_awaitable must complete exactly once
};
} // namespace

// First outcome wins: the apply and the proposal's own failure can both report one.
void complete_proposal(cintrusive< homestore::repl_req_ctx >& ctx, status s) {
    auto* p = dynamic_cast< craft_propose_ctx* >(ctx.get());
    if (p == nullptr || p->completed_.exchange(true, std::memory_order_acq_rel)) return;
    p->promise_.complete(std::move(s));
}

namespace {

// The proposal missed its deadline (craft_raft_propose_timeout_ms). The entry may still commit, so the caller learns
// "outcome unknown", not a rejection; a later commit is still applied, but its completion is dropped.
void expire_proposal(cintrusive< homestore::repl_req_ctx >& ctx) {
    complete_proposal(ctx, std::unexpected(std::make_error_condition(std::errc::timed_out)));
}

// True once ctx has an outcome, or if it isn't one of ours (nothing to expire).
bool proposal_completed(cintrusive< homestore::repl_req_ctx >& ctx) {
    auto* p = dynamic_cast< craft_propose_ctx* >(ctx.get());
    return p == nullptr || p->completed_.load(std::memory_order_acquire);
}
} // namespace

ProposalWaiters::ProposalWaiters() {
    std::random_device rd;
    next_id_ = (static_cast< uint64_t >(rd()) << 32) | rd();
}

uint64_t ProposalWaiters::add(homestore::group_id_t const& group, intrusive< homestore::repl_req_ctx > ctx) {
    std::lock_guard lk{mu_};
    uint64_t id;
    do {
        id = next_id_++;
    } while (id == 0 || waiting_.contains({group, id}));
    waiting_.emplace(std::pair{group, id}, std::move(ctx));
    return id;
}

intrusive< homestore::repl_req_ctx > ProposalWaiters::take(homestore::group_id_t const& group, uint64_t request_id) {
    if (request_id == 0) return nullptr;
    std::lock_guard lk{mu_};
    auto const it = waiting_.find({group, request_id});
    if (it == waiting_.end()) return nullptr;
    auto ctx = std::move(it->second);
    waiting_.erase(it);
    return ctx;
}

size_t ProposalWaiters::pending() const {
    std::lock_guard lk{mu_};
    return waiting_.size();
}

ProposalWaiters& proposal_waiters() {
    static ProposalWaiters waiters;
    return waiters;
}

std::error_condition proposal_error(homestore::ReplServiceError err) {
    switch (err) {
    case homestore::ReplServiceError::NOT_LEADER:
        return craft::make_error_condition(craft::craft_error::NOT_LEADER);
    // The group isn't active, starting or being destroyed: this replica doesn't serve now, as when it recovers.
    case homestore::ReplServiceError::SERVER_IS_JOINING:
    case homestore::ReplServiceError::UNREADY_STATE:
    case homestore::ReplServiceError::SERVER_IS_LEAVING:
    case homestore::ReplServiceError::STOPPING:
        return make_error_condition(volume_error::OFFLINE);
    default:
        return make_error_condition(volume_error::INTERNAL_ERROR);
    }
}

std::optional< std::error_condition > final_proposal_error(std::error_condition const& ec) {
    if (ec.category() != homestore::repl_error_category_inst()) { return ec; }
    switch (auto const err = static_cast< homestore::ReplServiceError >(ec.value())) {
    case homestore::ReplServiceError::NOT_LEADER:
    case homestore::ReplServiceError::SERVER_IS_JOINING:
    case homestore::ReplServiceError::UNREADY_STATE:
    case homestore::ReplServiceError::SERVER_IS_LEAVING:
    case homestore::ReplServiceError::STOPPING:
    case homestore::ReplServiceError::QUIESCENCE_STATE:
    case homestore::ReplServiceError::BAD_REQUEST:
    case homestore::ReplServiceError::NOT_IMPLEMENTED:
        return proposal_error(err);
    default:
        return std::nullopt;
    }
}

void JournalWriteDeadlines::add(shared< Wait > w, clock::time_point deadline) {
    std::lock_guard lk{mu_};
    while (!pending_.empty() && pending_.front().first->completed.load(std::memory_order_acquire))
        pending_.pop_front();
    pending_.emplace_back(std::move(w), deadline);
}

void JournalWriteDeadlines::sweep(clock::time_point now) {
    std::vector< shared< Wait > > expired;
    {
        std::lock_guard lk{mu_};
        std::erase_if(pending_, [&](auto const& e) {
            auto const& [w, deadline] = e;
            if (w->completed.load(std::memory_order_acquire)) return true;
            if (deadline > now) return false;
            expired.push_back(w);
            return true;
        });
    }
    // Outside the lock: failing a wait resumes its writer.
    for (auto const& w : expired)
        w->complete(false);
}

size_t JournalWriteDeadlines::pending() const {
    std::lock_guard lk{mu_};
    return pending_.size();
}

bool ProposalDeadlines::add(intrusive< homestore::repl_req_ctx > ctx, clock::time_point deadline) {
    std::lock_guard lk{mu_};
    if (closed_) return false;
    pending_.emplace_back(std::move(ctx), deadline);
    return true;
}

std::vector< intrusive< homestore::repl_req_ctx > > ProposalDeadlines::close() {
    std::vector< intrusive< homestore::repl_req_ctx > > all;
    std::lock_guard lk{mu_};
    closed_ = true;
    for (auto& entry : pending_)
        all.push_back(std::move(entry.first));
    pending_.clear();
    return all;
}

void ProposalDeadlines::sweep(clock::time_point now) {
    std::vector< intrusive< homestore::repl_req_ctx > > expired;
    {
        std::lock_guard lk{mu_};
        std::erase_if(pending_, [&](auto const& entry) {
            if (proposal_completed(entry.first)) return true;
            if (entry.second > now) return false;
            expired.push_back(entry.first);
            return true;
        });
    }
    // Outside the lock: completing resumes the proposer's caller, which may propose again.
    for (auto const& ctx : expired)
        expire_proposal(ctx);
}

size_t ProposalDeadlines::pending() const {
    std::lock_guard lk{mu_};
    return pending_.size();
}

namespace {
// Awaited apart from the proposer, which waits for its deadline instead: a leader without quorum never answers.
// Success needs nothing more here, as the entry's commit completes the request.
sisl::async::task< void > fail_on_propose_error(homestore::async_status proposed, homestore::group_id_t group,
                                                uint64_t request_id) {
    auto const r = co_await std::move(proposed);
    if (r) co_return;
    auto const err = final_proposal_error(r.error());
    if (!err) co_return;
    auto const ctx = proposal_waiters().take(group, request_id);
    if (!ctx) co_return; // already committed, or the proposer gave up waiting
    complete_proposal(ctx, std::unexpected(*err));
}

class HomeStoreCraftRaftProposer : public CraftRaftProposer {
public:
    HomeStoreCraftRaftProposer(shared< homestore::repl_dev > rd, craft::peer_id_t replica_id) :
            rd_{std::move(rd)}, my_id_{replica_id} {}

    // The group's stage before its RAFT server, which the reaper frees a while after the destroy commits.
    // ponytail: the check and the access aren't atomic; a guard needs HomeStore's accessors to count themselves in the
    // drain its teardown waits for (protected today).
    bool is_leader() const override { return !is_going_away(*rd_) && rd_->is_leader(); }
    craft::peer_id_t my_id() const override { return my_id_; }
    // get_replication_quorum() lists every config member, learners included; get_replication_status() (complete
    // only on the leader) says which of them can vote.
    std::vector< craft::peer_id_t > voters() const override {
        if (is_going_away(*rd_)) return {};
        auto ids = rd_->get_replication_quorum();
        for (auto const& p : rd_->get_replication_status())
            if (!p.can_vote) std::erase(ids, p.id_);
        return ids;
    }
    std::vector< craft::peer_id_t > config_members() const override {
        if (is_going_away(*rd_)) return {};
        return rd_->get_replication_quorum();
    }
    bool is_ready_for_traffic() const override { return !is_going_away(*rd_) && rd_->is_ready_for_traffic(); }
    craft::peer_id_t leader_id() const override {
        return is_going_away(*rd_) ? craft::peer_id_t{} : rd_->get_leader_id();
    }
    // nuraft's last accepted index and response timer for each peer. HomeStore lists this member too.
    std::vector< PeerLogPosition > peer_log_positions() const override {
        std::vector< PeerLogPosition > positions;
        if (is_going_away(*rd_)) return positions;
        for (auto const& p : rd_->get_replication_status()) {
            if (p.id_ == my_id_) continue;
            auto const us = std::min< uint64_t >(p.last_succ_resp_us_, std::numeric_limits< int64_t >::max());
            positions.push_back(PeerLogPosition{.id = p.id_,
                                                .idx = static_cast< int64_t >(p.replication_idx_),
                                                .since_reply = std::chrono::microseconds{static_cast< int64_t >(us)}});
        }
        return positions;
    }
    // Only on the leader: HomeStore reads the RAFT server's log without checking that it exists, and at a reattach
    // (which runs on_become_leader()) it doesn't yet. is_leader() checks it.
    int64_t last_log_index() const override {
        return is_leader() ? static_cast< int64_t >(rd_->get_last_append_lsn()) : -1;
    }

    // The entry carries a request id, under which the group's listener finds ctx when the entry commits here and
    // completes it with the apply's outcome. A leader without quorum would wait out the outage: expire_overdue()
    // completes it with timed_out instead, and the caller then resumes inside it.
    async_status propose(sisl::blob header, sisl::blob key,
                         std::optional< std::chrono::steady_clock::time_point > until) override {
        auto const type = craft_entry_type(header);
        if (!type) co_return std::unexpected(make_error_condition(volume_error::INVALID_ENTRY));
        auto ctx = intrusive< craft_propose_ctx >{new craft_propose_ctx()};
        // Tracked even without a deadline, for stop() to complete it.
        auto const ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        auto deadline = ms > 0 ? ProposalDeadlines::clock::now() + std::chrono::milliseconds{ms}
                               : ProposalDeadlines::clock::time_point::max();
        if (until) deadline = std::min(deadline, *until);
        if (!deadlines_.add(ctx, deadline))
            co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
        auto const group = rd_->group_id();
        auto const request_id = proposal_waiters().add(group, ctx);
        auto const msg = make_craft_message(*type, request_id, key);
        detail::detach(fail_on_propose_error(rd_->propose(sisl::blob{msg.data(), static_cast< uint32_t >(msg.size())}),
                                             group, request_id));
        auto outcome = co_await ctx->promise_;
        proposal_waiters().take(group, request_id);
        co_return outcome;
    }

    void expire_overdue() override { deadlines_.sweep(ProposalDeadlines::clock::now()); }

    void stop() override {
        for (auto const& ctx : deadlines_.close())
            expire_proposal(ctx);
    }

private:
    shared< homestore::repl_dev > rd_;
    craft::peer_id_t my_id_;
    ProposalDeadlines deadlines_;
};
} // namespace

unique< CraftRaftProposer > make_homestore_raft_proposer(shared< homestore::repl_dev > rd,
                                                         craft::peer_id_t replica_id) {
    return std::make_unique< HomeStoreCraftRaftProposer >(std::move(rd), replica_id);
}

#ifdef _PRERELEASE
intrusive< homestore::repl_req_ctx > make_test_proposal_ctx() {
    return intrusive< craft_propose_ctx >{new craft_propose_ctx()};
}

std::optional< status > take_test_proposal_outcome(intrusive< homestore::repl_req_ctx > const& ctx) {
    auto* p = dynamic_cast< craft_propose_ctx* >(ctx.get());
    if (p == nullptr || !p->promise_.await_ready()) return std::nullopt;
    return p->promise_.await_resume();
}
#endif

// ─── constructor ──────────────────────────────────────────────────────────────

CraftReplDev::CraftReplDev(volume_id_t vol_id, unique< CraftJournalBackend > journal, uint32_t lba_size,
                           shared< VolumeIndexTable > indx_tbl, unique< CraftStateStore > state_store,
                           unique< CraftRaftProposer > raft_proposer) :
        vol_id_{vol_id},
        journal_{std::move(journal)},
        lba_size_{lba_size},
        indx_tbl_{std::move(indx_tbl)},
        raft_listener_{this},
        owned_raft_proposer_{std::move(raft_proposer)},
        raft_proposer_{owned_raft_proposer_.get()},
        sync_lsn_interval_{static_cast< int64_t >(HB_DYNAMIC_CONFIG(sync_rs_commit_lsn_interval))},
        watchdog_timeout_ns_{HB_DYNAMIC_CONFIG(craft_watchdog_timeout_ms) * 1'000'000ULL},
        state_store_{std::move(state_store)} {
    // Built once: every write's piggybacked commit uses them.
    if (indx_tbl_) {
        index_ops_ = IndexOps{[this](lba_t s, lba_t e, std::unordered_map< lba_t, BlockInfo >& info) {
                                  return indx_tbl_->write_to_index(s, e, info);
                              },
                              [this](lba_t s, lba_t e, std::vector< homestore::blk_id >& freed) {
                                  return indx_tbl_->delete_lba_range(s, e, freed);
                              }};
    }
}

CraftReplDev::~CraftReplDev() = default;

// ─── get_rs_commit_lsn ────────────────────────────────────────────
// Snapshot the in-memory partition state under state_mu_ for consistency with
// write() which updates state_ under the same lock.

async_result< RsCommitLsnReply > CraftReplDev::get_rs_commit_lsn(uint64_t term, bool is_login,
                                                                 uint64_t requester_raft_term) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // Same as fetch_data(): a faulted member answers nothing, so it can't count toward anyone's quorum.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("get_rs_commit_lsn rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    RsCommitLsnReply reply;
    bool raised = false;
    {
        std::lock_guard lk{state_mu_};
        // A pending joiner's last_append_lsn says nothing of the slots below the client's swap to it: counted toward a
        // login's quorum, with the member that holds an acked slot down, it could set the watermark below that slot,
        // and the login would truncate it. It answers no login poll, as a non-responder; its own, as a leader,
        // included, so it leads no login either (it hands leadership off). Checked under the lock the reply is read
        // and the fence raised under: a login applied in between would make it pending after the check.
        if (is_login && pending_joiner_locked()) {
            LOGD("login poll rejected: a joiner still catching up to the client's swap point");
            co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
        }
        // A joiner settled with no client (still a joiner, not pending) holds every slot of the sessions it knows. It
        // may have missed a login since (neither polled nor applied it yet), and that client's writes may have gone
        // around it: then this login's term is past the next one after those it knows, since a leader picks one above
        // every session, fence and abort it knows of (next_login_term_locked()), the missed login's included. It
        // answers only the login next after them.
        if (is_login && durable_.joiner && term != std::max(state_.term, aborted_upto_) + 1) {
            LOGD("login poll rejected: a joiner settled at session term {} (aborted up to {}), polled for {}: it may "
                 "have missed a login",
                 state_.term, aborted_upto_, term);
            co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
        }
        // The RAFT-term fence again, under the lock note_raft_term() records a term under: a term recorded after the
        // responder's first check is seen here, before the poll fences anything.
        if (requester_raft_term != 0 && requester_raft_term < durable_.raft_term) {
            LOGW("peer poll refused: it is from a leader of RAFT term {}, and this member has committed an entry of "
                 "term {}",
                 requester_raft_term, durable_.raft_term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // Fence, then read, under the one lock: a write past write()'s check has already moved last_append_lsn, and
        // every later one is turned away. `term` is the new session's: writes below it are refused until its login
        // installs or aborts. A poll at or below the fence or an aborted term leaves it (D6): after LoginAborted
        // lowered it, a delayed poll for that login must not raise it again, since nothing would lower it a second
        // time.
        if (is_login && term > std::max(fence_term_, aborted_upto_)) {
            LOGI("login poll: fencing writes below term {} (session term {})", term, state_.term);
            fence_term_ = term;
            durable_.fence_term = term;
        }
        // A repeated poll for the same login counts as fenced too, so it waits for the fence to be durable as well: the
        // first poll's persist may still be running, or may have failed.
        raised = is_login && fence_term_ == term;
        // The term counts a login committed but not yet applied: a leader that hasn't learned of that commit mustn't
        // pass a poll at the replaced session's term.
        // client_quiet_ms: a leader whose lease calls the client quiet asks before it ends the session
        // (lease_logout()). snapshot_receiving (snapshot_receiving_locked()): a member installing a snapshot, or short
        // of the read gate one left, or a joiner short of the client's swap point, one settled for a clientless session
        // too: a client logging in later may route its writes around it again, and pending_joiner_locked() then says
        // so, after the pin is gone. Only reaching a client's swap point (which pending_joiner_locked() records,
        // clearing the flag) makes it an ordinary member.
        reply = {.lsns = {state_.commit_lsn, state_.last_append_lsn},
                 .term = std::max(state_.term, login_fence_term_),
                 .fence_term = fence_term_,
                 .client_quiet_ms = client_quiet_ms(),
                 .snapshot_receiving = snapshot_receiving_locked()};
    }
    // Durable before the reply: a restart must not lift the fence (resync.md §4.6, I8). The fence holds in memory
    // meanwhile; a persist that fails answers nothing, so this member doesn't count toward the login's quorum. A
    // persist round always writes the current image, so a later one makes up for an earlier failure.
    if (raised) {
        if (auto r = co_await persist_state(); !r) {
            LOGE("login poll: persisting the fence at term {} failed: {}", term, r.error().message());
            co_return std::unexpected(r.error());
        }
    }
    co_return reply;
}

// ─── login poll (S7 / SDSTOR-22889) ───────────────────────────────────────────

async_result< CraftReplDev::LoginPoll > CraftReplDev::login_poll(uint64_t term, uint64_t new_term,
                                                                 std::function< bool() > const& expired, bool* fenced) {
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_poll rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (raft_proposer_ == nullptr || peer_fetcher_ == nullptr)
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    if (!leading_here()) co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    auto self = shared_from_this();

    // This member quiesces too: otherwise an old write acked by it and a member the poll misses could land above the
    // watermark, and the login's truncation would drop an acked write.
    // From here this member may be fenced (in memory first, even if the persist below fails).
    if (fenced != nullptr) *fenced = true;
    auto own = co_await get_rs_commit_lsn(new_term, /*is_login=*/true);
    if (!own) co_return std::unexpected(own.error());
    if (expired && expired()) {
        LOGW("login_poll: the login's deadline passed while its fence was persisted -- not broadcasting term={}",
             new_term);
        co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
    }
    // Already past this round's term here: the poll can only fail STALE_TERM, so don't wait for every member.
    if (own->term > term) {
        LOGW("login_poll: this member is already at term {}, past {} -- a newer login exists", own->term, term);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    auto polled = co_await peer_fetcher_->poll_quorum_lsns(new_term, /*is_login=*/true, peer_fetch_timeout_ms_);
    if (!polled) {
        LOGE("login_poll: quorum poll failed: {}", polled.error().message());
        co_return std::unexpected(polled.error());
    }
    // Rechecked after the await, as any of these can change during it.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_poll: partition faulted during the poll -- abandoning term={}", term);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (!leading_here()) {
        LOGW("login_poll: lost leadership during the poll -- abandoning term={}", term);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    }
    LoginPoll result;
    {
        // A login committed meanwhile (say, an earlier attempt's InternalLogin whose proposal timed out) leaves this
        // round's term stale, though no member may have applied it yet.
        std::lock_guard lk{state_mu_};
        if (login_fence_term_ > term) {
            LOGW("login_poll: a login at term {} committed during the poll, past {}", login_fence_term_, term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // Read after the poll, not before: a Sync committed meanwhile (an old-session round's, say) moves this
        // member's frontier, and the watermark mustn't fall below the committed prefix.
        result.rs_commit_lsn = state_.last_append_lsn;
    }
    uint64_t newest_term = own->term;
    uint64_t highest_fence = own->fence_term;
    // Only distinct voters other than this leader count toward quorum; every other reply still feeds the watermark
    // (VoterTally). A member that isn't fenced at new_term (it kept a fence above it, or applied an abort of new_term
    // this leader hasn't) could still ack an old-session write: it neither counts nor feeds the watermark.
    VoterTally tally{"login_poll", raft_proposer_->my_id(), raft_proposer_->voters()};
    for (auto const& p : *polled) {
        highest_fence = std::max(highest_fence, p.reply.fence_term);
        if (p.reply.fence_term != new_term) continue;
        if (tally.add(p.member) == VoterTally::Reply::drop) continue;
        newest_term = std::max(newest_term, p.reply.term);
        result.rs_commit_lsn = std::max(result.rs_commit_lsn, p.reply.lsns.last_append_lsn);
        if (!p.member.is_nil() && std::ranges::find(result.quiesced, p.member) == result.quiesced.end())
            result.quiesced.push_back(p.member);
    }
    if (newest_term > term) {
        LOGW("login_poll: a member is already at term {}, past {} -- a newer login exists", newest_term, term);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    if (highest_fence > new_term) {
        // Another leader's login fenced it above this one and hasn't finished: the next attempt goes above that fence.
        LOGW("login_poll: a member is fenced at term {}, past {} -- an unfinished login exists", highest_fence,
             new_term);
        std::lock_guard lk{state_mu_};
        seen_fence_term_ = std::max(seen_fence_term_, highest_fence);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    if (!tally.has_quorum()) {
        LOGW("login_poll: {} distinct voter(s) + self < quorum {} -- login fails", tally.counted(),
             tally.quorum_size());
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NO_QUORUM));
    }
    LOGI("login_poll: session {} -> {}, rs_commit_lsn={} from {} quiesced member(s)", term, new_term,
         result.rs_commit_lsn, result.quiesced.size());
    co_return result;
}

async_result< std::vector< int64_t > > CraftReplDev::login_resolve(int64_t rs_commit_lsn, uint64_t term,
                                                                   std::vector< craft::peer_id_t > quiesced,
                                                                   Canceller* cancel,
                                                                   std::function< bool() > const& expired) {
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_resolve rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    {
        // A login committed since the poll has replaced this session: the writes in flight may be the new session's.
        std::lock_guard lk{state_mu_};
        if (!session_current_locked(term)) {
            LOGW("login_resolve: session {} was replaced -- abandoning rs_commit_lsn={}", term, rs_commit_lsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
    }
    // The poll quiesced this member's writes; one still in flight would leave its slot unresolved, so wait for each to
    // land (published, not acked).
    // Only the replaced session's writes, which the poll fenced: a newer login applying meanwhile lets its own session
    // write, and those must not hold this drain (C2). The session check above and this wait aren't atomic.
    Canceller never;
    if (!co_await drain_writes(term, cancel ? *cancel : never)) {
        LOGW("login_resolve: deadline passed waiting for session {}'s writes in flight", term);
        co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
    }
    auto pre = co_await pre_resolve_slots(rs_commit_lsn, term, std::move(quiesced), expired);
    if (!pre) co_return std::unexpected(pre.error());
    // Rechecked after the await: a partition that faulted meanwhile can't vouch for these verdicts (a Sync that
    // faulted it never raised the settled floor, say).
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_resolve: partition faulted during pre-resolution -- abandoning rs_commit_lsn={}", rs_commit_lsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (!pre->unresolved.empty()) {
        LOGW("login_resolve: {} slot(s) <= {} unresolved (first {}) -- login fails, nothing proposed",
             pre->unresolved.size(), rs_commit_lsn, *std::ranges::min_element(pre->unresolved));
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NO_QUORUM));
    }
    co_return std::move(pre->empty_slots);
}

async_status CraftReplDev::login_sync(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                                      std::vector< int64_t > empty_slots, uint64_t term, uint64_t login_term) {
    DEBUG_ASSERT(watermark_mu_.holds(lock), "login_sync without holding watermark_mu_");
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_sync rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    auto self = shared_from_this();
    // Proposed even if rs_commit_lsn is already covered: the entry carries the new client's token and the verdicts,
    // each member's apply re-runs its catch-up up to rs_commit_lsn, and the check below is then about this entry.
    auto const proposed = co_await propose_sync(lock, rs_commit_lsn, client_token, empty_slots, term, login_term);
    // Checked whatever the outcome: a fault during the proposal outranks its failure or timeout.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_sync: partition faulted during SyncRSCommitLSN({})", rs_commit_lsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (!proposed) co_return std::unexpected(proposed.error());

    // The entry has applied here (a proposal completes after its apply). An earlier login's timed-out InternalLogin
    // may have committed meanwhile, replacing the session without moving commit_lsn.
    std::lock_guard lk{state_mu_};
    if (!session_current_locked(term)) {
        LOGW("login_sync: term moved past the login's ({} -> {}) during SyncRSCommitLSN({})", term, state_.term,
             rs_commit_lsn);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    // InternalLogin will truncate to rs_commit_lsn, so this member must be exactly there, and stay there. A commit run
    // never moves commit_lsn past last_append_lsn, which the poll left at or below the watermark here, so no run, going
    // or to come, can pass it: there's nothing to wait for. Holding a slot past it (or having applied a Sync past it),
    // an earlier round's timed-out Sync committed late and the watermark is stale; short of it, a slot login_resolve()
    // settled is somehow still missing. Either way the login fails and the client retries.
    if (state_.last_append_lsn > rs_commit_lsn || applied_sync_lsn_ > rs_commit_lsn) {
        LOGW("login_sync: last_append_lsn {} (commit_lsn {}) / applied Sync {} past the login's watermark {} -- a late "
             "Sync; login fails",
             state_.last_append_lsn, state_.commit_lsn, applied_sync_lsn_, rs_commit_lsn);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NO_QUORUM));
    }
    if (state_.commit_lsn < rs_commit_lsn) {
        // Name what stopped it: the next slot still missing, or else a slot the advance couldn't read back or index.
        int64_t const next = state_.commit_lsn + 1;
        if (!missing_lsns_.contains(next) && last_commit_stop_ && last_commit_stop_->lsn == next) {
            LOGE("login_sync: commit_lsn {} stopped short of the login's watermark {}: slot {} can't be read back or "
                 "indexed ({}) -- login fails",
                 state_.commit_lsn, rs_commit_lsn, last_commit_stop_->lsn, last_commit_stop_->error.message());
        } else {
            LOGE("login_sync: commit_lsn {} stopped short of the login's watermark {} (first missing {}) -- login "
                 "fails",
                 state_.commit_lsn, rs_commit_lsn, missing_lsns_.empty() ? -1 : *missing_lsns_.begin());
        }
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NO_QUORUM));
    }
    co_return ok();
}

async_status CraftReplDev::login_install(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                                         uint64_t term, uint64_t new_term) {
    DEBUG_ASSERT(watermark_mu_.holds(lock), "login_install without holding watermark_mu_");
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_install rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    auto self = shared_from_this();
    std::vector< uint8_t > key(sizeof(InternalLoginPayload));
    serialize_internal_login(key.data(), client_token, new_term, rs_commit_lsn);

    // The proposal completes once the entry has applied here: ok means the new session is installed, and STALE_TERM
    // that an earlier InternalLogin for the same term applied first, so this one was ignored.
    auto const proposed = co_await propose_entry(lock, CraftEntryType::InternalLogin, key, term);
    // Checked whatever the outcome: a fault during the proposal outranks its failure or timeout.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login_install: partition faulted during InternalLogin(term={})", new_term);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (!proposed) {
        log_unapplied_proposal(fmt::format("InternalLogin(term={})", new_term), proposed.error());
        co_return proposed;
    }
    // Installed, but a newer login (another leader's, after a leadership change) may have committed behind it while it
    // waited in the apply queue: that fenced the new session already.
    std::lock_guard lk{state_mu_};
    if (!session_current_locked(new_term)) {
        LOGW("login_install: session {} was replaced as it was installed (login fence {})", new_term,
             login_fence_term_);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    co_return ok();
}

// ─── truncate (S4) ────────────────────────────────────────────────────────────
//
// Logical: the journal records above lsn stay, since HomeStore's rollback assumes in-order appends and CRAFT's dLSNs
// arrive out of order. This replica's state stops pointing at them (last_append_lsn, the missing and Empty sets, the
// overlay), so nothing reads them, and a new write to one of their dLSNs replaces the record. Their blocks are freed.
// commit_lsn isn't touched: every slot at or below it is already indexed.
//
// InternalLogin runs it on the RAFT commit thread under apply_mu_ and state_mu_, so IO waits for it: it costs the
// dropped range, plus a scan of the overlay. A member with a long, sparse stale tail stalls that long.

result< CraftReplDev::TailTruncation > CraftReplDev::truncate_tail_locked(int64_t lsn, bool install_cleanup) {
    // Dropping an indexed slot, or one a running commit_impl() has started indexing, would leave the index pointing at
    // freed blocks. Install cleanup may repeat a truncation after a failed completion save has advanced the in-memory
    // commit frontier; the install barrier and its durable frontier make that repeated cleanup safe.
    if (lsn < std::max(state_.commit_lsn, indexing_lsn_) && !(install_cleanup && installing_.load())) {
        LOGE("truncate to {} rejected: below commit_lsn {} (indexing_lsn {})", lsn, state_.commit_lsn, indexing_lsn_);
        return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    // Journaled here: a missing slot has no record, an Empty one's blocks were freed when it was voided, and a write
    // still in flight frees its own when it lands.
    TailTruncation dropped;
    for (int64_t l = lsn + 1; l <= state_.last_append_lsn; ++l)
        if (!missing_lsns_.contains(l) && !empty_lsns_.contains(l)) dropped.slots.push_back(l);
    truncated_in_flight_.insert(in_flight_write_dlsns_.upper_bound(lsn), in_flight_write_dlsns_.end());
    state_.last_append_lsn = std::min(state_.last_append_lsn, lsn);
    // What is journalled again above lsn isn't a replay of what the index may hold from before a restart: lsn is at or
    // above every slot this replica committed before it (a login's watermark is).
    replay_upto_ = std::min(replay_upto_, lsn);
    missing_lsns_.erase(missing_lsns_.upper_bound(lsn), missing_lsns_.end());
    empty_lsns_.erase(empty_lsns_.upper_bound(lsn), empty_lsns_.end());
    // From the image too: a write to one of those dLSNs in a later session must not read as voided after a restart.
    durable_.empty_lsns.erase(durable_.empty_lsns.upper_bound(lsn), durable_.empty_lsns.end());
    // The Sync cadences count from the append frontier, so their baselines can't sit above the new one.
    last_periodic_sync_lsn_ = std::min(last_periodic_sync_lsn_, lsn);
    last_proposed_sync_lsn_ = std::min(last_proposed_sync_lsn_, lsn);
    // A stop recorded at a dropped slot is about a record nothing reads any more.
    if (last_commit_stop_ && last_commit_stop_->lsn > lsn) last_commit_stop_.reset();
    // A read must not find a dropped slot's data once its blocks are freed.
    std::lock_guard lk{overlay_mu_};
    for (auto it = overlay_.begin(); it != overlay_.end();) {
        auto& versions = it->second;
        for (auto v = versions.upper_bound(lsn); v != versions.end();)
            v = drop_overlay_version_locked(versions, v);
        it = versions.empty() ? overlay_.erase(it) : std::next(it);
    }
    return dropped;
}

async_status CraftReplDev::truncate(int64_t lsn) {
    TailTruncation dropped;
    {
        std::lock_guard lk{state_mu_};
        auto r = truncate_tail_locked(lsn);
        if (!r) co_return std::unexpected(r.error());
        dropped = std::move(*r);
    }
    auto r = co_await finish_tail_truncation(dropped.slots, "truncate");
    co_return r;
}

async_status CraftReplDev::finish_tail_truncation(std::vector< int64_t > const& to_free, std::string_view who) {
    // A write caught in flight above the truncation point discards itself as it lands.
    co_await drain_writes();
    co_await free_slots(to_free, who);
    co_return ok();
}

sisl::async::task< void > CraftReplDev::free_slots(std::vector< int64_t > const& lsns, std::string_view who) {
    {
        std::lock_guard lk{state_mu_};
        for (int64_t lsn : lsns)
            forget_journal_blocks_locked(lsn); // their blocks go with them, not as superseded slots'
    }
    for (int64_t lsn : lsns) {
        if (auto r = co_await journal_->free_slot(lsn); !r)
            LOGE("{}: free_slot failed lsn={}: {} -- blocks may leak", who, lsn, r.error().message());
    }
}

#ifdef _PRERELEASE
void CraftReplDev::seed_lsns(int64_t last_append, std::initializer_list< int64_t > missing) {
    std::lock_guard lk{state_mu_};
    state_.last_append_lsn = last_append;
    missing_lsns_.clear();
    missing_lsns_.insert(missing);
}

void CraftReplDev::seed_commit_lsn(int64_t commit) {
    std::lock_guard lk{state_mu_};
    state_.commit_lsn = commit;
    // Keep the seeded state reachable: a slot at or below commit_lsn is appended and not missing.
    state_.last_append_lsn = std::max(state_.last_append_lsn, commit);
    missing_lsns_.erase(missing_lsns_.begin(), missing_lsns_.upper_bound(commit));
}

void CraftReplDev::seed_term(uint64_t term) {
    std::lock_guard lk{state_mu_};
    state_.term = term;
    login_fence_term_ = std::max(login_fence_term_, term);
}

void CraftReplDev::seed_in_flight(int64_t lsn) {
    std::lock_guard lk{state_mu_};
    in_flight_write_dlsns_.insert(lsn);
}

void CraftReplDev::seed_empty(std::initializer_list< int64_t > empty) {
    std::lock_guard lk{state_mu_};
    empty_lsns_.clear();
    empty_lsns_.insert(empty);
    // Empty verdict resolves a gap: an LSN that was already in missing_lsns_ must be removed so
    // it does not permanently stall commit advancement. apply_sync_rs_commit_lsn (S5) must do the same.
    for (int64_t lsn : empty)
        missing_lsns_.erase(lsn);
}
#endif

// ─── login and logout (S7) ────────────────────────────────────────────────────

async_status CraftReplDev::wait_login_applied(uint64_t term, Canceller& cancel) {
    auto self = shared_from_this();
    while (true) {
        auto applied = std::make_shared< sisl::async::value_awaitable< bool > >();
        {
            // Both locks: the apply that raises state_.term does so under state_mu_, and wakes the list (under
            // apply_mu_) after it, so a login that applies after this check finds the waiter listed.
            std::lock_guard al{apply_mu_};
            std::lock_guard sl{state_mu_};
            if (faulted_.load(std::memory_order_acquire))
                co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            if (state_.term >= term) co_return ok();
            if (apply_stopped_) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
            login_apply_waiters_.push_back(applied);
        }
        // Off the list and disarmed however the wait ends: a wake, the login deadline's cancel, or a frame destroyed
        // while it waits (its caller gave up), which nothing must resume then.
        struct Guard {
            CraftReplDev* dev;
            Canceller& cancel;
            std::shared_ptr< sisl::async::value_awaitable< bool > > const& waiter;
            ~Guard() {
                cancel.disarm();
                std::lock_guard lk{dev->apply_mu_};
                std::erase(dev->login_apply_waiters_, waiter);
            }
        } const guard{this, cancel, applied};
        // Taken off the list under apply_mu_ by whichever comes first, a wake pass or the cancel.
        bool const armed = cancel.arm(
            [this, applied] {
                std::lock_guard lk{apply_mu_};
                return std::erase(login_apply_waiters_, applied) > 0;
            },
            [applied] { applied->complete(false); });
        if (!armed || !co_await *applied) co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
    }
}

void CraftReplDev::wake_login_waiters() {
    std::size_t pass;
    {
        std::lock_guard lk{apply_mu_};
        if (waking_logins_) {
            wake_logins_again_ = true; // the running pass does another one
            return;
        }
        waking_logins_ = true;
        pass = login_apply_waiters_.size();
    }
    // A pass resumes the waiters listed when it began. One that resumes and must keep waiting lists itself again, at
    // the back; the pass doesn't take it again, or it would never end.
    while (true) {
        std::shared_ptr< sisl::async::value_awaitable< bool > > next;
        {
            std::lock_guard lk{apply_mu_};
            if (pass == 0 || login_apply_waiters_.empty()) {
                if (!std::exchange(wake_logins_again_, false)) {
                    waking_logins_ = false;
                    return;
                }
                pass = login_apply_waiters_.size();
                continue;
            }
            --pass;
            next = std::move(login_apply_waiters_.front());
            login_apply_waiters_.erase(login_apply_waiters_.begin());
        }
        next->complete(true); // outside the lock: resumes its login here
    }
}

// ─── login (S7 / SDSTOR-22893) ────────────────────────────────────────────────
//
// The leader-side sequence of SDSTOR-22744, assembled from its steps: the fenced poll (login_poll), pre-resolution
// (login_resolve), the login's SyncRSCommitLSN (login_sync) and the InternalLogin that installs the new session
// (login_install), all under watermark_mu_.
//
// How it follows docs/craft/resync.md §4.6 (HomeBlocks #198; the design this converges to):
//   - Phase 0: the new term is above every session, fence and aborted login this member knows of, and above any fence
//     an earlier poll found on another member (next_login_term_locked()).
//   - Phase 2: the fenced poll fences at the new term, persisted on every member before it replies.
//   - Phase 3: an unresolved slot or a failed step ends the login, and it proposes LoginAborted for its term (§4.6
//     repeats the final round first; here the client's retry does).
//   - Abort: the fence lifts only through a committed InternalLogin or LoginAborted. A new leader aborts a login
//     another leader left unfinished (on_become_leader()); a login whose own abort didn't commit retries it, as a
//     follower too (forwarded).
//   - The deadline (craft_login_timeout_ms) ends the waits that have none of their own and bounds the login's
//     proposals; one login at a time on this member (busy).
// Where it still differs:
//   - Phase 1, the pre-sync rounds without a fence, is not implemented: the fenced poll runs first, so the leader's
//     catch-up happens inside the fenced window. A follow-up.
//   - A follower answers with a redirect (term = 0, leader_hint), as home_blocks.hpp specifies, not NOT_LEADER (C1).
//   - A poll isn't tied to its leader's RAFT term: a poll from a leader that has since crashed, delivered after the
//     next leader's cleanup looked, fences its member with nobody left to abort it, until the next login.
//   - Nor is an abort: a cleanup rechecks leadership right before proposing and a former leader proposes only its own
//     login's abort, but leadership can still move between that check and the append, and propose() then forwards it.
//     It could end a login the new leader has just fenced; that login fails and the client retries. Closing it needs
//     the abort tied to the RAFT term it was decided in.
// Where it differs from the S7 handoff ("Handoff: S7 CRAFT login (SDSTOR-22744), PRs 8b to 11", PR 10 notes):
//   - The fence is persisted (CraftDurableState v4), where the handoff left the quiesce in memory, because §4.6 I8
//     needs a restart not to lift it: a member that restarted unfenced would ack an old-session write the login's
//     watermark doesn't cover.
//   - There is no quiesce timeout, because only a committed entry may lift the fence (§4.6 (a)): a fence that expired
//     on its own could re-admit the old session while the login still commits, and its truncation would drop writes
//     acked in between.
//   - The deadline ends a wait by completing it (Canceller), not by destroying its coroutine frame as the handoff
//     suggested, because destroying drain_writes()'s frame races a release on another thread resuming it.
//   - A busy login is std::errc::device_or_resource_busy, which craft_client's wire has no status for yet (handoff
//     craft_client 3.4); until it does, a CRAFT server maps it to the closest one, because the client must retry
//     rather than treat the member as down.
async_result< craft::LoginResult > CraftReplDev::login_with(uint64_t client_token, std::shared_ptr< Canceller > cancel,
                                                            std::optional< uint64_t > stand_in) {
    // client_token 0 is the stand-in's (k_stand_in_token). A client's session with it would be taken for the
    // stand-in's: healed, and never logged out by the lease (check_lease()). So a client's login with it is refused
    // before anything else, on a follower too.
    if (client_token == k_stand_in_token && !stand_in) {
        LOGE("login rejected: client_token {} is reserved for the leader's stand-in", client_token);
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("login rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("login rejected: overlay rebuild in progress after restart");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    if (raft_proposer_ == nullptr) {
        LOGE("login rejected: the partition has no RAFT group wired");
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    // A follower redirects before anything else: that needs no peer transport, only the group's view of its leader.
    if (!leading_here()) {
        auto const leader = raft_proposer_->leader_id();
        // Mid-election no leader is known: a redirect needs a non-nil leader_hint, so retry later instead.
        if (leader.is_nil()) {
            LOGW("login on a follower while no leader is known -- OFFLINE, retry");
            co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
        }
        LOGI("login on a follower: redirecting to the leader {}", boost::uuids::to_string(leader));
        craft::LoginResult redirect;
        redirect.leader_hint = leader; // term 0: a redirect
        co_return redirect;
    }
    if (peer_fetcher_ == nullptr) {
        LOGE("login rejected: the partition has no peer transport wired");
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    // Right after an election the new leader's committed state may be behind its log: the old leader's last logins
    // and Syncs may not have applied here yet.
    if (!raft_proposer_->is_ready_for_traffic()) {
        LOGW("login rejected: the RAFT group isn't ready for traffic yet");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    // One login at a time on this member; another leader's runs are ordered against it by RAFT (aborts, terms).
    if (login_running_.exchange(true, std::memory_order_acq_rel)) {
        LOGW("login rejected: another login is running on this member");
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    }
    auto self = shared_from_this();
    // The deadline ends the waits that have none of their own (the lock, the drain, the wait for a login's apply), as
    // does a cancel of the caller's own (the stand-in's, at stop()); proposals and peer calls have theirs.
    std::optional< std::chrono::steady_clock::time_point > deadline;
    if (auto const ms = HB_DYNAMIC_CONFIG(craft_login_timeout_ms); ms > 0) {
        deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds{ms};
        std::lock_guard lk{login_deadline_mu_};
        login_deadline_ = LoginDeadline{cancel, *deadline};
    }
    // A client's login, from its start to its end, is the client there: the lease starts again at both (check_lease()),
    // so a session it installs isn't ended at once for the quiet before it. The stand-in's isn't a client's.
    if (!stand_in) note_client_contact();
    struct Running {
        CraftReplDev* dev;
        bool client;
        ~Running() {
            if (client) dev->note_client_contact();
            {
                std::lock_guard lk{dev->login_deadline_mu_};
                dev->login_deadline_.reset();
            }
            dev->login_running_.store(false, std::memory_order_release);
        }
    } const running{this, !stand_in};
    login_attempt_term_ = 0;
    login_fenced_ = false;
    try {
        auto r = co_await run_login(client_token, *cancel, deadline, stand_in);
        if (!r) LOGI("login: failed: {}", r.error().message());
        co_return r;
    } catch (std::exception const& e) { LOGE("login: threw: {}", e.what()); } catch (...) {
        LOGE("login: threw");
    }
    // The exception skipped give_up(): a fence its poll raised is ended by the unfinished-login cleanup instead,
    // because nothing else would end it before the next login or election.
    if (login_fenced_) {
        {
            std::lock_guard lk{state_mu_};
            own_aborts_pending_.insert(login_attempt_term_);
        }
        unfinished_login_requested_.fetch_add(1, std::memory_order_acq_rel);
    }
    co_return std::unexpected(std::make_error_condition(std::errc::io_error));
}

async_result< craft::LoginResult >
CraftReplDev::run_login(uint64_t client_token, Canceller& cancel,
                        std::optional< std::chrono::steady_clock::time_point > deadline,
                        std::optional< uint64_t > stand_in) {
    auto const timed_out = [] { return std::unexpected(std::make_error_condition(std::errc::timed_out)); };
    // The session this login replaces: the latest committed login, from replicated state. Committed may not mean
    // applied here yet; the steps below check the session is current, so wait for its apply first.
    uint64_t term;
    {
        std::lock_guard lk{state_mu_};
        term = std::max(state_.term, login_fence_term_);
    }
    if (auto r = co_await wait_login_applied(term, cancel); !r) {
        LOGW("login: waiting for the login at term {} to apply failed: {}", term, r.error().message());
        co_return std::unexpected(r.error());
    }

    // Held from the poll through the InternalLogin (or the LoginAborted): no background round, Resolve or other login
    // on this member proposes in between.
    auto lock = co_await watermark_mu_.lock(cancel);
    if (!lock) {
        LOGW("login: deadline passed waiting for the watermark lock");
        co_return timed_out();
    }
    // The deadline bounds this login's proposals too, even with craft_raft_propose_timeout_ms 0, because the cancel
    // ends only the waits: a proposal without quorum would otherwise hold login_running_ and turn every later login
    // away as busy. Set while the lock is held, because only the lock holder proposes, so no other proposal gets it.
    login_proposal_deadline_ = deadline;
    struct ProposalDeadline {
        CraftReplDev* dev;
        ~ProposalDeadline() { dev->login_proposal_deadline_.reset(); } // before the lock is given back
    } const proposal_deadline{this};
    // A login may have committed while this one waited for the lock (an earlier attempt's timed-out InternalLogin,
    // say): the session to replace is the latest one, applied here first, and the new term goes above it.
    while (true) {
        uint64_t latest;
        {
            std::lock_guard lk{state_mu_};
            latest = std::max(state_.term, login_fence_term_);
        }
        if (latest == term) break;
        term = latest;
        if (auto r = co_await wait_login_applied(term, cancel); !r) co_return std::unexpected(r.error());
    }
    // A stand-in replaces only the session it was chosen for (check_lease()), which its client has left (logged out, by
    // itself or the lease), checked with the lock held, because a login may have committed meanwhile. A client's
    // session keeps its client. So does one its client has logged out of again (through another leader, while this
    // waited for the lock): the next tick looks at it afresh, and the election that brought leadership back here
    // started the lease again, so that client gets a lease to log in again first, as after any logout.
    if (stand_in) {
        std::lock_guard lk{state_mu_};
        if (term != *stand_in || !logged_out_at_locked(term)) {
            LOGI("stand-in: chosen for the logged-out session {}, but the session is {} now -- not standing in",
                 *stand_in, term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
    }
    // Leadership may have moved while this waited (lost and won again, say): checked again before polling, as before.
    if (!leading_here()) co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    if (!raft_proposer_->is_ready_for_traffic()) {
        LOGW("login rejected: the RAFT group isn't ready for traffic yet");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    uint64_t new_term;
    {
        std::lock_guard lk{state_mu_};
        new_term = next_login_term_locked(term);
    }
    login_attempt_term_ = new_term;
    // Past the deadline: the canceller, or the deadline itself, because the timer sweeps only once a second and a
    // step finishing in between must not act (fence, propose) or report its own error for a login its caller left.
    auto const expired = [&] {
        return cancel.cancelled() || (deadline && std::chrono::steady_clock::now() >= *deadline);
    };
    // From the poll on, members may be fenced at new_term: a login that gives up ends it with LoginAborted, so the
    // fence lifts and the old session is admitted again (resync.md §4.6, "Abort").
    auto const give_up = [&](std::error_condition const& cause) -> async_result< craft::LoginResult > {
        // Past the deadline the login reports timed_out, whatever step noticed, because the caller gave up at the
        // deadline and must learn that, not a step's error (which may read as retryable). A fault still reports itself,
        // because the partition is lost either way.
        auto const e = expired() && cause != make_error_condition(volume_error::INTERNAL_ERROR)
            ? std::make_error_condition(std::errc::timed_out)
            : cause;
        LOGW("login: session {} -> {} failed ({}): proposing LoginAborted", term, new_term, e.message());
        // Proposed in the session current now: one installed meanwhile still has this login's fence to lift.
        uint64_t session;
        {
            std::lock_guard lk{state_mu_};
            session = state_.term;
        }
        // The abort gets a deadline of its own, because the login's may have passed already, and an abort that times
        // out at once would leave the fence up.
        if (auto const ms = HB_DYNAMIC_CONFIG(craft_login_timeout_ms); ms > 0)
            login_proposal_deadline_ = std::chrono::steady_clock::now() + std::chrono::milliseconds{ms};
        // An abort that throws counts as not applied, because it must be retried like one that failed.
        status r = ok();
        try {
            r = co_await propose_login_aborted(*lock, client_token, session, new_term, /*own=*/true);
        } catch (std::exception const& ex) {
            LOGE("login: LoginAborted(term={}) threw: {}", new_term, ex.what());
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        } catch (...) {
            LOGE("login: LoginAborted(term={}) threw", new_term);
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        login_fenced_ = false; // dealt with here: proposed, or recorded below
        if (!r) {
            // Not applied (no quorum, or a committed login not yet applied here). Recorded for the unfinished-login
            // cleanup, which retries it from the timer, because otherwise nothing ends the fence until another login
            // or election, and the old session stays out.
            LOGW("login: LoginAborted(term={}) not applied: {} -- the unfinished-login cleanup retries it", new_term,
                 r.error().message());
            {
                std::lock_guard lk{state_mu_};
                own_aborts_pending_.insert(new_term);
            }
            unfinished_login_requested_.fetch_add(1, std::memory_order_acq_rel);
        }
        co_return std::unexpected(e);
    };
    // Past the deadline already, because a lock hand-off wins over a later cancel: don't poll, because polling fences
    // every member, ending the owner's session for a login nobody waits for.
    if (expired()) co_return timed_out();
    // A member, not a local, because login() reads it if a step throws (login_fenced_).
    auto const poll = co_await login_poll(term, new_term, expired, &login_fenced_);
    if (!poll) {
        // Nothing to abort if it failed before raising a fence (leadership moved first, say), because an abort for
        // new_term would also end another leader's login that picked the same term.
        if (!login_fenced_) co_return expired() ? timed_out() : std::unexpected(poll.error());
        co_return co_await give_up(poll.error());
    }
    // The resolution's verdicts rest on the fence: a login that lost leadership while it waited, was aborted by the
    // next leader (the old session writing again), then led again, must not commit them. Once this member is ready for
    // traffic again, every abort committed meanwhile has taken effect here, lowering this login's fence.
    auto const still_fenced = [&]() -> std::optional< std::error_condition > {
        if (!leading_here()) return craft::make_error_condition(craft::craft_error::NOT_LEADER);
        if (!raft_proposer_->is_ready_for_traffic()) return make_error_condition(volume_error::OFFLINE);
        std::lock_guard lk{state_mu_};
        if (aborted_upto_ >= new_term || fence_term_ != new_term) {
            LOGW("login: session {} -> {} was aborted or its fence lifted while it ran (fence {}, aborted up to {})",
                 term, new_term, fence_term_, aborted_upto_);
            return craft::make_error_condition(craft::craft_error::STALE_TERM);
        }
        return std::nullopt;
    };
    // The deadline may pass during the poll or the resolution. Checked before each step that would act on them,
    // because a late login must propose nothing but its abort: its caller has given up on it.
    // expired(), not the canceller alone, because the canceller is set only by the 1 s sweep.
    if (expired()) co_return co_await give_up(std::make_error_condition(std::errc::timed_out));
    auto empty_slots = co_await login_resolve(poll->rs_commit_lsn, term, poll->quiesced, &cancel, expired);
    if (expired()) co_return co_await give_up(std::make_error_condition(std::errc::timed_out));
    if (!empty_slots) co_return co_await give_up(empty_slots.error());
    if (auto e = still_fenced()) co_return co_await give_up(*e);
    if (auto r = co_await login_sync(*lock, poll->rs_commit_lsn, client_token, std::move(*empty_slots), term, new_term);
        !r)
        co_return co_await give_up(r.error());
    if (expired()) co_return co_await give_up(std::make_error_condition(std::errc::timed_out));
    if (auto e = still_fenced()) co_return co_await give_up(*e);
    if (auto r = co_await login_install(*lock, poll->rs_commit_lsn, client_token, term, new_term); !r) {
        // An install that timed out may still commit: the abort and it are ordered by RAFT, and one of them wins.
        co_return co_await give_up(r.error());
    }
    // Installed, but past the deadline: the caller gave up on this login, so it doesn't report success. The session
    // stands (an abort would be ignored now); the client's next login replaces it.
    // The deadline itself is checked too, because the timer sweeps only once a second: an install that finished in
    // between would otherwise report success to a caller that has given up.
    if (expired()) {
        LOGW("login: session {} installed past craft_login_timeout_ms -- timed_out", new_term);
        co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
    }
    // The member list is the leader's view: a member that stepped down while the InternalLogin applied may see none, or
    // count learners as voters. The session is installed either way; the client logs in again at the new leader.
    if (!leading_here()) {
        LOGW("login: lost leadership while session {} installed -- NOT_LEADER, the client retries at the new leader",
             new_term);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    }

    // dLSN is the last durable dLSN, the watermark every member now holds or will catch up to: the client's next write
    // takes dLSN + 1. Members are ids: HomeBlocks doesn't know their CRAFT client endpoints, the caller fills them in.
    // The geometry comes from homeblocks::login(), which has the volume.
    craft::LoginResult result;
    result.dLSN = poll->rs_commit_lsn;
    result.term = new_term;
    for (auto const& id : raft_proposer_->voters()) {
        craft::replica_endpoint member;
        member.id = id; // addr empty: the caller fills it in
        result.members.push_back(std::move(member));
    }
    LOGI("login: session {} installed, dLSN={}, {} member(s)", new_term, result.dLSN, result.members.size());
    co_return result;
}

async_status CraftReplDev::propose_login_aborted(AsyncMutex::Lock const& lock, uint64_t client_token,
                                                 uint64_t session_term, uint64_t aborted_term, bool own) {
    std::vector< uint8_t > key(sizeof(LoginAbortedPayload));
    serialize_login_aborted(key.data(), client_token, aborted_term);
    // Proposed in the session it re-admits: a login that installed meanwhile makes it STALE_TERM before it is sent.
    auto const r = co_await propose_entry(lock, CraftEntryType::LoginAborted, key, session_term, /*forward=*/own);
    if (!r) log_unapplied_proposal(fmt::format("LoginAborted(term={})", aborted_term), r.error());
    co_return r;
}

CraftReplDev::LoginProposalDeadline::LoginProposalDeadline(CraftReplDev* d) : dev{d} {
    if (auto const ms = HB_DYNAMIC_CONFIG(craft_login_timeout_ms); ms > 0)
        dev->login_proposal_deadline_ = std::chrono::steady_clock::now() + std::chrono::milliseconds{ms};
}

void CraftReplDev::on_become_leader() {
    // A new election ends any backoff, because it is new information: the backoff only keeps the 1 s timer from
    // re-polling a voter that's down, and mustn't delay a new leader's first try, which would keep a fence up and
    // the old session out for the rest of it.
    // The request is published together with the reset, under state_mu_, because a cleanup still running from before
    // the election checks for a newer request under the same lock before it backs off (try_unfinished_login_cleanup()).
    // Recorded even before the peer fetcher is wired, because it is set after construction and a leadership notice
    // can come first: dropped here, the request would be lost. The timer runs it once the fetcher is wired.
    // The lease starts again (lease_start_ns()): this member may not have heard from the client while it followed (the
    // client reaching the old leader but not it), and must not end a session the moment it leads. And no detached step
    // waits out a backoff from an earlier term of its leadership.
    leader_since_ns_.store(std::chrono::steady_clock::now().time_since_epoch().count(), std::memory_order_relaxed);
    // Into HomeStore: outside the lock. Off the leader (a reattach) both read nothing. Appends and their replies go on
    // meanwhile: the time a reply counts from is taken first, then the members' indexes, then the log end. A member's
    // index as read is then in the log as read, and one that moves after it was read moved at a reply since that time.
    // The elections noted so far are this one's or earlier (note_election()).
    auto const noted = elections_noted_.load(std::memory_order_acquire);
    auto const since = std::chrono::steady_clock::now();
    auto const positions =
        raft_proposer_ ? raft_proposer_->peer_log_positions() : std::vector< CraftRaftProposer::PeerLogPosition >{};
    auto const log_idx = raft_proposer_ ? raft_proposer_->last_log_index() : -1;
    {
        std::lock_guard lk{state_mu_};
        unfinished_login_retry_at_ = {};
        unfinished_login_requested_.fetch_add(1, std::memory_order_acq_rel);
        detached_retry_at_ns_ = 0;
        // claim_log_compaction() trusts a member's index once the member replied since then and the index changed since
        // it was read: it may be from an earlier term, and a reply may be to a vote. Until then, the member has nothing
        // past log_idx that matches this member's log.
        // Handlers run on workers, in any order: one for an earlier election than a handled one leaves its baseline.
        if (noted >= elections_handled_) {
            led_since_ = since;
            elections_handled_ = noted;
            elected_log_idx_ = log_idx;
            elected_peer_idx_.clear();
            for (auto const& p : positions)
                elected_peer_idx_[p.id] = p.idx;
            election_baseline_ = true;
            // A compaction done for a joiner under an earlier leadership says nothing of this one's log; one claimed
            // then and done after credits no joiner (log_compaction_done()).
            trim_for_.reset();
            trimmed_for_.reset();
            ++leadership_gen_;
        }
    }
    try_unfinished_login_cleanup();
}

// Pending until a cleanup succeeds: right after the election the group may not be ready for traffic yet, and a poll or
// an abort proposal can fail. HomeBlocks' timer (expire_overdue()) tries again every second, or after
// k_unfinished_login_backoff once a voter didn't reply.
void CraftReplDev::try_unfinished_login_cleanup() {
    auto const requested = unfinished_login_requested_.load(std::memory_order_acquire);
    // Done for every request made up to `upto`; a newer one stays pending.
    auto const mark_done = [this](uint64_t upto) {
        auto done = unfinished_login_done_.load(std::memory_order_acquire);
        while (done < upto && !unfinished_login_done_.compare_exchange_weak(done, upto, std::memory_order_acq_rel)) {}
    };
    if (requested <= unfinished_login_done_.load(std::memory_order_acquire)) return;
    if (raft_proposer_ == nullptr || peer_fetcher_ == nullptr) return; // pending until both are wired
    bool own_pending;
    {
        std::lock_guard lk{state_mu_};
        own_pending = !own_aborts_pending_.empty();
    }
    if (!leading_here()) {
        if (!own_pending) { // the next election asks again
            mark_done(requested);
            return;
        }
    } else if (!raft_proposer_->is_ready_for_traffic()) {
        return;
    }
    std::shared_ptr< Canceller > cancel;
    {
        std::lock_guard lk{state_mu_};
        if (unfinished_login_stopped_ || unfinished_login_running_ ||
            std::chrono::steady_clock::now() < unfinished_login_retry_at_)
            return;
        unfinished_login_running_ = true;
        cancel = unfinished_login_cancel_ = std::make_shared< Canceller >();
    }
    detail::detach([](std::shared_ptr< CraftReplDev > dev, uint64_t requested, std::shared_ptr< Canceller > cancel,
                      auto mark_done) -> sisl::async::task< void > {
        // An exception (a peer call or a proposal that throws) counts as a failure, because escaping here would skip
        // the bookkeeping below: unfinished_login_running_ would stay set, no retry would run, and stop() would wait
        // forever.
        status r = ok();
        try {
            r = co_await dev->abort_unfinished_login(*cancel);
        } catch (std::exception const& e) {
            LOGE("on_become_leader: ending an unfinished login threw: {}", e.what());
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        } catch (...) {
            LOGE("on_become_leader: ending an unfinished login threw");
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (r)
            mark_done(requested);
        else
            LOGW("on_become_leader: ending an unfinished login failed ({}) -- retried", r.error().message());
        auto attempted = dev->unfinished_login_attempted_.load(std::memory_order_acquire);
        while (
            attempted < requested &&
            !dev->unfinished_login_attempted_.compare_exchange_weak(attempted, requested, std::memory_order_acq_rel)) {}
        shared< sisl::async::value_awaitable< bool > > idle;
        {
            std::lock_guard lk{dev->state_mu_};
            dev->unfinished_login_running_ = false;
            dev->unfinished_login_cancel_.reset();
            // Backed off only if no request came after the one this run served, because a newer one is an election
            // that cleared the backoff (on_become_leader()), and its first try mustn't wait 30 s behind this failure.
            if (!r && r.error() == std::errc::host_unreachable &&
                dev->unfinished_login_requested_.load(std::memory_order_acquire) == requested)
                dev->unfinished_login_retry_at_ = std::chrono::steady_clock::now() + k_unfinished_login_backoff;
            idle = std::exchange(dev->unfinished_login_idle_, nullptr);
        }
        if (idle) idle->complete(true); // outside the lock: resumes stop()
    }(shared_from_this(), requested, std::move(cancel), mark_done));
}

async_status CraftReplDev::abort_unfinished_login(Canceller& cancel) {
    // A login of this member's own is running: retried once it ends, as it may end before it polls anyone.
    if (login_running_.load(std::memory_order_acquire))
        co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    if (faulted_.load(std::memory_order_acquire) || recovering_.load(std::memory_order_acquire))
        co_return ok(); // recover() ends before any entry applies; a faulted partition does nothing more
    // This member's own failed abort, kept until it commits or a login moves the session past it, because only this
    // member knows its login fenced members: a new leader's cleanup may have looked before that login's poll landed.
    auto const own_pending = [this] {
        std::lock_guard lk{state_mu_};
        std::erase_if(own_aborts_pending_, [this](uint64_t t) { return state_.term >= t; }); // superseded
        return own_aborts_pending_;
    };
    auto const own_done = [this](uint64_t t) {
        std::lock_guard lk{state_mu_};
        own_aborts_pending_.erase(t);
    };
    // Pending own aborts keep the request pending, because only this member retries them.
    auto const finished = [&]() -> status {
        if (own_pending().empty()) return ok();
        return std::unexpected(std::make_error_condition(std::errc::resource_unavailable_try_again));
    };
    // Retries this member's own pending aborts, needing neither leadership nor the peer plane, because they need no
    // poll: this member knows those fences exist.
    auto const retry_own = [&]() -> async_status {
        auto lock = co_await watermark_mu_.lock(cancel);
        if (!lock) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled)); // stop()
        LoginProposalDeadline const bounded{this};
        uint64_t session;
        {
            std::lock_guard lk{state_mu_};
            session = state_.term;
        }
        for (uint64_t const own : own_pending()) {
            LOGI("login: retrying LoginAborted(term={}) of a login this member led", own);
            if (auto r = co_await propose_login_aborted(*lock, /*client_token=*/0, session, own, /*own=*/true); !r)
                co_return r;
            own_done(own);
        }
        co_return ok();
    };
    if (!leading_here()) {
        if (own_pending().empty()) co_return ok(); // the next election asks again
        if (auto r = co_await retry_own(); !r) co_return r;
        co_return finished();
    }
    if (!raft_proposer_->is_ready_for_traffic()) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // The latest committed login applied first: its fence isn't an unfinished login's.
    uint64_t term;
    {
        std::lock_guard lk{state_mu_};
        term = std::max(state_.term, login_fence_term_);
    }
    if (auto r = co_await wait_login_applied(term, cancel); !r) co_return r;
    // Polled before taking watermark_mu_, because it only looks, and with a voter down it lasts its whole timeout,
    // which under the lock would hold back the Syncs, logins and Resolves waiting for it. Every member's reply, not a
    // majority's, because a fence only a slower member holds must be found too.
    auto polled = co_await peer_fetcher_->poll_every_member_lsns(term, peer_fetch_timeout_ms_);
    if (!polled) {
        // Retried: it can't see the other members' fences. This member's own aborts don't need them, so they're
        // retried now, because a peer plane that stays down would otherwise keep a known fence up while RAFT works.
        if (!own_pending().empty()) {
            if (auto r = co_await retry_own(); !r) co_return r;
        }
        co_return std::unexpected(polled.error());
    }
    auto lock = co_await watermark_mu_.lock(cancel);
    if (!lock) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled)); // stop()
    if (login_running_.load(std::memory_order_acquire)) // started while this waited: retried once it ends
        co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    // Leadership may have moved during the poll or the wait, and a new leader's login may now be fencing members: its
    // fence must not be aborted, so a former leader proposes nothing here (propose_entry() refuses a follower's abort
    // that isn't its own login's). Left to the new leader, which runs its own cleanup.
    // ponytail: the check and the proposal aren't atomic, and propose() forwards once leadership moves; closing that
    // needs the abort tied to the RAFT term it was decided in.
    if (!leading_here()) co_return finished();
    // Every distinct fence above the session: successive interrupted logins can leave members fenced at different
    // terms, and an abort lowers only the fence of its own term.
    std::set< uint64_t > fences;
    {
        std::lock_guard lk{state_mu_};
        // A login installed meanwhile. Retried against the current session rather than counted as done, because the
        // poll's fences were measured against a session that's gone, and a fence above the new one may remain
        // (commit keeps the highest fence).
        if (!session_current_locked(term))
            co_return std::unexpected(std::make_error_condition(std::errc::resource_unavailable_try_again));
        if (fence_term_ > term) fences.insert(fence_term_);
    }
    for (uint64_t const own : own_pending())
        if (own > term) fences.insert(own);
    std::set< craft::peer_id_t > replied;
    for (auto const& p : *polled) {
        replied.insert(p.member);
        if (p.reply.fence_term > term) fences.insert(p.reply.fence_term);
    }
    LoginProposalDeadline const bounded{this};
    for (uint64_t const fence : fences) {
        LOGI("on_become_leader: a login at term {} is unfinished (session {}): proposing LoginAborted", fence, term);
        if (auto r = co_await propose_login_aborted(*lock, /*client_token=*/0, term, fence); !r) co_return r;
        own_done(fence); // ended, if it was this member's own
    }
    // A voter that didn't reply may be fenced at a term no reply showed: look again until each has. Backed off,
    // because each retry polls every member and a voter that's down makes it last its whole timeout.
    for (auto const& v : raft_proposer_->voters()) {
        if (v != raft_proposer_->my_id() && !replied.contains(v)) {
            LOGI("on_become_leader: voter {} didn't reply -- its fence is unknown, looking again later",
                 boost::uuids::to_string(v));
            co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
        }
    }
    co_return finished();
}

void CraftReplDev::expire_login_deadline(std::chrono::steady_clock::time_point now) {
    std::shared_ptr< Canceller > overdue;
    {
        std::lock_guard lk{login_deadline_mu_};
        if (!login_deadline_ || login_deadline_->at > now) return;
        overdue = std::move(login_deadline_->cancel);
        login_deadline_.reset();
    }
    LOGW("login: craft_login_timeout_ms passed -- ending its waits");
    overdue->cancel(); // outside the lock: it may resume the login here
}

// Ends the session: proposes InternalLogout, which marks "no active client" on every member at commit (rpcs.md #6,
// #11). The term is kept (C3), because terms only increase: the next login goes above it.
async_status CraftReplDev::logout(craft::client_hdr hdr) {
    // Admitted and drained as a login is (see begin_snapshot_install()), because an installing replica's session is
    // the one from before its install: STALE_TERM from it would read as "already logged out" while completion may
    // still admit the snapshot's newer session. OFFLINE instead, and the client retries.
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("logout rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("logout rejected: overlay rebuild in progress after restart");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    if (raft_proposer_ == nullptr) co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    // NOT_LEADER on a follower, not login()'s term = 0 redirect, because a logout reply carries only a status
    // (wire.md, LOGOUT). The client needs no redirect: it holds every member from its login, and walks them until one
    // answers ok or STALE_TERM (craft_client's logout()).
    if (!leading_here()) co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    if (!raft_proposer_->is_ready_for_traffic()) {
        LOGW("logout rejected: the RAFT group isn't ready for traffic yet");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    // Busy while a login runs here, as a second login is, because that login replaces the session this logout names:
    // whichever it installs or aborts, the client retries against the outcome.
    if (login_running_.load(std::memory_order_acquire))
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    // Under watermark_mu_, because a background round or Resolve of this session holds it while its Sync is out: the
    // logout then commits behind that Sync, so the client's last resolved writes settle before its session ends.
    auto lock = co_await watermark_mu_.lock();
    // Again once the lock is held: a login that started while this waited queues behind it, and replaces the session
    // this logout names (as the unfinished-login cleanup rechecks).
    if (login_running_.load(std::memory_order_acquire))
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    uint64_t client_token;
    {
        std::lock_guard lk{state_mu_};
        // The session's login committed but hasn't applied here yet: OFFLINE, so the client retries, because
        // STALE_TERM would read as "already logged out" and leave the session it meant to end active.
        if (hdr.term != 0 && hdr.term == login_fence_term_ && state_.term < hdr.term &&
            !logged_out_at_locked(hdr.term)) {
            LOGW("logout of session {} deferred: its login committed but hasn't applied yet (session {})", hdr.term,
                 state_.term);
            co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
        }
        // Term-fenced: only the current session's client ends it. A session already logged out, or replaced by a
        // committed login, is STALE_TERM, because the caller is no longer its owner.
        if (hdr.term == 0 || hdr.term != state_.term || hdr.term < login_fence_term_ ||
            logged_out_at_locked(hdr.term)) {
            LOGW("logout rejected: stale term want={} got={}{}", state_.term, hdr.term,
                 logged_out_at_locked(hdr.term) ? " (already logged out)" : "");
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        client_token = state_.client_token;
    }
    // The lease starts again (check_lease()): the leader stands in for a logged-out session only once it has been
    // quiet for a lease, so a client that logs out to move logs in again first.
    note_client_contact();
    if (auto r = co_await propose_logout(lock, client_token, hdr.term); !r) co_return r;
    LOGI("logout: session {} ended", hdr.term);
    co_return ok();
}

async_status CraftReplDev::propose_logout(AsyncMutex::Lock const& lock, uint64_t client_token, uint64_t term) {
    std::vector< uint8_t > key(sizeof(InternalLogoutPayload));
    serialize_internal_logout(key.data(), client_token, term);
    auto const r = co_await propose_entry(lock, CraftEntryType::InternalLogout, key, term);
    if (!r) log_unapplied_proposal(fmt::format("InternalLogout(term={})", term), r.error());
    co_return r;
}

async_result< craft::lsn_pair > CraftReplDev::write(craft::client_hdr hdr, int64_t dlsn, uint64_t addr, uint64_t len,
                                                    sisl::sg_list data) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // Checked ahead of recovering_: a faulted partition is permanent, not a "still starting up,
    // try again shortly" condition -- see faulted_'s doc comment.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("write rejected: partition permanently faulted dlsn={}", dlsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("write rejected: overlay rebuild in progress after restart dlsn={}", dlsn);
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    if (dlsn < 0) {
        LOGW("write rejected: invalid dlsn={}", dlsn);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    const bool all_zeros = (data.size == 0);
    // addr/len must be a positive, block-aligned byte range: nlbas = len / lba_size_ is used
    // throughout (CRC computation, overlay population, and commit()'s later index-range
    // application) as an LBA count/offset. len==0 (or a len that doesn't evenly divide lba_size_,
    // silently rounding nlbas down to 0) would let nlbas==0 reach commit_impl's
    // end_lba = start_lba + nlbas - 1, which underflows lba_t (unsigned) into a near-UINT64_MAX
    // range applied to the real index -- an effectively unbounded loop reachable straight from the
    // client wire.
    const uint64_t max_io_len = HB_DYNAMIC_CONFIG(craft_max_io_len_mb) * 1024ULL * 1024ULL;
    if (len == 0 || len % lba_size_ != 0 || addr % lba_size_ != 0 || len > max_io_len) {
        LOGW("write rejected: addr={} len={} not block-aligned (lba_size={}) or exceeds max {} dlsn={}", addr, len,
             lba_size_, max_io_len, dlsn);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    // data.size must match len exactly: the CRC loop below reads nlbas*lba_size_ == len bytes from
    // data.iovs[0]'s buffer, and a data.size that merely claims to match len without the backing
    // iovec actually being that large would over-read past the caller's buffer. Exactly one iovec is
    // required: the CRC loop and alloc_write_data both only ever look at iovs[0], so a second (or
    // later) iovec is always dead/unused today -- but a caller-supplied sg_list claiming exactly
    // `len` total bytes while carrying extra trailing iovecs is self-inconsistent input, and trusting
    // iovs.size()==1 here means the CRC/copy logic never needs to change if that assumption is ever
    // revisited. Rejecting it now is cheap, forward-looking hygiene, not a response to an exploitable
    // gap -- data.iovs[0].iov_len < len above already fully closes the "CRC only covers iovs[0]"
    // corruption scenario on its own (a multi-iovec write can only reach this point if iovs[0] alone
    // already covers the whole range).
    if (!all_zeros && (data.iovs.size() != 1 || data.size != len || data.iovs[0].iov_len < len)) {
        LOGW("write rejected: data.size={} does not match len={} or iovs.size()={} != 1 dlsn={}", data.size, len,
             data.iovs.size(), dlsn);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }

    // A duplicate of a write whose record replaced an install-voided one: the image saying so must be durable before
    // the duplicate acks (the first write's own save may have failed, or still be running).
    for (;;) {
        bool save;
        {
            std::lock_guard lock{state_mu_};
            save = unvoided_unsaved_.contains(dlsn);
        }
        if (!save) break;
        if (auto r = co_await persist_state(); !r) {
            LOGW("write not acked: dlsn={} is not durably out of the install-voided set: {}", dlsn,
                 r.error().message());
            co_return std::unexpected(r.error());
        }
    }
    {
        std::lock_guard lock{state_mu_};
        // state_.term is guarded by state_mu_ like the rest of state_ -- read it under the same lock
        // used for the gap-marking below rather than unlocked, now that apply_internal_login (22887)
        // actually mutates it from the RAFT commit thread.
        if (hdr.term != state_.term) {
            LOGW("write rejected: stale term want={} got={} dlsn={}", state_.term, hdr.term, dlsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        if (logged_out_at_locked(hdr.term)) { // the client ended its session: no owner until the next login
            LOGW("write rejected: session {} logged out dlsn={}", hdr.term, dlsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        if (hdr.term < login_fence_term_) { // a newer login has committed and waits to apply
            LOGW("write rejected: term={} fenced by a committed login (term {}) dlsn={}", hdr.term, login_fence_term_,
                 dlsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        if (write_quiesced_locked(hdr.term)) { // a login is replacing this session
            LOGW("write rejected: term={} fenced by a login poll (term {}) dlsn={}", hdr.term, fence_term_, dlsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        note_client_contact(); // the lease (check_lease())
        // I/O raises the reclaim floor too: a partition without keep_alives still reclaims (expire_overdue()).
        raise_all_committed_locked(hdr.all_committed_lsn);
        // The session's resolved prefix caps background SyncRSCommitLSN rounds (-1 = not sent).
        if (hdr.commit_lsn >= 0) client_commit_lsn_ = std::max(client_commit_lsn_, hdr.commit_lsn);
        if (empty_lsns_.contains(dlsn)) {
            LOGW("write rejected: slot is permanently empty dlsn={}", dlsn);
            co_return std::unexpected(make_error_condition(volume_error::EMPTY_SLOT));
        }
        // Idempotent: slot already successfully written — return snapshot without a second write_slot call.
        if (dlsn <= state_.last_append_lsn && !missing_lsns_.contains(dlsn)) {
            // Its record replaced an install-voided one, and no durable image says so yet (saved above, unless a write
            // landed it since): not acked, or a restart could void what was acked. Retried.
            if (unvoided_unsaved_.contains(dlsn)) {
                LOGW("write not acked: dlsn={} is written, but not durably out of the install-voided set", dlsn);
                co_return std::unexpected(make_error_condition(std::errc::operation_in_progress));
            }
            LOGT("write idempotent: dlsn={} already written", dlsn);
            co_return craft::lsn_pair{state_.commit_lsn, state_.last_append_lsn};
        }
        // Reject a concurrent duplicate rather than racing it: two write() calls for the SAME dlsn
        // arriving concurrently (a malformed/retried request -- a well-behaved client never does
        // this for one dlsn) would otherwise both pass the idempotency check above (neither has
        // advanced last_append_lsn yet) and both proceed to alloc_write_data below, doubly
        // allocating real blocks for one dlsn -- only whichever write_slot call lands last would
        // ever be referenced by the journal, permanently leaking the other's blocks.
        if (in_flight_write_dlsns_.contains(dlsn)) {
            LOGW("write rejected: dlsn={} already has a write in flight", dlsn);
            co_return std::unexpected(make_error_condition(std::errc::operation_in_progress));
        }
        static constexpr int64_t k_max_ooo_gap = 1'000'000;
        // Guard 1: prevent signed overflow in the gap subtraction below (dlsn near INT64_MAX).
        if (dlsn > INT64_MAX - k_max_ooo_gap) {
            LOGW("write rejected: dlsn={} exceeds safe LSN range", dlsn);
            co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
        }
        // Guard 2: cap the gap to prevent unbounded per-write allocation in missing_lsns_.
        if (dlsn - state_.last_append_lsn > k_max_ooo_gap) {
            LOGW("write rejected: dlsn={} too far ahead of last_append_lsn={}", dlsn, state_.last_append_lsn);
            co_return std::unexpected(make_error_condition(std::errc::value_too_large));
        }
        // Guard 3: cap cumulative missing_lsns_ growth, independent of per-write distance -- Guard 2
        // only bounds one write's contribution, so repeated smaller-than-cap jumps (e.g. +1,000,000
        // each) still grow the set unboundedly. Scoped to dlsn > last_append_lsn + 1 (a real gap of
        // >= 1 entry), not just dlsn > last_append_lsn: a gap-fill (dlsn <= last_append_lsn) or a
        // zero-gap in-order write (dlsn == last_append_lsn + 1) must stay exempt, or the set could
        // never drain once full.
        if (missing_at_capacity_locked(dlsn)) {
            LOGW("write rejected: missing_lsns_ at capacity ({}) dlsn={}", missing_lsns_.size(), dlsn);
            co_return std::unexpected(make_error_condition(std::errc::value_too_large));
        }
        // Empty-verdicted LSNs in the gap are already resolved — skip them to avoid re-stalling commit advancement.
        for (int64_t gap = state_.last_append_lsn + 1; gap < dlsn; ++gap) {
            if (!empty_lsns_.contains(gap)) missing_lsns_.insert(gap);
        }
        if ((dlsn > state_.last_append_lsn) || missing_lsns_.contains(dlsn)) missing_lsns_.insert(dlsn);
        // Advanced before write_slot runs, not rolled back on failure (see
        // WriteSlotFails_LsnRemainsInMissing). Intentional, and safe per
        // CRAFT-Design's recovery-watermark argument: login takes rs_commit_lsn =
        // max(quorum.last_append_lsn) because false-include is benign, false-exclude is
        // catastrophic. A failed local append is indistinguishable, to login, from a write
        // that never reached quorum -- Phase 1b finds no real holder and marks it Empty.
        // No data is lost; the only cost is an avoidable Empty verdict.
        state_.last_append_lsn = std::max(state_.last_append_lsn, dlsn);
        in_flight_write_dlsns_.insert(dlsn);
        in_flight_write_terms_[dlsn] = hdr.term;
    }
    // Released on every exit, success or failure (see the in_flight_write_dlsns_ check above). Not until write()
    // returns, piggybacked commit included, so a drain waits for the whole write; the release resumes it here.
    SlotWriteClaim const in_flight_guard{this, dlsn};

    // HS_DATA_LINKED: allocate blocks and write payload before journalling the block reference.
    // all_zeros=true skips this; the early-return above guarantees !all_zeros implies data.size > 0.
    homestore::multi_blk_id blkid{};
    bool blkid_allocated = false;
    std::vector< homestore::csum_t > csums; // one per LBA; stays empty for all_zeros (no data to sum)
    if (!all_zeros) {
        auto alloc_res = co_await journal_->alloc_write_data(data, static_cast< lba_count_t >(len));
        if (!alloc_res) {
            LOGE("alloc_write_data failed dlsn={}: {}", dlsn, alloc_res.error().message());
            co_return std::unexpected(alloc_res.error());
        }
        blkid = *alloc_res;
        blkid_allocated = true;

        // Per-LBA CRC16, computed here while the payload is still in memory -- same routine and
        // seed volume.cpp's non-CRAFT write path already uses (crc16_t10dif / init_crc_16). Walks a
        // single flat buffer (data's first iovec), matching that same path's assumption; every
        // sg_list CRAFT builds anywhere in this codebase today is a single iovec.
        uint32_t nlbas = static_cast< uint32_t >(len / lba_size_);
        csums.reserve(nlbas);
        auto const* buf = static_cast< uint8_t const* >(data.iovs[0].iov_base);
        for (uint32_t i = 0; i < nlbas; ++i) {
            csums.push_back(crc16_t10dif(k_craft_crc16_seed, buf + i * lba_size_, lba_size_));
        }
    }
    // addr and len are BYTES (byte-addressed API): CraftJournalEntry stores them verbatim as bytes.
    // hdr.term is already verified against state_.term under state_mu_ above; pass it so the
    // on-disk entry carries the session term for stale-tail detection on recovery. dlsn is stored
    // redundantly in CraftJournalEntry.lsn for self-describing recovery.
    auto res = co_await journal_->write_slot(dlsn, hdr.term, static_cast< lba_t >(addr),
                                             static_cast< lba_count_t >(len), blkid, all_zeros, csums);
    if (!res) {
        LOGE("write_slot failed dlsn={} addr={} len={}: {}", dlsn, addr, len, res.error().message());
        // Timed out: it may still land, referencing blkid, so blkid stays; and the journal can't be trusted any more.
        if (res.error() == std::errc::timed_out) {
            fault();
            co_return std::unexpected(res.error());
        }
        if (blkid_allocated) {
            if (auto fr = co_await journal_->free_data(blkid); !fr)
                LOGE("free_data failed after write_slot failure dlsn={}: {}", dlsn, fr.error().message());
        }
        co_return std::unexpected(res.error());
    }
    // The slot references blkid durably now: from here on it is the allocator's to keep across restarts. If that can't
    // be recorded, a checkpoint passing the slot would leave it pointing at blocks the allocator may hand out again:
    // the partition faults, persisting nothing more, and the blocks the journal references stay.
    if (blkid_allocated) {
        if (auto r = journal_->commit_data(blkid, /* recovering = */ false); !r) {
            fault();
            co_return std::unexpected(r.error());
        }
    }

    // Post-flight recheck: while write_slot was in flight, a login may have committed (fencing this session, and maybe
    // dropping this slot), a login poll may have quiesced this term, or the slot may have been voted Empty.
    //   dropped: above a committed login's watermark. Nothing reads the record, so this write frees its own blocks.
    //            (The session term itself can't have moved: the login's apply waits for this write first.)
    //   voided:  voted Empty. Apply found the slot still missing and freed nothing, so this write frees them.
    //   kept:    published, as a login's watermark may count the slot, but not acked if fenced or quiesced.
    bool dropped = false;
    bool voided = false;
    bool kept = false;
    bool unvoided = false;
    craft::lsn_pair snapshot;
    {
        std::lock_guard lock{state_mu_};
        if (truncated_in_flight_.contains(dlsn)) {
            LOGW("write discarded post-flight: slot dropped by a committed login dlsn={}", dlsn);
            dropped = true;
        } else if (empty_lsns_.contains(dlsn)) {
            LOGW("write discarded post-flight: slot verdicted Empty while in flight dlsn={}", dlsn);
            voided = true;
        } else {
            missing_lsns_.erase(dlsn);
            // Its record replaces one a snapshot install voided: live now, and acked only once the image says so,
            // or a restart would void it again.
            unvoided = durable_.install_voided.erase(dlsn) > 0;
            if (unvoided) unvoided_unsaved_.insert(dlsn);
            // Locally readable ahead of commit() indexing it. Under state_mu_, so an Empty verdict either voids this
            // write above or retires this entry.
            populate_overlay(dlsn, static_cast< lba_t >(addr) / lba_size_, static_cast< uint32_t >(len / lba_size_),
                             all_zeros, blkid, csums);
            if (blkid_allocated) note_journal_blocks_locked(dlsn, blkid);
            kept = !session_current_locked(hdr.term) || write_quiesced_locked(hdr.term);
        }
    }

    if (dropped) {
        if (blkid_allocated) co_await free_once_durable(dlsn, blkid);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    if (kept) {
        LOGW("write kept but not acked: a login fenced or quiesced its session while in flight dlsn={}", dlsn);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    if (voided) {
        // Apply didn't free this slot (it was still missing then), so free its blocks here: those in hand, as the
        // slot's journal record may be reclaimed by now (the verdict lets the commit step over it).
        if (blkid_allocated) co_await free_once_durable(dlsn, blkid);
        co_return std::unexpected(make_error_condition(volume_error::EMPTY_SLOT));
    }
    if (unvoided) {
        if (auto r = co_await persist_state(); !r) {
            LOGW(
                "write not acked: dlsn={} replaces an install-voided record, and the image saying so isn't durable: {}",
                dlsn, r.error().message());
            co_return std::unexpected(r.error());
        }
    }

    // Best-effort piggyback: advance commit_lsn toward the client's own view of it. Every outcome --
    // a stall at a gap, or even a genuine commit() fault -- is ignored here; the write itself already
    // succeeded, and the next write/keep_alive retries the advance. keep_alive() is where a real
    // commit() error actually surfaces (advancing the frontier is its entire purpose).
    co_await commit(hdr.commit_lsn);

    touch_watchdog();
    maybe_trigger_periodic_sync();

    // Snapshot after the piggyback commit() above, so the ack reflects whatever progress it just made. A login poll or
    // a login can land while commit() awaits; the write isn't acked then either, though its slot stays published.
    {
        std::lock_guard lock{state_mu_};
        if (!session_current_locked(hdr.term) || write_quiesced_locked(hdr.term)) {
            LOGW("write kept but not acked: session fenced or quiesced before the ack dlsn={}", dlsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // A login's Sync may have voted the slot Empty while commit() awaited, and its abort lifted the fence since:
        // the session checks pass again, but the slot is unreadable, so the write isn't acked, as at the check above.
        if (empty_lsns_.contains(dlsn)) {
            LOGW("write not acked: slot {} was voted Empty before the ack", dlsn);
            co_return std::unexpected(make_error_condition(volume_error::EMPTY_SLOT));
        }
        snapshot = {state_.commit_lsn, state_.last_append_lsn};
    }

    LOGT("write ok dlsn={} addr={} len={} all_zeros={}", dlsn, addr, len, all_zeros);
    co_return snapshot;
}

// ─── proactive checkpoint trigger (SDSTOR-22888) ─────────────────────────────
//
// Run at the end of every commit_impl() run, which every commit_lsn advance goes through (write()'s
// piggyback, keep_alive(), and a SyncRSCommitLSN's apply), so a checkpoint fires regardless of which
// path is driving commit_lsn forward. Split into a locked check and an unlocked fire because the fire
// awaits (via detail::detach) and must not run with state_mu_ held.

bool CraftReplDev::checkpoint_interval_crossed_locked(int64_t commit_lsn_snapshot) {
    // Interval reuses sync_rs_commit_lsn_interval (via checkpoint_lsn_interval_) rather than its own
    // knob -- ties checkpoint cadence to the periodic SyncRSCommitLSN cadence. last_checkpoint_lsn_ is
    // updated here, before the caller releases state_mu_, so two overlapping callers can't both read
    // the same stale last_checkpoint_lsn_ and both decide to fire.
    if (commit_lsn_snapshot - last_checkpoint_lsn_ < checkpoint_lsn_interval_) return false;
    last_checkpoint_lsn_ = commit_lsn_snapshot;
    return true;
}

void CraftReplDev::fire_checkpoint_trigger(int64_t commit_lsn_snapshot, bool force) {
    if (!checkpoint_trigger_) {
        LOGW("commit_lsn={} crossed checkpoint interval but no checkpoint_trigger_ wired -- skipping",
             commit_lsn_snapshot);
        return;
    }
    // Unforced (a commit crossing the interval): let this coalesce with any checkpoint already in flight rather
    // than forcing back-to-back flushes under high commit throughput (see checkpoint_trigger_fn_t's doc comment);
    // retry_checkpoint() forces. Detached (fire-and-forget): nothing here depends on the flush completing. A
    // failure is logged, not propagated, same posture as catch-up/fetch failures elsewhere in this class.
    {
        std::lock_guard lk{state_mu_};
        // stop(): nothing here touches HomeStore anymore. A fault: nothing is persisted, so the frontier can't move.
        if (checkpoints_stopped_ || faulted_.load(std::memory_order_acquire)) return;
        ++checkpoints_running_;
    }
    // Parameters, not captures: a coroutine lambda's captures live in the temporary closure, which is gone by
    // the time the coroutine resumes.
    detail::detach([](shared< CraftReplDev > self, int64_t commit_lsn_snapshot, bool force) -> async_status {
        struct done_t {
            CraftReplDev* dev;
            ~done_t() { dev->checkpoint_done(); }
        } const done{self.get()}; // on every way out
        auto cp = co_await self->checkpoint_trigger_(force);
        if (!cp) LOGE("checkpoint trigger failed at commit_lsn={}: {}", commit_lsn_snapshot, cp.error().message());
        if (cp && *cp) co_return co_await self->advance_durable_commit(commit_lsn_snapshot);
        // Failed, coalesced into a flush that was already running (it may predate some of the slots applied up to
        // commit_lsn_snapshot, so it proves nothing about them), or skipped while HomeStore started: the sweep tries
        // again (retry_checkpoint()), even if no more slots commit.
        {
            std::lock_guard lk{self->state_mu_};
            self->checkpoint_retry_lsn_ = std::max(self->checkpoint_retry_lsn_, commit_lsn_snapshot);
        }
        co_return ok();
    }(shared_from_this(), commit_lsn_snapshot, force));
}

// Not while a trigger runs, and not once a later one covered the frontier.
void CraftReplDev::retry_checkpoint() {
    int64_t lsn;
    {
        std::lock_guard lk{state_mu_};
        if (checkpoint_retry_lsn_ <= durable_.durable_commit_lsn) {
            checkpoint_retry_lsn_ = -1;
            return;
        }
        if (checkpoints_running_ > 0) return;
        lsn = std::exchange(checkpoint_retry_lsn_, -1);
    }
    fire_checkpoint_trigger(lsn, /* force = */ true);
}

void CraftReplDev::checkpoint_done() {
    shared< sisl::async::value_awaitable< bool > > idle;
    {
        std::lock_guard lk{state_mu_};
        if (--checkpoints_running_ == 0) idle = std::exchange(checkpoints_idle_, nullptr);
    }
    if (idle) idle->complete(true); // outside the lock: resumes stop()
}

// ─── durable commit frontier and block frees (S8) ────────────────────────────

async_status CraftReplDev::advance_durable_commit(int64_t lsn) {
    {
        std::lock_guard lk{state_mu_};
        if (lsn <= durable_.durable_commit_lsn) co_return ok();
        // Not behind an install barrier: its image keeps the frontier the barrier saved, the commit its install voids
        // the tail above (complete_snapshot_install()); a failed completion leaves the snapshot's W in memory, which a
        // shutdown's checkpoint (advance_frontier_to_commit()) would otherwise save. The completion moves it.
        if (installing_.load()) co_return ok();
        // The verdicts at or below it stay: a client that lost a resolution reply asks again, and a late write to a
        // voided slot must still be refused, not acked as already written.
        durable_.durable_commit_lsn = lsn;
    }
    if (auto r = co_await persist_state(); !r) {
        // Recorded in memory; the next persist writes it. The superseded blocks wait for a frontier that is durable.
        LOGE("persisting the durable commit_lsn={} failed: {}", lsn, r.error().message());
        co_return ok();
    }
    // A restart never applies a slot <= lsn again; the blocks those slots superseded go once the journal has reclaimed
    // past them too (release_held_blocks()).
    co_return co_await release_held_blocks();
}

// A superseded block waits for two things (resync.md §4.3, "Payload transfer"):
//   - the durable commit frontier past the slot that replaced it: until then a restart applies that slot again from
//     the journal, which may supersede the block a second time;
//   - the persisted journal floor past the record of the slot that wrote it (its owner): until then the record names
//     the block, a peer fetching the slot is served its bytes through it (fill_payload()), and a restart that finds the
//     block unmapped holds it again (hold_superseded_blocks()).
// Both, and no more: a block whose owner was reclaimed already (an overwrite of cold data) goes at the frontier, as
// before payload transfer. And the reclaim doesn't pass an owner until its block's replacing slot is under the
// persisted frontier (reclaim_floor_locked()): a restart before that may find the index flushed past the replacing
// slot, so its replay supersedes nothing, and the owner's record is the block's only way back. Waiting for the floor to
// pass the replacing slot instead would let the owner's record go while the block is held only in memory, and a restart
// then would lose it. A journal that can't reclaim goes by the frontier alone, and no payload is served there
// (payload_servable_locked()).
async_status CraftReplDev::release_held_blocks() {
    std::vector< HeldBlock > released;
    int64_t frontier;
    bool unsaved = false;
    {
        std::lock_guard lk{state_mu_};
        frontier = persisted_durable_commit_;
        // A journal that can't reclaim: owned blocks go at the frontier too, once the image says no record is served or
        // held again (run_reclaim()).
        int64_t const floor = reclaim_unsupported_ && hold_off_durable_ ? std::numeric_limits< int64_t >::max()
                                                                        : persisted_reclaim_floor_;
        auto const keep = std::stable_partition(deferred_frees_.begin(), deferred_frees_.end(), [&](auto const& e) {
            return e.replacing > frontier || e.owner > floor;
        });
        released.assign(keep, deferred_frees_.end());
        deferred_frees_.erase(keep, deferred_frees_.end());
        // The listed ones leave the image in one pass.
        std::set< std::pair< homestore::chunk_num_t, homestore::blk_num_t > > delisted;
        for (auto const& e : released) {
            held_keys_.erase({e.block.chunk_num(), e.block.blk_num()});
            if (e.listed) delisted.insert({e.block.chunk_num(), e.block.blk_num()});
        }
        if (!delisted.empty()) {
            std::erase_if(durable_.held_blocks, [&delisted](CraftHeldBlock const& h) {
                return delisted.contains(std::pair{h.chunk, h.blk});
            });
            unsaved = true;
        }
    }
    // Out of the image before they are freed: an image that still held one, restored after a crash, would free it again
    // after the allocator may have handed it out. A crash between the two leaks it instead.
    if (unsaved) {
        if (auto r = co_await persist_state(); !r) {
            LOGE("saving the image without {} released blocks failed: {} -- held until the next save", released.size(),
                 r.error().message());
            std::vector< homestore::blk_id > unlisted_frees;
            {
                std::lock_guard lk{state_mu_};
                for (auto const& e : released) {
                    if (!e.listed) {
                        unlisted_frees.push_back(e.block); // never in the image: freed as usual
                    } else {
                        hold_block_locked(e.replacing, e.owner, e.block, /*listed=*/true);
                    }
                }
                release_retry_ = true; // run_persist() releases them once a save succeeds
            }
            co_return co_await free_blocks(frontier, std::move(unlisted_frees));
        }
    }
    std::vector< homestore::blk_id > releasable;
    releasable.reserve(released.size());
    for (auto const& e : released)
        releasable.push_back(e.block);
    co_return co_await free_blocks(frontier, std::move(releasable));
}

// Without it a shutdown leaves the blocks the slots above the frontier superseded waiting in memory (deferred_frees_)
// for a frontier that only moves after the restart, and the restart loses them. Holds commit_mu_, so no index write
// lands after the checkpoint starts: nothing commits during a shutdown anyway.
sisl::async::task< void > CraftReplDev::advance_frontier_to_commit() {
    if (!state_store_ || !checkpoint_trigger_) co_return;    // without a store the blocks went at once
    if (faulted_.load(std::memory_order_acquire)) co_return; // nothing is persisted, so the frontier can't move
    auto const commit_lock = co_await commit_mu_.lock();
    int64_t commit_lsn;
    {
        std::lock_guard lk{state_mu_};
        if (state_.commit_lsn <= durable_.durable_commit_lsn) co_return;
        commit_lsn = state_.commit_lsn;
    }
    auto const cp = co_await checkpoint_trigger_(true /* force */);
    if (!cp || !*cp) {
        LOGW("shutdown: no checkpoint completed at commit_lsn={} ({}): the blocks waiting on it leak", commit_lsn,
             cp ? std::string{"skipped"} : cp.error().message());
        co_return;
    }
    (void)co_await advance_durable_commit(commit_lsn);
}

// A block an index write replaces belongs to an OLDER slot. With a state store, freeing it at once is unsafe: until a
// checkpoint covering the replacing slot completes, a restart applies that slot again from the journal; and while the
// older slot's record is in the journal, a peer may be served its bytes through it. So it is held, with the slot that
// wrote it if the journal still names it, until both are past (release_held_blocks()). A restart puts the blocks still
// held back on the list from their records (hold_superseded_blocks()). Without a store nothing is restored after a
// restart and nothing is served, so they go at once.
async_status CraftReplDev::release_superseded(int64_t replacing_lsn, std::vector< homestore::blk_id > blocks) {
    if (blocks.empty()) co_return ok();
    if (state_store_) {
        std::lock_guard lk{state_mu_};
        for (auto const& b : blocks) {
            auto const owner = journal_owner_locked(b);
            // Listed in the image when no record is sure to bring it back after a crash: none names it, or the record
            // that does is one a reclaim already running is dropping. The owner still bounds the free: a reclaim that
            // fails leaves the record servable.
            bool const listed = owner < 0 || owner <= std::max(reclaimed_upto_, reclaim_target_);
            hold_block_locked(replacing_lsn, owner, b, listed);
        }
        co_return ok();
    }
    co_return co_await free_blocks(replacing_lsn, std::move(blocks));
}

void CraftReplDev::note_journal_blocks_locked(int64_t lsn, homestore::multi_blk_id const& blkid) {
    if (!state_store_ || !blkid.is_valid()) return;
    auto& keys = journal_block_keys_[lsn];
    auto blocks = blkid; // iterated on a copy
    auto pieces = blocks.iterate();
    while (auto piece = pieces.next()) {
        std::pair const key{piece->chunk_num(), piece->blk_num()};
        journal_blocks_[key] = {piece->blk_count(), lsn};
        keys.push_back(key);
    }
}

void CraftReplDev::forget_journal_blocks_locked(int64_t lsn) {
    auto const it = journal_block_keys_.find(lsn);
    if (it == journal_block_keys_.end()) return;
    for (auto const& key : it->second) {
        if (auto b = journal_blocks_.find(key); b != journal_blocks_.end() && b->second.second == lsn)
            journal_blocks_.erase(b);
    }
    journal_block_keys_.erase(it);
}

void CraftReplDev::forget_journal_blocks_upto_locked(int64_t floor) {
    while (!journal_block_keys_.empty() && journal_block_keys_.begin()->first <= floor)
        forget_journal_blocks_locked(journal_block_keys_.begin()->first);
}

void CraftReplDev::hold_block_locked(int64_t replacing, int64_t owner, homestore::blk_id const& block, bool listed) {
    if (!held_keys_.insert({block.chunk_num(), block.blk_num()}).second) return; // held already
    deferred_frees_.push_back({.replacing = replacing, .owner = owner, .block = block, .listed = listed});
    if (listed) {
        // Nothing else is sure to find it after a crash: saved with the next image, kept there until it is freed.
        durable_.held_blocks.push_back(
            CraftHeldBlock{.replacing = replacing, .owner = owner, .chunk = block.chunk_num(), .blk = block.blk_num()});
    } else if (replacing > persisted_durable_commit_) {
        undurable_owners_.emplace(replacing, owner);
        undurable_owner_lsns_.insert(owner);
    }
}

void CraftReplDev::prune_undurable_owners_locked() {
    while (!undurable_owners_.empty() && undurable_owners_.begin()->first <= persisted_durable_commit_) {
        if (auto it = undurable_owner_lsns_.find(undurable_owners_.begin()->second); it != undurable_owner_lsns_.end())
            undurable_owner_lsns_.erase(it);
        undurable_owners_.erase(undurable_owners_.begin());
    }
}

int64_t CraftReplDev::journal_owner_locked(homestore::blk_id const& block) const {
    auto it = journal_blocks_.upper_bound({block.chunk_num(), block.blk_num()});
    if (it == journal_blocks_.begin()) return -1;
    --it;
    auto const& [first, extent] = *it;
    bool const inside = first.first == block.chunk_num() && block.blk_num() < first.second + extent.first;
    return inside ? extent.second : -1;
}

// The index a restart finds may already hold a slot of the replay window, flushed by a checkpoint after the durable
// frontier was recorded: a slot applied again finds there its own block, or a newer window slot's (applied again next),
// and neither may go. Any other block it replaces belongs to an older slot, live or covered by the frontier, and is
// still allocated: a block leaves the durable index before it's freed, as its free waits for a checkpoint covering the
// slot that replaced it.
void CraftReplDev::keep_replay_owned(int64_t lsn, std::vector< homestore::blk_id >& blocks) {
    std::lock_guard lk{state_mu_};
    std::erase_if(blocks, [&](homestore::blk_id const& b) {
        auto it = replay_blocks_.upper_bound({b.chunk_num(), b.blk_num()});
        if (it == replay_blocks_.begin()) return false;
        --it;
        auto const& [first, owner] = *it;
        return first.first == b.chunk_num() && b.blk_num() < first.second + owner.first && owner.second >= lsn;
    });
}

async_status CraftReplDev::free_blocks(int64_t lsn, std::vector< homestore::blk_id > blocks) {
    // Before the frees: a snapshot read that sees the epoch unchanged after its block reads read none of these.
    if (!blocks.empty()) blocks_freed_epoch_.fetch_add(1, std::memory_order_acq_rel);
    for (auto const& blk : blocks) {
        co_await detail::unwind_if_deep(); // see rebuild_overlay()
        if (auto fr = co_await journal_->free_data(homestore::multi_blk_id{blk}); !fr)
            LOGE("free_data failed reclaiming blk={} lsn={}: {}", blk.to_string(), lsn, fr.error().message());
    }
    co_return ok();
}

// Every block an Empty verdict voids is freed only once the verdict is durable, wherever the free happens (a Sync's
// apply, a voided write or fill). Otherwise a restart replaying the Sync with no memory of the verdict finds the slot's
// journal record and frees the same blocks a second time. The same for a write or fill a committed login dropped (its
// apply persists the login before freeing the slots its truncation dropped): without the login in the image, a restart
// counts the record live, and the login applied again frees its blocks a second time. If the image can't be made
// durable, the blocks leak.
async_status CraftReplDev::free_once_durable(int64_t lsn, homestore::multi_blk_id blkid) {
    {
        std::lock_guard lk{state_mu_};
        forget_journal_blocks_locked(lsn); // its blocks go with it, not as a superseded slot's
    }
    if (auto r = co_await persist_state(); !r) {
        LOGE("lsn={} voided or dropped, not durable: {} -- leaking its blocks rather than risk freeing them twice", lsn,
             r.error().message());
        co_return ok();
    }
    if (auto fr = co_await journal_->free_data(blkid); !fr)
        LOGE("freeing the blocks of voided or dropped lsn={} failed: {} -- they may leak", lsn, fr.error().message());
    co_return ok();
}

// ─── commit() (internal; never a wire op) ────────────────────────────────────
//
// Advances commit_lsn toward upto_lsn by applying each committable slot to the index. At most one
// run is ever active at a time, its caller holding commit_mu_; only that run writes commit_lsn. A
// piggybacked caller that finds a run active is a safe no-op -- the in-flight run covers the same ground,
// and every subsequent write()/keep_alive() retries the advance -- while a Sync's advance, unless commit_lsn already
// covers its watermark, waits its turn.
// Never holds state_mu_ across the co_await read_slot() suspension point below (same rule fetch_data's
// doc comment already establishes).

async_result< int64_t > CraftReplDev::commit(int64_t upto_lsn) {
    // A run already active covers the same ground. With no index configured (write-path-only tests), there's nothing
    // to apply.
    auto lock = commit_mu_.try_lock();
    auto const* index = lock ? index_ops() : nullptr;
    if (!index) {
        std::lock_guard lk{state_mu_};
        co_return state_.commit_lsn;
    }
    co_return co_await run_commit(*lock, upto_lsn, index);
}

#ifdef _PRERELEASE
async_result< int64_t > CraftReplDev::commit_with(int64_t upto_lsn, write_index_fn_t write_fn,
                                                  delete_index_fn_t delete_fn) {
    auto lock = commit_mu_.try_lock();
    if (!lock) {
        std::lock_guard lk{state_mu_};
        co_return state_.commit_lsn;
    }
    IndexOps const index{std::move(write_fn), std::move(delete_fn)};
    co_return co_await run_commit(*lock, upto_lsn, &index);
}

void CraftReplDev::use_test_index(write_index_fn_t write_fn, delete_index_fn_t delete_fn) {
    // Swapped in place, so no commit run may be using the current ops: set it up before any traffic.
    auto const idle = commit_mu_.try_lock();
    RELEASE_ASSERT(idle.has_value(), "use_test_index() while a commit run holds commit_mu_");
    index_ops_ = IndexOps{std::move(write_fn), std::move(delete_fn)};
}
#endif

// Runs commit_impl() and records where it stopped on a failure: the slot just above the commit_lsn it reached, handed
// back through `stop` too if given. A run that gets past a recorded stop clears it.
async_result< int64_t > CraftReplDev::run_commit(AsyncMutex::Lock const& lock, int64_t upto_lsn, IndexOps const* index,
                                                 CommitStop* stop) {
    auto r = co_await commit_impl(lock, upto_lsn, index);
    std::lock_guard lk{state_mu_};
    if (!r) {
        last_commit_stop_ = CommitStop{.lsn = state_.commit_lsn + 1, .error = r.error()};
        if (stop) *stop = *last_commit_stop_;
    } else if (last_commit_stop_ && state_.commit_lsn >= last_commit_stop_->lsn) {
        last_commit_stop_.reset();
    }
    co_return r;
}

// A Sync's commit advance: unless commit_lsn already covers rs_commit_lsn, waits for a running commit, then runs its
// own, so each slot it steps over reaches the index and nothing can lower commit_lsn afterwards. Best effort, like the
// catch-up before it: a slot that can't be indexed stops the advance just below it.
async_status CraftReplDev::advance_commit_for_sync(int64_t rs_commit_lsn, bool* index_failed) {
    {
        // Already indexed this far: only the commit_mu_ holder writes commit_lsn, and it never decreases. Waiting for a
        // client's run would only park the apply queue behind it.
        std::lock_guard lk{state_mu_};
        if (rs_commit_lsn <= state_.commit_lsn) co_return ok();
    }
    auto self = shared_from_this();
    auto const lock = co_await commit_mu_.lock();
    // Checked again once the mutex is ours, because the wait for it can be long: catch-up may have faulted the
    // partition meanwhile, and a faulted partition's index stays as the fault left it.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("apply_sync_rs_commit_lsn: the partition faulted -- commit advance toward {} not made", rs_commit_lsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    CommitStop stop;
    if (auto r = co_await run_commit(lock, rs_commit_lsn, index_ops(), &stop); !r) {
        // A fault during the run (commit_impl() checks after each of its waits) fails the advance, as above.
        if (faulted_.load(std::memory_order_acquire)) {
            LOGE("apply_sync_rs_commit_lsn: the partition faulted during the commit advance toward {}", rs_commit_lsn);
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        LOGE("apply_sync_rs_commit_lsn: commit advance toward {} stopped at {}: {}", rs_commit_lsn, stop.lsn,
             r.error().message());
        if (index_failed) *index_failed = true;
    }
    co_return ok();
}

async_result< int64_t > CraftReplDev::commit_impl([[maybe_unused]] AsyncMutex::Lock const& lock, int64_t upto_lsn,
                                                  IndexOps const* index) {
    DEBUG_ASSERT(commit_mu_.holds(lock), "commit_impl without holding commit_mu_");
    int64_t commit_lsn, last_append_lsn, replay_upto;
    {
        std::lock_guard lk{state_mu_};
        commit_lsn = state_.commit_lsn;
        last_append_lsn = state_.last_append_lsn;
        replay_upto = replay_upto_;
    }
    // Tracks the highest lsn successfully applied so far, updated per-iteration below WITHOUT
    // state_mu_. Written to the shared state_.commit_lsn exactly once, in
    // RunningGuard's destructor, instead of per-iteration -- see the destructor's own comment for why
    // this trades a per-iteration lock for a real (accepted) staleness window on the read path.
    int64_t final_commit_lsn = commit_lsn;

    // Guaranteed reset on every exit path (stall, success, or error): a local RAII object's destructor
    // runs when the coroutine frame unwinds, exactly like a plain function's locals on return. Also
    // runs the checkpoint-interval check here rather than only on the happy-path tail: folding it into
    // this same critical section means every exit -- including an early error return mid-loop -- still
    // gets a chance to fire the checkpoint (a slot that keeps failing on retry no longer permanently
    // starves it), and merges what would otherwise be two separate state_mu_ acquisitions into one.
    struct RunningGuard {
        CraftReplDev* self;
        int64_t* final_commit_lsn_ptr;
        ~RunningGuard() {
            bool should_checkpoint;
            {
                std::lock_guard lk{self->state_mu_};
                self->state_.commit_lsn = *final_commit_lsn_ptr; // only the commit_mu_ holder writes it
                self->indexing_lsn_ = *final_commit_lsn_ptr;     // drop a slot that failed before reaching the index
                if (*final_commit_lsn_ptr >= self->replay_upto_) self->replay_blocks_.clear(); // the window is passed
                should_checkpoint = self->checkpoint_interval_crossed_locked(*final_commit_lsn_ptr);
            }
            if (should_checkpoint) self->fire_checkpoint_trigger(*final_commit_lsn_ptr);
        }
    } guard{this, &final_commit_lsn};

    int64_t const target = std::min(upto_lsn, last_append_lsn);
    // A faulted partition's index stays as the fault left it. Checked at every slot and after the slot's journal read,
    // because each wait in this loop (a read, a superseded block's release) lets the catch-up runner, which doesn't
    // hold commit_mu_, fault the partition.
    auto const faulted = [this] { return faulted_.load(std::memory_order_acquire); };
    for (int64_t lsn = commit_lsn + 1; lsn <= target; ++lsn) {
        if (faulted()) co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        bool is_missing, is_empty;
        {
            std::lock_guard lk{state_mu_};
            // A slot a truncation dropped since this run began is gone, like a missing one.
            is_missing = missing_lsns_.contains(lsn) || lsn > state_.last_append_lsn;
            is_empty = empty_lsns_.contains(lsn);
            // Same lock as apply's Empty guard and truncate_tail_locked(): once set, a verdict for lsn faults, and a
            // truncation below it fails, instead of freeing.
            if (!is_missing && !is_empty) indexing_lsn_ = lsn;
        }
        if (is_missing) break; // stall at the first hole -- not an error
        if (!index) {
            // No index to apply to (write-path-only tests): step over the slot, retiring its overlay entry.
            retire_overlay_slot(lsn);
            final_commit_lsn = lsn;
            continue;
        }
        // A slot journalled before the restart may be applied again over an index that already holds its own block or a
        // newer slot's for the same LBA: those stay (see replay_upto_).
        bool const replaying = lsn <= replay_upto;

        if (!is_empty) {
            co_await detail::unwind_if_deep(); // a long backlog committed at once: see rebuild_overlay()
            auto slot_r = co_await journal_->read_slot(lsn);
            if (!slot_r) co_return std::unexpected(slot_r.error());
            if (faulted()) co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            auto& slot = *slot_r;

            lba_t const start_lba = static_cast< lba_t >(slot.lba_off_bytes) / lba_size_;
            uint32_t const nlbas = static_cast< uint32_t >(slot.len_bytes / lba_size_);
            // Defense-in-depth: write() rejects len==0 at the client boundary, but a stale/legacy
            // on-disk record could still have one. nlbas==0 must never reach the end_lba
            // computation below -- start_lba + 0 - 1 underflows lba_t (unsigned) into a
            // near-UINT64_MAX range that would be applied to the real index.
            if (nlbas == 0) {
                LOGE("commit: slot lsn={} has len_bytes={} (nlbas=0) -- malformed record, aborting", lsn,
                     slot.len_bytes);
                co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            }
            lba_t const end_lba = start_lba + nlbas - 1;

            if (slot.all_zeros) {
                std::vector< homestore::blk_id > freed;
                if (auto r = index->del(start_lba, end_lba, freed); !r) co_return std::unexpected(r.error());
                // Reclaim what the delete unmapped (release_superseded() says when); a failed free merely leaks.
                if (replaying) keep_replay_owned(lsn, freed);
                co_await release_superseded(lsn, std::move(freed));
            } else {
                // Decompose the slot's blkid into per-LBA single-block BlockInfo entries -- same shape
                // as write()'s own overlay-population decomposition and volume.cpp's non-CRAFT path.
                std::unordered_map< lba_t, BlockInfo > blocks_info;
                auto pieces = slot.blkid.iterate();
                uint32_t csum_idx = 0;
                lba_t lba = start_lba;
                while (auto piece = pieces.next()) {
                    for (homestore::blk_count_t i = 0; i < piece->blk_count(); ++i, ++lba, ++csum_idx) {
                        // Defense-in-depth matching populate_overlay()'s identical guard: csums should
                        // have exactly nlbas entries (write() computes and stores them that way), but a
                        // corrupt on-disk blob could produce a shorter array -- an OOB read here would
                        // silently fabricate a checksum rather than signalling the corruption.
                        if (csum_idx >= slot.csums.size()) {
                            LOGE("commit: csums array shorter ({}) than blkid piece count (lba={} lsn={}) "
                                 "-- corrupt on-disk record, aborting commit for this lsn",
                                 slot.csums.size(), lba, lsn);
                            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
                        }
                        homestore::blk_id single_bid{static_cast< homestore::blk_num_t >(piece->blk_num() + i), 1,
                                                     piece->chunk_num()};
                        blocks_info.emplace(lba, BlockInfo{single_bid, homestore::blk_id{}, slot.csums[csum_idx]});
                    }
                }
                if (auto r = index->write(start_lba, end_lba, blocks_info); !r) co_return std::unexpected(r.error());
                // Reclaim any superseded old blkid (release_superseded() says when).
                // old_blkid == new_blkid means this slot was already applied (crash-replay of an
                // idempotent commit before commit_lsn was durably persisted): the index already holds
                // this exact blkid, so freeing it here would free a block the index still references.
                std::vector< homestore::blk_id > superseded;
                for (auto const& [_, info] : blocks_info) {
                    if (!info.old_blkid.is_valid() || info.old_blkid == info.new_blkid) continue;
                    superseded.push_back(info.old_blkid);
                }
                if (replaying) keep_replay_owned(lsn, superseded);
                co_await release_superseded(lsn, std::move(superseded));
            }

            retire_overlay_range(start_lba, end_lba, lsn);
        } else {
            // Empty-verdicted (S5 SyncRSCommitLSN): the index deliberately never applies this lsn.
            // But "Empty beats data" reconciliation (see request_resolution's doc comment in
            // home_blocks.hpp) means the verdict holds even if THIS replica itself already journaled
            // real data for it -- e.g. the leader's resolution round verdicted Empty without
            // successfully using this replica as a holder. If that happened, write()'s post-flight
            // already created a real overlay entry for it that would otherwise never get retired
            // (permanently stale, and -- worse -- still SERVED on reads, since the overlay wins over
            // the index within the horizon, directly contradicting the Empty verdict). The overlay's
            // own extent for this lsn gives the range to retire, so the journal isn't read: usually this
            // lsn was this replica's OWN gap, resolved as empty because no replica anywhere held it, and
            // there's nothing to retire.
            retire_overlay_slot(lsn);
        }

        final_commit_lsn = lsn; // no lock -- see final_commit_lsn's own doc comment above
    }

    co_return final_commit_lsn;
}

// ─── overlay population (shared by write() and rebuild_overlay()) ───────────

void CraftReplDev::retire_overlay_range(lba_t start_lba, lba_t end_lba, int64_t retiring_lsn) {
    std::lock_guard lk{overlay_mu_};
    for (lba_t l = start_lba; l <= end_lba; ++l)
        drop_overlay_version_locked(l, retiring_lsn);
}

void CraftReplDev::retire_overlay_slot(int64_t lsn) {
    std::lock_guard lk{overlay_mu_};
    auto const extent = overlay_extent_.find(lsn);
    if (extent == overlay_extent_.end()) return; // owns no overlay entry
    auto const start_lba = extent->second.start_lba;
    auto const nlbas = extent->second.nlbas;
    for (uint32_t i = 0; i < nlbas; ++i)
        drop_overlay_version_locked(start_lba + i, lsn); // the last drops the extent
}

void CraftReplDev::set_overlay_entry_locked(lba_t lba, OverlayEntry entry, lba_t start_lba, uint32_t nlbas) {
    if (!overlay_[lba].try_emplace(entry.lsn, entry).second) return;
    ++overlay_extent_.try_emplace(entry.lsn, OverlayExtent{.start_lba = start_lba, .nlbas = nlbas}).first->second.live;
}

void CraftReplDev::drop_overlay_version_locked(lba_t lba, int64_t lsn) {
    auto it = overlay_.find(lba);
    if (it == overlay_.end()) return;
    auto& versions = it->second;
    if (auto v = versions.find(lsn); v != versions.end()) drop_overlay_version_locked(versions, v);
    if (versions.empty()) overlay_.erase(it);
}

CraftReplDev::OverlayVersions::iterator CraftReplDev::drop_overlay_version_locked(OverlayVersions& versions,
                                                                                  OverlayVersions::iterator it) {
    if (auto extent = overlay_extent_.find(it->first); extent != overlay_extent_.end() && --extent->second.live == 0)
        overlay_extent_.erase(extent);
    return versions.erase(it);
}

CraftReplDev::SlotClaim CraftReplDev::peek_slot_write_locked(int64_t lsn) const {
    if (in_flight_write_dlsns_.contains(lsn)) return SlotClaim::in_flight;
    if (empty_lsns_.contains(lsn) || (lsn <= state_.last_append_lsn && !missing_lsns_.contains(lsn)))
        return SlotClaim::held;
    return SlotClaim::claimed;
}

CraftReplDev::SlotClaim CraftReplDev::claim_slot_write_locked(int64_t lsn) {
    auto const claim = peek_slot_write_locked(lsn);
    if (claim == SlotClaim::claimed) in_flight_write_dlsns_.insert(lsn);
    return claim;
}

bool CraftReplDev::writes_in_flight_locked(std::optional< uint64_t > upto_term) const {
    if (!upto_term) return !in_flight_write_dlsns_.empty();
    for (int64_t lsn : in_flight_write_dlsns_) {
        auto const it = in_flight_write_terms_.find(lsn);
        if (it == in_flight_write_terms_.end() || it->second <= *upto_term)
            return true; // a fill counts for every session
    }
    return false;
}

void CraftReplDev::release_slot_write(int64_t lsn) {
    {
        std::lock_guard lk{state_mu_};
        in_flight_write_dlsns_.erase(lsn);
        in_flight_write_terms_.erase(lsn);
        truncated_in_flight_.erase(lsn);
        // Only one release resumes waiters at a time; the one doing so rechecks after each. Two could each take a
        // waiter off the list before either ran, and the first resumed could then destroy the other's caller.
        if (resuming_drains_ || drain_waiters_.empty()) return;
        resuming_drains_ = true;
    }
    // Waiters come off the list one at a time, each just before it resumes: one resumed ahead of it may have started a
    // write (the rest then wait for that one), or destroyed another waiter, whose guard has taken it off the list.
    while (true) {
        std::shared_ptr< sisl::async::value_awaitable< bool > > next;
        {
            std::lock_guard lk{state_mu_};
            auto const it = std::ranges::find_if(
                drain_waiters_, [this](DrainWaiter const& w) { return !writes_in_flight_locked(w.upto_term); });
            if (it == drain_waiters_.end()) {
                resuming_drains_ = false;
                return;
            }
            next = std::move(it->drained);
            drain_waiters_.erase(it);
        }
        next->complete(true); // outside the lock: resumes its caller here
    }
}

sisl::async::task< void > CraftReplDev::drain_writes() {
    // Rechecked after each wake-up: a caller resumed ahead of this one may have started a write since.
    while (true) {
        auto drained = std::make_shared< sisl::async::value_awaitable< bool > >();
        {
            std::lock_guard lk{state_mu_};
            if (in_flight_write_dlsns_.empty()) co_return;
            drain_waiters_.push_back({drained, std::nullopt});
        }
        // If this frame is destroyed while it waits (its caller gave up), the waiter leaves the list, so no release
        // resumes it. Destroying it while another thread releases it is a race the caller must avoid, as for
        // AsyncMutex.
        struct AbandonGuard {
            CraftReplDev* dev;
            std::shared_ptr< sisl::async::value_awaitable< bool > > const& waiter;
            ~AbandonGuard() {
                std::lock_guard lk{dev->state_mu_};
                std::erase_if(dev->drain_waiters_, [this](DrainWaiter const& w) { return w.drained == waiter; });
            }
        } const guard{this, drained};
        co_await *drained;
    }
}

sisl::async::task< bool > CraftReplDev::drain_writes(uint64_t upto_term, Canceller& cancel) {
    while (true) {
        auto drained = std::make_shared< sisl::async::value_awaitable< bool > >();
        {
            std::lock_guard lk{state_mu_};
            if (!writes_in_flight_locked(upto_term)) co_return true;
            drain_waiters_.push_back({drained, upto_term});
        }
        // Taken off the list under state_mu_ by whichever comes first, a release or the cancel: only that one resumes
        // it.
        bool const armed = cancel.arm(
            [this, drained] {
                std::lock_guard lk{state_mu_};
                return std::erase_if(drain_waiters_, [&](DrainWaiter const& w) { return w.drained == drained; }) > 0;
            },
            [drained] { drained->complete(false); });
        // Off the list and disarmed however the wait ends, a destroyed frame included.
        struct Guard {
            CraftReplDev* dev;
            Canceller& cancel;
            std::shared_ptr< sisl::async::value_awaitable< bool > > const& waiter;
            ~Guard() {
                cancel.disarm();
                std::lock_guard lk{dev->state_mu_};
                std::erase_if(dev->drain_waiters_, [this](DrainWaiter const& w) { return w.drained == waiter; });
            }
        } const guard{this, cancel, drained};
        if (!armed) co_return false;
        if (!co_await *drained) co_return false;
    }
}

bool CraftReplDev::missing_at_capacity_locked(int64_t lsn) const {
    return lsn > state_.last_append_lsn + 1 && missing_lsns_.size() >= max_missing_lsns_;
}

void CraftReplDev::erase_login_dropped(std::vector< JournalSlot >& slots, std::string_view who) {
    std::optional< std::pair< int64_t, uint64_t > > first; // (lsn, term), for the log
    size_t erased;
    {
        std::lock_guard lk{state_mu_};
        erased = std::erase_if(slots, [&](JournalSlot const& slot) {
            if (slot.is_empty || !dropped_by_login_locked(slot.lsn, slot.term)) return false;
            if (!first) first.emplace(slot.lsn, slot.term);
            return true;
        });
    }
    if (erased > 0)
        LOGW("{}: skipped {} fetched slot(s) a login dropped (first lsn={} at term {})", who, erased, first->first,
             first->second);
}

void CraftReplDev::populate_overlay(int64_t dlsn, lba_t start_lba, uint32_t nlbas, bool all_zeros,
                                    homestore::multi_blk_id const& blkid,
                                    std::vector< homestore::csum_t > const& csums) {
    lba_t lba = start_lba;
    std::lock_guard lk{overlay_mu_};
    if (all_zeros) {
        for (uint32_t i = 0; i < nlbas; ++i, ++lba)
            set_overlay_entry_locked(lba, OverlayEntry{.lsn = dlsn, .all_zeros = true}, start_lba, nlbas);
    } else {
        // Decompose blkid's pieces (each a contiguous run of blocks) into single-block blk_ids,
        // one per LBA -- same shape as volume.cpp's non-CRAFT write path (volume.cpp:239-253),
        // generalized to multi_blk_id::iterate() since CRAFT's blkid may have more than one piece.
        auto pieces = blkid.iterate();
        uint32_t csum_idx = 0;
        while (auto piece = pieces.next()) {
            for (homestore::blk_count_t i = 0; i < piece->blk_count(); ++i, ++lba, ++csum_idx) {
                // Defense-in-depth: csums normally has exactly nlbas entries (write() computes it
                // that way, and rebuild_overlay()'s read_slot() call is expected to validate the
                // on-disk array length matches its own parsed nlbas) -- but rebuild_overlay()'s data
                // ultimately comes from a persisted blob, so a corrupted/truncated on-disk record
                // must not turn into an out-of-bounds read here.
                if (csum_idx >= csums.size()) {
                    LOGE("populate_overlay: csums array shorter ({}) than blkid piece count needs (lba={} "
                         "dlsn={}) -- skipping remaining LBAs for this entry",
                         csums.size(), lba, dlsn);
                    return;
                }
                homestore::blk_id single_bid{static_cast< homestore::blk_num_t >(piece->blk_num() + i), 1,
                                             piece->chunk_num()};
                set_overlay_entry_locked(lba, OverlayEntry{.lsn = dlsn, .blkid = single_bid, .csum = csums[csum_idx]},
                                         start_lba, nlbas);
            }
        }
    }
}

void CraftReplDev::populate_overlay_from_slot(int64_t lsn, JournalSlot const& slot,
                                              homestore::multi_blk_id const& blkid) {
    // Skipped rather than published: populate_overlay() walks blkid, not nlbas, and commit_impl() rejects
    // nlbas == 0, so nothing would ever retire the entry.
    uint32_t const nlbas = static_cast< uint32_t >(slot.len_bytes / lba_size_);
    if (nlbas == 0) {
        LOGE("slot lsn={} has len_bytes={} (nlbas=0) -- malformed record, no overlay entry", lsn, slot.len_bytes);
        return;
    }
    populate_overlay(lsn, static_cast< lba_t >(slot.lba_off_bytes) / lba_size_, nlbas, slot.all_zeros, blkid,
                     slot.csums);
}

// ─── read() ───────────────────────────────────────────────────────────────────
//
// Serves [addr, addr+len) as of read_lsn: per LBA, the newest journal-tail overlay version (appended but not yet
// indexed) at or below read_lsn, else the LBA index. A version above read_lsn is held but never served. Never fetches
// from a peer.

async_result< craft::read_result > CraftReplDev::read(craft::client_hdr hdr, int64_t read_lsn, uint64_t addr,
                                                      uint64_t len, sisl::sg_list dest) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // After a snapshot install, reads wait until commit_lsn reaches the gate: below the trailer's W_hi a fuzzy region
    // may hold a version newer than the read horizon, and up to P this member may have acked writes it dropped.
    {
        std::lock_guard lk{state_mu_};
        if (state_.commit_lsn < read_gate_) {
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_ELIGIBLE));
        }
    }
    // Checked ahead of recovering_: a faulted partition is permanent, not a "still starting up,
    // try again shortly" condition -- see faulted_'s doc comment.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("read rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("read rejected: overlay rebuild in progress after restart");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    {
        std::lock_guard lock{state_mu_};
        if (hdr.term != state_.term) {
            LOGW("read rejected: stale term want={} got={}", state_.term, hdr.term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // A committed login has replaced this session: its truncation may have dropped an LBA's newest version, and
        // the older one isn't readable again until the login applies. Checked again once the read is done.
        if (logged_out_at_locked(hdr.term)) { // as for a write: no client owns the volume after a logout
            LOGW("read rejected: session {} logged out", hdr.term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        if (hdr.term < login_fence_term_) {
            LOGW("read rejected: term={} fenced by a committed login (term {})", hdr.term, login_fence_term_);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // The lease too, as write() does: a client that only reads is still there.
        note_client_contact();
        raise_all_committed_locked(hdr.all_committed_lsn); // as write() does
        // The session's resolved prefix caps background SyncRSCommitLSN rounds (-1 = not sent).
        if (hdr.commit_lsn >= 0) client_commit_lsn_ = std::max(client_commit_lsn_, hdr.commit_lsn);
    }
    // Best-effort piggyback, same reasoning as write()'s: read()'s own success does not depend on
    // whether commit() advances further, so a genuine commit() fault here is swallowed rather than
    // failing an otherwise-servable read.
    co_await commit(hdr.commit_lsn);

    if (!indx_tbl_) {
        LOGW("read rejected: no index configured");
        co_return std::unexpected(make_error_condition(std::errc::not_supported));
    }
    read_index_fn_t read_fn = [this](lba_t s, lba_t e, index_kv_list_t& kvs) {
        return indx_tbl_->read_from_index(s, e, kvs);
    };
    auto r = co_await read_in_session(hdr.term, read_lsn, addr, len, std::move(dest), read_fn);
    co_return r;
}

// A login that committed while the read ran may have dropped the version it served, or once applied, freed the blocks
// it read, so the read fails whatever it found. The fence goes up at the login's commit, ahead of both.
async_result< craft::read_result > CraftReplDev::read_in_session(uint64_t term, int64_t read_lsn, uint64_t addr,
                                                                 uint64_t len, sisl::sg_list dest,
                                                                 read_index_fn_t const& read_fn) {
    auto r = co_await read_impl(read_lsn, addr, len, std::move(dest), read_fn);
    std::lock_guard lk{state_mu_};
    if (term < login_fence_term_) {
        LOGW("read rejected: a login at term {} committed while this read from term {} ran", login_fence_term_, term);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }
    co_return r;
}

#ifdef _PRERELEASE
async_result< craft::read_result > CraftReplDev::read_with(int64_t read_lsn, uint64_t addr, uint64_t len,
                                                           sisl::sg_list dest, read_index_fn_t read_fn,
                                                           std::optional< uint64_t > term) {
    if (term) {
        auto r = co_await read_in_session(*term, read_lsn, addr, len, std::move(dest), read_fn);
        co_return r;
    }
    auto r = co_await read_impl(read_lsn, addr, len, std::move(dest), read_fn);
    co_return r;
}
#endif

// Core apply algorithm behind read(): merges committed index state with the journal-tail overlay
// (versions <= read_lsn), reads every data-carrying LBA, verifies its checksum, and collapses any
// all-zero-content LBA to a hole extent -- this scan runs ONLY here, never on the write path.
async_result< craft::read_result > CraftReplDev::read_impl(int64_t read_lsn, uint64_t addr, uint64_t len,
                                                           sisl::sg_list dest, read_index_fn_t const& read_fn) {
    // Same boundary validation as write(): nlbas=0 would underflow end_lba below (lba_t is unsigned).
    // The upper bound also prevents nlbas itself from landing anywhere near UINT32_MAX (which would
    // size sources/is_hole below to a multi-gigabyte allocation from one client-controlled len) --
    // read(), like write(), is reachable straight from the client wire, so len is untrusted input.
    const uint64_t max_io_len = HB_DYNAMIC_CONFIG(craft_max_io_len_mb) * 1024ULL * 1024ULL;
    if (len == 0 || len % lba_size_ != 0 || addr % lba_size_ != 0 || len > max_io_len) {
        LOGW("read rejected: addr={} len={} not block-aligned (lba_size={}) or exceeds max {}", addr, len, lba_size_,
             max_io_len);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    // read_lsn=-1 means nothing is committed yet: the overlay clamp (lsn <= read_lsn) skips every in-flight write,
    // and the horizon check below rejects it as HORIZON_STALE once the index holds anything, so it only ever serves
    // zeros for a never-committed volume.
    if (read_lsn < -1) {
        LOGW("read rejected: negative read_lsn={}", read_lsn);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    lba_t const start_lba = static_cast< lba_t >(addr) / lba_size_;
    uint32_t const nlbas = static_cast< uint32_t >(len / lba_size_);
    // Defense-in-depth, mirroring commit_impl()'s identical guard: with len bounded above, nlbas can
    // only be 0 here if len==0 (already rejected), but this stays as a hard backstop against any
    // future change to the bound above reintroducing the underflow risk.
    if (nlbas == 0) {
        LOGE("read rejected: addr={} len={} produced nlbas=0 -- malformed request", addr, len);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    lba_t const end_lba = start_lba + nlbas - 1;

    // Taken in this order with no lock across them. commit_impl() indexes a slot before retiring its overlay
    // version, so a version <= read_lsn missing from the overlay copy is in the index copy; and it raises
    // indexing_lsn_ before indexing, so an index copy holding anything newer than read_lsn fails the horizon check.
    struct Source {
        bool hole{true};
        homestore::blk_id blkid{};
        homestore::csum_t csum{0};
    };
    std::vector< std::optional< Source > > from_overlay(nlbas);
    {
        std::lock_guard lk{overlay_mu_};
        for (uint32_t i = 0; i < nlbas; ++i) {
            auto it = overlay_.find(start_lba + i);
            if (it == overlay_.end()) continue;
            auto v = it->second.upper_bound(read_lsn);
            if (v == it->second.begin()) continue;
            auto const& entry = std::prev(v)->second;
            from_overlay[i] = entry.all_zeros ? Source{} : Source{false, entry.blkid, entry.csum};
        }
    }

    index_kv_list_t index_kvs;
    if (auto r = read_fn(start_lba, end_lba, index_kvs); !r) co_return std::unexpected(r.error());

    int64_t commit_lsn, index_horizon;
    {
        std::lock_guard lk{state_mu_};
        commit_lsn = state_.commit_lsn;
        // After a restart the index may also hold slots up to replay_upto_: a checkpoint flushes the index whenever it
        // runs, while commit_lsn comes back from the durable commit frontier.
        index_horizon = std::max({commit_lsn, indexing_lsn_, replay_upto_});
    }
    // Apply is a blind overwrite, so once the index may hold a slot above read_lsn the older version is gone
    // (CRAFT-Design: "writes above H are ignored even if the replica holds them").
    if (read_lsn < index_horizon) {
        LOGW("read rejected: read_lsn={} is below what the index may hold ({}, commit_lsn={}) -- horizon already "
             "advanced, unanswerable",
             read_lsn, index_horizon, commit_lsn);
        co_return std::unexpected(make_error_condition(volume_error::HORIZON_STALE));
    }

    std::unordered_map< lba_t, VolumeIndexValue > index_map;
    index_map.reserve(index_kvs.size());
    for (auto const& [key, value] : index_kvs)
        index_map.emplace(key.lba(), value);

    std::vector< Source > sources(nlbas);
    uint32_t overlay_hits = 0, index_hits = 0, holes = 0;
    for (uint32_t i = 0; i < nlbas; ++i) {
        if (from_overlay[i]) {
            sources[i] = *from_overlay[i];
            ++overlay_hits;
        } else if (auto idx_it = index_map.find(start_lba + i); idx_it != index_map.end()) {
            sources[i] = Source{false, idx_it->second.blkid(), idx_it->second.checksum()};
            ++index_hits;
        }
        if (sources[i].hole) ++holes;
    }
    if (holes > 0)
        LOGD("read: {} hole(s) addr={} len={} read_lsn={} index_horizon={} commit_lsn={} overlay_hits={} "
             "index_hits={}",
             holes, addr, len, read_lsn, index_horizon, commit_lsn, overlay_hits, index_hits);

    // dest is a single flat iovec -- same assumption write()'s CRC computation already makes; every
    // sg_list CRAFT builds anywhere in this codebase is a single iovec.
    if (dest.iovs.empty()) {
        LOGW("read rejected: dest sg_list has no iovecs (size={})", dest.size);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    // dest.iovs[0].iov_len must be able to hold the full requested range -- an undersized buffer
    // would otherwise have the memset/read_data calls below write past its end.
    uint64_t const dest_capacity = static_cast< uint64_t >(nlbas) * lba_size_;
    if (dest.iovs[0].iov_len < dest_capacity) {
        LOGW("read rejected: dest iov_len={} smaller than required={} (nlbas={} lba_size={})", dest.iovs[0].iov_len,
             dest_capacity, nlbas, lba_size_);
        co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    auto* dest_buf = static_cast< uint8_t* >(dest.iovs[0].iov_base);
    std::vector< bool > is_hole(nlbas, false); // value-initialized to false regardless; explicit for clarity

    for (uint32_t i = 0; i < nlbas;) {
        if (sources[i].hole) {
            is_hole[i] = true;
            std::memset(dest_buf + i * lba_size_, 0, lba_size_);
            ++i;
            continue;
        }
        // Extend the contiguous run: same blk_num/chunk-progression merge volume.cpp's non-CRAFT
        // read path uses (generate_blkids_to_read) -- batches one async_read per contiguous run
        // instead of one per LBA. Capped at blk_count_t's max (65535): craft_max_io_len_mb (up to
        // 128 MiB by default) / a small lba_size_ can produce a single contiguous run far larger
        // than blk_count_t (uint16_t) can hold, which would otherwise silently truncate in the
        // static_cast below. Splitting into an extra run here just costs one more read_data batch
        // in that rare case -- correctness is unaffected, nothing is lost or misread.
        uint32_t j = i + 1;
        while (j < nlbas && !sources[j].hole && sources[j].blkid.blk_num() == sources[j - 1].blkid.blk_num() + 1 &&
               sources[j].blkid.chunk_num() == sources[j - 1].blkid.chunk_num() &&
               (j - i) < std::numeric_limits< homestore::blk_count_t >::max()) {
            ++j;
        }
        uint32_t const run_nlbas = j - i;
        homestore::multi_blk_id const run_blkid{
            sources[i].blkid.blk_num(), static_cast< homestore::blk_count_t >(run_nlbas), sources[i].blkid.chunk_num()};
        sisl::sg_list run_sg;
        run_sg.size = run_nlbas * lba_size_;
        run_sg.iovs.push_back(iovec{dest_buf + i * lba_size_, run_sg.size});
        if (auto r = co_await journal_->read_data(run_blkid, run_sg); !r) co_return std::unexpected(r.error());

        for (uint32_t k = i; k < j; ++k) {
            uint8_t const* lba_buf = dest_buf + k * lba_size_;
            // CRC is checked FIRST, unconditionally -- a bit-flip that happens to zero out real
            // (non-zero-checksummed) data must surface as CRC_MISMATCH, not silently collapse to an
            // indistinguishable hole. Only once the content is verified intact does the all-zero
            // collapse below decide hole-vs-data.
            auto const computed = crc16_t10dif(k_craft_crc16_seed, lba_buf, lba_size_);
            if (computed != sources[k].csum) {
                LOGE("read: crc mismatch lba={} expected={} actual={}", start_lba + k, sources[k].csum, computed);
                co_return std::unexpected(make_error_condition(volume_error::CRC_MISMATCH));
            }
            // Read-time-only collapse: a data write whose payload happened to be all-zero bytes
            // reads back as a hole. This scan must never run on the write path.
            is_hole[k] = std::all_of(lba_buf, lba_buf + lba_size_, [](uint8_t b) { return b == 0; });
        }
        i = j;
    }

    // Merge adjacent same-type LBAs into extents, ascending by addr.
    std::vector< craft::io_extent > extents;
    for (uint32_t i = 0; i < nlbas;) {
        uint32_t j = i + 1;
        while (j < nlbas && is_hole[j] == is_hole[i])
            ++j;
        extents.push_back(
            craft::io_extent{(start_lba + i) * lba_size_, (j - i) * static_cast< uint64_t >(lba_size_), is_hole[i]});
        i = j;
    }

    craft::lsn_pair snapshot;
    {
        std::lock_guard lk{state_mu_};
        snapshot = {state_.commit_lsn, state_.last_append_lsn};
    }
    co_return craft::read_result{std::move(extents), snapshot};
}

async_result< craft::lsn_pair > CraftReplDev::keep_alive(craft::client_hdr hdr) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // Checked ahead of recovering_: a faulted partition is permanent, not a "still starting up,
    // try again shortly" condition -- see faulted_'s doc comment.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("keep_alive rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("keep_alive rejected: overlay rebuild in progress after restart");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    {
        std::lock_guard lock{state_mu_};
        if (hdr.term != state_.term) {
            LOGW("keep_alive rejected: stale term want={} got={}", state_.term, hdr.term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // Rejected too, because a keep_alive would move the commit frontier for a client that has left.
        if (logged_out_at_locked(hdr.term)) {
            LOGW("keep_alive rejected: session {} logged out", hdr.term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        note_client_contact(); // the lease (check_lease())
        raise_all_committed_locked(hdr.all_committed_lsn);
        // The session's resolved prefix caps background SyncRSCommitLSN rounds (-1 = not sent).
        if (hdr.commit_lsn >= 0) client_commit_lsn_ = std::max(client_commit_lsn_, hdr.commit_lsn);
    }

    touch_watchdog();
    request_reclaim(); // all_committed_lsn may have raised the reclaim floor

    // Unlike write()'s piggyback, advancing the frontier IS this call's entire purpose -- a genuine
    // commit() fault (not a stall, which is never an error) propagates to the caller instead of being
    // silently swallowed.
    if (auto r = co_await commit(hdr.commit_lsn); !r) co_return std::unexpected(r.error());

    std::lock_guard lock{state_mu_};
    co_return craft::lsn_pair{state_.commit_lsn, state_.last_append_lsn};
}

// ─── swap point (Case 7) ─────────────────────────────────────────────────────
// The client swapped this member in at J (craft_client replace_member(): every dLSN above J is sent here, and some at
// or below may be too). Saved before the answer, so a restart keeps it: until commit_lsn reaches J, this joiner's
// lack of a slot is no evidence (pending_joiner()).
async_status CraftReplDev::swap_point(craft::client_hdr hdr, int64_t j) {
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("swap_point rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    // J + 1 is what's saved: INT64_MAX would overflow it.
    if (j < -1 || j == std::numeric_limits< int64_t >::max()) {
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    bool save = false;
    {
        std::lock_guard lock{state_mu_};
        // The fences a write checks: a committed login waiting to apply, or a login poll replacing the session. A
        // fenced session's J is no longer the client's word: its next session tells every member that login's L as
        // its swap point (craft_client 0.9.1).
        if (!session_current_locked(hdr.term) || logged_out_at_locked(hdr.term) || write_quiesced_locked(hdr.term)) {
            LOGW("swap_point rejected: session {} not current or fenced (term {}, login fence {}, poll fence {})",
                 hdr.term, state_.term, login_fence_term_, fence_term_);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        note_client_contact();
        // Only a joiner waits on it; an ordinary member holds the slots the client sent before its swap already. The
        // client's J is the swap point: a write it sent here may carry a dLSN at or below J, so no write sets it.
        // Every such call waits on a save, a repeat too: one before it may have failed, or not finished, and a member
        // that settled since has its cleared joiner flag to save.
        if (durable_.joiner && durable_.first_target != j + 1) {
            durable_.first_target = j + 1;
            LOGI("joiner: the client swapped it in at J={}: pending until commit_lsn reaches it", j);
        }
        save = durable_.joiner || durable_.first_target == j + 1;
    }
    if (save) {
        if (auto r = co_await persist_state(); !r) co_return r;
    }
    co_return ok();
}

// ─── client-liveness watchdog (S7) ───────────────────────────────────────────

void CraftReplDev::touch_watchdog() {
    if (watchdog_timeout_ns_ == 0) return;
    {
        std::lock_guard lk{state_mu_};
        // No session to watch before the first login or after a logout. A tick after a logout returns early
        // (on_watchdog_tick()), and the next login's traffic touches it again.
        if (state_.term == 0 || logged_out_locked()) return;
    }
    last_contact_ns_.store(std::chrono::steady_clock::now().time_since_epoch().count(), std::memory_order_relaxed);
}

void CraftReplDev::tick_watchdog() {
    if (watchdog_timeout_ns_ == 0) return;
    if (last_contact_ns_.load(std::memory_order_relaxed) == 0)
        return; // no client contact since this device was created
    auto const now_ns = std::chrono::steady_clock::now().time_since_epoch().count();
    {
        std::lock_guard lk{watchdog_tick_mu_};
        if (watchdog_stopped_ || now_ns - last_watchdog_tick_ns_ < static_cast< int64_t >(watchdog_timeout_ns_ / 2))
            return;
        last_watchdog_tick_ns_ = now_ns;
    }
    iomanager.run_on_forget(iomgr::reactor_regex::random_worker, [self = shared_from_this()]() {
        std::lock_guard lk{self->watchdog_tick_mu_};
        if (!self->watchdog_stopped_) self->on_watchdog_tick();
    });
}

void CraftReplDev::stop_watchdog() {
    std::lock_guard lk{watchdog_tick_mu_};
    watchdog_stopped_ = true;
}

// Ticks every watchdog_timeout_ns_/2 and checks staleness against the FULL watchdog_timeout_ns_, so detection lags
// the last contact by at most 1.5x the timeout (plus the sweep's period), not the 2x a same-cadence tick would give.
// If stale and this member leads, detaches watchdog_sync() (GetRSCommitLSN poll, then append()). Every stale tick
// tries again; watchdog_sync() skips once the quorum's max last_append has already been proposed, so a silent client
// costs one RAFT entry.
void CraftReplDev::on_watchdog_tick() {
    auto const now_ns = std::chrono::steady_clock::now().time_since_epoch().count();
    auto const last_ns = last_contact_ns_.load(std::memory_order_relaxed);
    if (now_ns - last_ns < static_cast< int64_t >(watchdog_timeout_ns_)) return; // recent activity -- not stale yet

#ifdef _PRERELEASE
    ++watchdog_fire_count_;
#endif
    // A faulted leader can't run a round (append() refuses), so don't poll the quorum for one.
    if (faulted_.load(std::memory_order_acquire)) return;
    {
        // No round after a logout, because the watchdog watches a client and there is none: settling a detached
        // volume is the leader stand-in's job (check_lease()), which a committed logout authorizes.
        std::lock_guard lk{state_mu_};
        if (logged_out_locked()) return;
    }
    // Only the leader proposes; followers' ticks just detect staleness.
    if (raft_proposer_ == nullptr || !leading_here()) return;
    if (watermark_mu_.locked() || watchdog_round_in_flight_.load(std::memory_order_acquire)) return;
    detail::detach(watchdog_sync());
}

// Client gone quiet: sync to what any responder holds, capped at the client's confirmed prefix
// (client_commit_lsn_). A delayed write can still land after the poll, so the round must not reach
// anything the client hasn't resolved.
async_status CraftReplDev::watchdog_sync() {
    auto self = shared_from_this();
    // One round at a time, poll included: a poll slower than the tick interval must not let later ticks
    // pile up more rounds, each holding `self` and so delaying teardown.
    bool expected = false;
    if (!watchdog_round_in_flight_.compare_exchange_strong(expected, true)) co_return ok();
    struct RoundGuard {
        CraftReplDev* dev;
        ~RoundGuard() { dev->watchdog_round_in_flight_.store(false, std::memory_order_release); }
    } round_guard{this};

    if (peer_fetcher_ == nullptr || raft_proposer_ == nullptr)
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));

    uint64_t term, client_token;
    int64_t target;
    {
        std::lock_guard lk{state_mu_};
        term = state_.term;
        client_token = state_.client_token;
        target = state_.last_append_lsn;
        // The target can't pass client_commit_lsn_, which only moves when the client talks to this leader. If that's
        // already proposed, the poll can't confirm anything new, so skip it rather than poll every idle tick.
        if (client_commit_lsn_ <= last_proposed_sync_lsn_) co_return ok();
    }

    auto polled = co_await peer_fetcher_->poll_quorum_lsns(term, /* is_login = */ false, peer_fetch_timeout_ms_);
    if (!polled) {
        LOGW("watchdog_sync: quorum poll failed: {}", polled.error().message());
        co_return std::unexpected(polled.error());
    }
    // Only distinct voters other than this leader count toward quorum; every other reply still feeds the
    // target (VoterTally).
    VoterTally tally{"watchdog_sync", raft_proposer_->my_id(), raft_proposer_->voters()};
    for (auto const& p : *polled) {
        if (tally.add(p.member) == VoterTally::Reply::drop) continue;
        target = std::max(target, p.reply.lsns.last_append_lsn);
    }
    if (!tally.has_quorum()) {
        LOGW("watchdog_sync: {} distinct voter(s) + self < quorum {} -- not syncing", tally.counted(),
             tally.quorum_size());
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NO_QUORUM));
    }

    {
        std::lock_guard lk{state_mu_};
        target = std::min(target, client_commit_lsn_);
        // Also covers target == -1 (no client commit yet): last_proposed_sync_lsn_ starts at -1
        if (target <= last_proposed_sync_lsn_) co_return ok(); // nothing newly confirmed since the last sync
    }

    if (auto r = co_await append(target, client_token, term); !r) {
        LOGW("watchdog_sync: append({}) failed: {}", target, r.error().message());
        co_return std::unexpected(r.error());
    }
    co_return ok();
}

// ─── detached operation (docs/craft/resync.md 4.10, Case 9) ──────────────────
//
// While craft_lease_timeout_ms is set (5 minutes by default), the leader takes the next step, once a second, for a
// session whose client has gone (check_lease()):
//   - Quiet for the lease (no term-valid write, read, keep_alive, Resolve, login or logout reached this leader): the
//     leader asks the other members when they last heard from the client (lease_logout()). The client's IO doesn't
//     go through the leader -- it writes to every member, reads from any one, and broadcasts its keep_alive -- so one
//     cut off from the leader alone is still working. If a member in the session heard from it within the lease, the
//     session stays, and the leader asks again once that word is a lease old. If no member answers, nothing says the
//     client doesn't still reach one: tried again a lease later. Otherwise it's logged out, with the InternalLogout the
//     client's own logout() would propose, and then stood in for.
//   - Logged out (by its client, or the lease), and quiet for the lease since: stood in for, by a login with no client
//     (k_stand_in_token). It converges every member as a client's login does: the poll fences the members, the
//     resolution fills or verdicts Empty every slot up to the highest any holds, and the Sync and the install commit
//     it. A client that logged out to move gets the lease to log in again first.
//   - The stand-in's session: healed. A member's catch-up gives up after k_catch_up_max_failed_passes and starts again
//     only on a Sync, which no client sends now, so the watermark is proposed again, once a lease, while a member in
//     the session is behind it.
// The stand-in yields to a client's login, which replaces its session as it would any other: a login that finds the
// stand-in running is busy (the client retries), and a stand-in that finds a client's session in place stops
// (run_login()).
// Leader-only: only the leader can propose the logout and run the stand-in's login, and the members' word decides only
// with this leader's own lease expired.
void CraftReplDev::check_lease(std::chrono::steady_clock::time_point now) {
    auto const lease_ms = HB_DYNAMIC_CONFIG(craft_lease_timeout_ms);
    if (lease_ms == 0) return;
    if (raft_proposer_ == nullptr || peer_fetcher_ == nullptr) return;
    // A login decides the session itself; the next tick looks again.
    if (recovering_.load(std::memory_order_acquire) || login_running_.load(std::memory_order_acquire)) return;
    if (!leading_here() || !raft_proposer_->is_ready_for_traffic()) return;
    // At most the longest quiet a member can report (craft_client's wire saturates client_quiet_ms at UINT32_MAX ms,
    // about 49.7 days): under a longer lease a member that hasn't heard from the client for longer would still report
    // less than the lease, and keep the session forever. As good as no lease anyway, and its ticks can't overflow.
    constexpr uint64_t k_max_lease_ms = std::numeric_limits< uint32_t >::max();
    int64_t const lease_ns = std::chrono::duration_cast< std::chrono::steady_clock::duration >(
                                 std::chrono::milliseconds{std::min< uint64_t >(lease_ms, k_max_lease_ms)})
                                 .count();
    int64_t const now_ns = now.time_since_epoch().count();
    DetachedStep step;
    uint64_t term;
    std::shared_ptr< Canceller > cancel;
    {
        std::lock_guard lk{state_mu_};
        if (detached_stopped_ || detached_running_ || now_ns < detached_retry_at_ns_) return;
        term = state_.term;
        // No session yet, or a newer login has committed and not applied here yet: nothing to act on.
        if (term == 0 || term < login_fence_term_) return;
        // Read under state_mu_, with the session's state: a client's logout starts the lease again before its entry
        // commits, so a session found logged out here is found with that start, and stood in for only a lease later.
        bool const quiet = now_ns - lease_start_ns() >= lease_ns;
        if (logged_out_locked()) {
            if (!quiet) return;
            step = DetachedStep::stand_in;
        } else if (state_.client_token == k_stand_in_token) {
            step = DetachedStep::heal;
        } else if (quiet) {
            step = DetachedStep::logout;
        } else {
            return;
        }
        detached_running_ = true;
        cancel = detached_cancel_ = std::make_shared< Canceller >();
    }
    detail::detach([](std::shared_ptr< CraftReplDev > dev, DetachedStep step, uint64_t term, int64_t lease_ns,
                      std::shared_ptr< Canceller > cancel) -> sisl::async::task< void > {
        // An exception counts as a failure, because escaping here would skip the bookkeeping below: detached_running_
        // would stay set, no step would run again, and stop() would wait forever.
        status r = ok();
        try {
            r = co_await dev->run_detached_step(step, term, lease_ns, cancel);
        } catch (std::exception const& e) {
            LOGE("detached: the step for session {} threw: {}", term, e.what());
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        } catch (...) {
            LOGE("detached: the step for session {} threw", term);
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (!r)
            LOGW("detached: the step for session {} failed ({}) -- tried again a lease later", term,
                 r.error().message());
        shared< sisl::async::value_awaitable< bool > > idle;
        {
            std::lock_guard lk{dev->state_mu_};
            dev->detached_running_ = false;
            dev->detached_cancel_.reset();
            // A heal runs once a lease, and a failed step is tried again a lease later, because each polls the members
            // and proposes, and a member that's down makes every try last its whole timeout.
            if (step == DetachedStep::heal || !r)
                dev->detached_retry_at_ns_ = std::chrono::steady_clock::now().time_since_epoch().count() + lease_ns;
            idle = std::exchange(dev->detached_idle_, nullptr);
        }
        if (idle) idle->complete(true); // outside the lock: resumes stop()
    }(shared_from_this(), step, term, lease_ns, std::move(cancel)));
}

async_status CraftReplDev::run_detached_step(DetachedStep step, uint64_t term, int64_t lease_ns,
                                             std::shared_ptr< Canceller > cancel) {
    auto self = shared_from_this(); // detached: holds the device across every co_await
    switch (step) {
    case DetachedStep::heal:
        co_return co_await heal_detached(term);
    case DetachedStep::logout: {
        auto const logged_out = co_await lease_logout(term, lease_ns, *cancel);
        if (!logged_out) co_return std::unexpected(logged_out.error());
        // Nothing logged out by this step: the session stays (its client came back, or still reaches a member), or a
        // login replaced it, or its client's own logout came first -- which started the lease again, so the stand-in
        // waits a lease from it (check_lease()).
        if (!*logged_out) co_return ok();
        // Stood in for at once, because the client has been quiet for the lease already, here and at every member that
        // answered: unless the session isn't logged out after all (a login replaced it), or stop() came meanwhile.
        std::lock_guard lk{state_mu_};
        if (detached_stopped_ || !logged_out_at_locked(term)) co_return ok();
        break;
    }
    case DetachedStep::stand_in:
        break;
    }
    co_return co_await stand_in(term, std::move(cancel));
}

async_result< bool > CraftReplDev::lease_logout(uint64_t term, int64_t lease_ns, Canceller& cancel) {
    // Admitted as a client's logout is (see logout()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    auto const lease_ms =
        std::chrono::duration_cast< std::chrono::milliseconds >(std::chrono::steady_clock::duration{lease_ns}).count();
    // Ask the other members first: the client writes to every member, reads from any one and broadcasts its
    // keep_alive, so one cut off from this leader alone is still working, and logging it out would fail its next op
    // STALE_TERM. Polled before taking watermark_mu_ (as heal_detached()'s), because it only looks, and a member that's
    // down makes it last its whole timeout.
    auto const polled = co_await peer_fetcher_->poll_every_member_lsns(term, peer_fetch_timeout_ms_);
    if (!polled) {
        LOGW("lease: asking the members of session {} about its client failed: {}", term, polled.error().message());
        co_return std::unexpected(polled.error());
    }
    // Only a member in the session can speak for its client: one behind it hasn't taken its ops, and one past it has
    // committed a newer login, which ends the session anyway.
    bool answered = false;
    std::optional< QuorumLsnResponse > freshest; // the member that heard from the client last
    for (auto const& p : *polled) {
        if (p.reply.term > term) co_return false; // replaced: the next tick finds the new session
        if (p.reply.term != term) continue;
        answered = true;
        if (p.reply.client_quiet_ms >= 0 && (!freshest || p.reply.client_quiet_ms < freshest->reply.client_quiet_ms))
            freshest = p;
    }
    if (freshest && freshest->reply.client_quiet_ms < lease_ms) {
        // Kept, and looked at again once this member's word is a lease old: a client that still talks to it renews it
        // by then, and one that has gone quiet everywhere is logged out then.
        auto const quiet_ms = freshest->reply.client_quiet_ms;
        LOGI("lease: nothing from the client of session {} here for {} ms, but member {} heard from it {} ms ago -- "
             "keeping the session",
             term, lease_ms, boost::uuids::to_string(freshest->member), quiet_ms);
        std::lock_guard lk{state_mu_};
        detached_retry_at_ns_ = std::chrono::steady_clock::now().time_since_epoch().count() + lease_ns -
            std::chrono::duration_cast< std::chrono::steady_clock::duration >(std::chrono::milliseconds{quiet_ms})
                .count();
        co_return false;
    }
    // No member in the session answered, in a group that has others: nothing says the client doesn't still reach one.
    // Tried again a lease later, as a failed step is; a peer plane that stays down keeps the session, as with no lease.
    auto const voters = raft_proposer_->voters();
    bool const alone = std::ranges::all_of(voters, [this](auto const& v) { return v == raft_proposer_->my_id(); });
    if (!answered && !alone) {
        LOGW("lease: no member of session {} answered whether it heard from the client -- keeping the session", term);
        co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
    }
    // Under watermark_mu_, as logout() is: a round of the session that holds it commits its Sync first.
    auto lock = co_await watermark_mu_.lock(cancel);
    if (!lock) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled)); // stop()
    // A partition that faulted while this polled or waited does nothing more, as the unfinished-login cleanup: its
    // state may lack a committed entry (append()), and it could neither stand in after the logout (its login refuses)
    // nor take another step, so the other members would stay logged out with nobody to stand in.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGW("lease: the partition faulted -- not logging out session {}", term);
        co_return false;
    }
    // A login that started while this waited decides the session; the next tick looks again.
    if (login_running_.load(std::memory_order_acquire)) co_return false;
    if (!leading_here()) co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    uint64_t client_token;
    {
        std::lock_guard lk{state_mu_};
        // Again, now that no round, login or logout on this member can come between the check and the proposal: the
        // session may have ended or been replaced meanwhile (its client's own logout, say), or its client come back.
        if (!session_current_locked(term) || logged_out_at_locked(term) || state_.client_token == k_stand_in_token)
            co_return false;
        auto const quiet = std::chrono::steady_clock::duration{
            std::chrono::steady_clock::now().time_since_epoch().count() - lease_start_ns()};
        if (quiet.count() < lease_ns) co_return false;
        client_token = state_.client_token;
        LOGW("lease: nothing from the client of session {} for {} ms (craft_lease_timeout_ms), here or at any member "
             "that answered -- logging it out",
             term, std::chrono::duration_cast< std::chrono::milliseconds >(quiet).count());
    }
    // Bounded as the cleanup's proposals are, because with craft_raft_propose_timeout_ms 0 a proposal without quorum
    // would otherwise hold watermark_mu_ forever.
    LoginProposalDeadline const bounded{this};
    if (auto r = co_await propose_logout(*lock, client_token, term); !r) co_return std::unexpected(r.error());
    co_return true;
}

async_status CraftReplDev::stand_in(uint64_t term, std::shared_ptr< Canceller > cancel) {
    auto const r = co_await login_with(k_stand_in_token, std::move(cancel), /*stand_in=*/term);
    if (r && r->term == 0) // redirected: leadership moved before the login started
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    if (r) {
        LOGI("stand-in: session {} installed with no client, dLSN={}", r->term, r->dLSN);
        co_return ok();
    }
    // Nothing left to do if a client's login is running, or the session it was chosen for was replaced: by a client's
    // login (that session stands, and the next tick looks at it, even logged out again), or by this one, installed
    // after all (healed from the next tick).
    if (r.error() == std::errc::device_or_resource_busy) co_return ok();
    {
        std::lock_guard lk{state_mu_};
        if (state_.term != term || !logged_out_locked()) co_return ok();
    }
    co_return std::unexpected(r.error());
}

async_status CraftReplDev::heal_detached(uint64_t term) {
    // Admitted as a round is (append()), because its Sync fills journal slots through the catch-up.
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // Still the stand-in's session (no client's login replaced it), and logged in.
    auto const standing_locked = [this, term] {
        return session_current_locked(term) && !logged_out_at_locked(term) && state_.client_token == k_stand_in_token;
    };
    // The watermark every member is to hold: the last Sync's.
    int64_t target;
    bool self_behind;
    {
        std::lock_guard lk{state_mu_};
        if (!standing_locked()) co_return ok();
        target = applied_sync_lsn_;
        self_behind = state_.commit_lsn < target;
    }
    if (target < 0) co_return ok(); // nothing ever written: nothing to converge
    // Polled before taking watermark_mu_, because it only looks, and a member that's down makes it last its whole
    // timeout (as abort_unfinished_login()'s poll).
    auto const polled = co_await peer_fetcher_->poll_quorum_lsns(term, /*is_login=*/false, peer_fetch_timeout_ms_);
    if (!polled) {
        LOGW("stand-in: polling the members of session {} failed: {}", term, polled.error().message());
        co_return std::unexpected(polled.error());
    }
    // Only members in the session count: one that hasn't committed the stand-in's login starts its catch-up when it
    // applies the login's Sync.
    std::string behind = self_behind ? "this member" : "";
    for (auto const& p : *polled) {
        if (p.reply.term != term || p.reply.lsns.commit_lsn >= target) continue;
        if (!behind.empty()) behind += ", ";
        behind += fmt::format("{} at {}", boost::uuids::to_string(p.member), p.reply.lsns.commit_lsn);
    }
    if (behind.empty()) co_return ok();
    auto round = watermark_mu_.try_lock();
    if (!round) co_return ok(); // a login or a logout holds it, and acts on the session itself
    // A partition that faulted while this polled plans no round, as append() doesn't: its state may lack a committed
    // entry.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGW("stand-in: the partition faulted -- not healing session {}", term);
        co_return ok();
    }
    {
        std::lock_guard lk{state_mu_};
        if (!standing_locked()) co_return ok();
    }
    LOGI("stand-in: session {} has members behind its watermark {} ({}) -- proposing it again, so their catch-up runs "
         "again",
         term, target, behind);
    LoginProposalDeadline const bounded{this}; // as lease_logout()'s
    co_return co_await propose_sync(*round, target, k_stand_in_token, {}, term);
}

void CraftReplDev::maybe_trigger_periodic_sync() {
    if (raft_proposer_ == nullptr || sync_lsn_interval_ <= 0) return;
    if (watermark_mu_.locked()) return;
    if (!leading_here()) return;

    int64_t sync_to;
    uint64_t client_token, term;
    {
        std::lock_guard lk{state_mu_};
        // Cadence: every sync_lsn_interval_ appended LSNs since the last attempt (not the last proposal,
        // which can stall below an unresolved hole and would then retrigger on every write).
        if (state_.last_append_lsn - last_periodic_sync_lsn_ < sync_lsn_interval_) return;
        last_periodic_sync_lsn_ = state_.last_append_lsn;
        // Only what the client has confirmed: nothing at or below its commit_lsn is still in flight, so the
        // round can't vote a write the client may yet count as acknowledged Empty.
        sync_to = std::min(state_.last_append_lsn, client_commit_lsn_);
        if (sync_to <= last_proposed_sync_lsn_) return; // nothing newly confirmed
        client_token = state_.client_token;
        term = state_.term; // the session client_commit_lsn_ belongs to
    }
    // TODO: detach() runs the round inline until its first suspension, so the write() that triggered it acks only
    // after the round's checks, candidate scan and RAFT submission. Hand it to a worker reactor instead (needs a
    // test seam: test_craft_pre_resolution doesn't start iomgr).
    detail::detach(append(sync_to, client_token, term));
}

async_result< craft::resolution_result > CraftReplDev::request_resolution(craft::client_hdr hdr, int64_t upto) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("request_resolution rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (recovering_.load(std::memory_order_acquire)) {
        LOGW("request_resolution rejected: overlay rebuild in progress after restart");
        co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    }
    if (raft_proposer_ == nullptr) co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    // NOT_LEADER before STALE_TERM, as in craft_client's reference: the client broadcasts to every member.
    if (!leading_here()) co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    uint64_t client_token;
    {
        std::lock_guard lk{state_mu_};
        if (!session_current_locked(hdr.term) || logged_out_at_locked(hdr.term)) {
            LOGW("request_resolution rejected: stale, fenced or logged-out term want={} got={}", state_.term, hdr.term);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        note_client_contact(); // the lease (check_lease())
        client_token = state_.client_token;
    }
    if (upto < 0) co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));

    // hdr.term, not a fresh read: if InternalLogin applies before append() checks, this old-session request
    // must fail STALE_TERM rather than run inside the new session. Waits its turn behind a running round: failing
    // would leave the client's failed slot unresolved until its next failed write.
    co_return co_await append(upto, client_token, hdr.term, /*wait_turn=*/true);
}

// ─── append: propose SyncRSCommitLSN (S5 / SDSTOR-22908) ─────────────────────

async_result< craft::resolution_result > CraftReplDev::append(int64_t sync_to, uint64_t client_token, uint64_t term,
                                                              bool wait_turn) {
    // Checked on entry, and again by a Resolve once it has waited for watermark_mu_: the round it waited out may have
    // changed any of these.
    auto const refused = [this, sync_to, term]() -> std::optional< std::error_condition > {
        // Covers every trigger: a faulted leader's state is missing a committed entry, so it can't plan a round.
        if (faulted_.load(std::memory_order_acquire)) {
            LOGE("append rejected: partition permanently faulted sync_to={}", sync_to);
            return make_error_condition(volume_error::INTERNAL_ERROR);
        }
        if (raft_proposer_ == nullptr) return std::make_error_condition(std::errc::not_supported);
        if (!leading_here()) return craft::make_error_condition(craft::craft_error::NOT_LEADER);
        if (sync_to < 0) return std::make_error_condition(std::errc::invalid_argument);
        // Checked, not adopted: a caller's session that InternalLogin has since replaced must not run here.
        // pre_resolve_slots() and propose_sync() re-verify it after every await.
        std::lock_guard lk{state_mu_};
        if (!session_current_locked(term)) {
            LOGW("append: term moved past the caller's ({} -> {}) -- abandoning sync_to={}", term, state_.term,
                 sync_to);
            return craft::make_error_condition(craft::craft_error::STALE_TERM);
        }
        // A logout ends the session too. Checked here, not in session_current_locked(), which a replacing login still
        // relies on for the session it replaces. After the wait it matters: a Resolve that passed
        // request_resolution()'s check can queue behind a logout's proposal, and must not then propose a Sync for the
        // ended session.
        if (logged_out_at_locked(term)) {
            LOGW("append: session {} logged out -- abandoning sync_to={}", term, sync_to);
            return craft::make_error_condition(craft::craft_error::STALE_TERM);
        }
        return std::nullopt;
    };
    // Admitted as a client op is, for the whole round (the periodic and watchdog rounds are detached): its fills
    // journal slots, and the install barrier's drain waits for it. One that landed behind the barrier would be live
    // over a slot the barrier didn't void, and the install would free its blocks under a record a restart reads.
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    if (auto const e = refused()) co_return std::unexpected(*e);

    // Triggers detach this; keep the device alive across the awaits below.
    auto self = shared_from_this();

    std::optional< AsyncMutex::Lock > round;
    if (wait_turn) {
        round = co_await watermark_mu_.lock();
        if (auto const e = refused()) co_return std::unexpected(*e);
    } else {
        round = watermark_mu_.try_lock();
        if (!round) {
            LOGD("append: another round or a login holds the watermark -- skipping sync_to={}", sync_to);
            co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
        }
    }

    auto pre = co_await pre_resolve_slots(sync_to, term);
    if (!pre) co_return std::unexpected(pre.error());

    // Never propose past an unresolved slot.
    int64_t target = sync_to;
    if (!pre->unresolved.empty())
        target = std::min(target, *std::min_element(pre->unresolved.begin(), pre->unresolved.end()) - 1);
    std::vector< int64_t > verdicts;
    for (int64_t lsn : pre->empty_slots)
        if (lsn <= target) verdicts.push_back(lsn);

    // Already covered by a committed entry, nothing new to say -- skip the RAFT round.
    bool skip;
    {
        std::lock_guard lk{state_mu_};
        skip = target <= last_proposed_sync_lsn_ && verdicts.empty();
    }

    if (!skip) {
        if (auto r = co_await propose_sync(*round, target, client_token, verdicts, term); !r)
            co_return std::unexpected(r.error());
    }

    // Every Empty verdict <= target, earlier rounds' included, so a client that lost a reply still learns them.
    craft::resolution_result result{.resolved_upto = target, .empty_slots = {}};
    {
        std::lock_guard lk{state_mu_};
        // If InternalLogin replaced the caller's session during the awaits above, the reply is gone (the entry
        // committed regardless, and propose_sync() moved the watermark).
        if (!session_current_locked(term)) {
            LOGW("append: term moved past the caller's ({} -> {}) after resolving to {}", term, state_.term, target);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        result.empty_slots.assign(empty_lsns_.begin(), empty_lsns_.upper_bound(target));
    }
    result.empty_slots.insert(result.empty_slots.end(), verdicts.begin(), verdicts.end());
    std::sort(result.empty_slots.begin(), result.empty_slots.end());
    result.empty_slots.erase(std::unique(result.empty_slots.begin(), result.empty_slots.end()),
                             result.empty_slots.end());
    LOGD("append: SyncRSCommitLSN resolved_upto={} (asked {}) verdicts={}", target, sync_to, verdicts.size());
    co_return result;
}

async_status CraftReplDev::propose_exposure(CraftEntryType type, std::vector< uint8_t > key) {
    if (!raft_proposer_) co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = type;
    co_return co_await raft_proposer_->propose(sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                               sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
}

async_status CraftReplDev::propose_sync(AsyncMutex::Lock const& lock, int64_t rs_commit_lsn, uint64_t client_token,
                                        std::vector< int64_t > const& empty_slots, uint64_t term, uint64_t login_term) {
    std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(empty_slots.size(), login_term != 0));
    serialize_sync_rs_commit_lsn(key.data(), rs_commit_lsn, client_token, term, empty_slots, login_term);

    if (auto r = co_await propose_entry(lock, CraftEntryType::SyncRSCommitLSN, key, term); !r) {
        log_unapplied_proposal(fmt::format("SyncRSCommitLSN({})", rs_commit_lsn), r.error());
        co_return std::unexpected(r.error());
    }
    // The entry committed whichever session is current now, so the watermark moves either way.
    std::lock_guard lk{state_mu_};
    last_proposed_sync_lsn_ = std::max(last_proposed_sync_lsn_, rs_commit_lsn);
    co_return ok();
}

async_status CraftReplDev::propose_entry([[maybe_unused]] AsyncMutex::Lock const& lock, CraftEntryType type,
                                         std::vector< uint8_t >& key, uint64_t term, bool forward) {
    DEBUG_ASSERT(watermark_mu_.holds(lock), "proposing without holding watermark_mu_");
    // The caller awaited (pre-resolution at least): re-check right before proposing. Advisory: if leadership moves
    // before the append, propose() forwards the entry to the new leader.
    // A login's own LoginAborted is proposed from a follower too, because a login that lost leadership must still end
    // its own fence (nobody else may know of it); propose() forwards it to the leader. Nothing else is, because a
    // former leader's view (a cleanup's poll, say) may be of a fence the new leader's login has just raised.
    if (!forward && !leading_here())
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    {
        std::lock_guard lk{state_mu_};
        if (!session_current_locked(term))
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
    }

    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = type;
    // A login's proposals end with its deadline, even with craft_raft_propose_timeout_ms 0 (see run_login()). Safe to
    // read here, because only watermark_mu_'s holder proposes, and the login holds it while the deadline is set.
    co_return co_await raft_proposer_->propose(sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                               sisl::blob{key.data(), static_cast< uint32_t >(key.size())},
                                               login_proposal_deadline_);
}

// ─── fetch_data (S6) ──────────────────────────────────────────────────────────
//
// Four-way response per requested LSN (in request order; omitted slots absent):
//   is_empty=true  : slot positively verdicted Empty by a prior SyncRSCommitLSN (S5); Empty beats data
//   present+data   : slot in journal, all_zeros=false; data payload present
//   present+zero   : slot in journal, all_zeros=true; no data payload (WRITE_ZEROES / range-unmap)
//   omitted        : slot not locally held — in missing_lsns_ or above last_append_lsn
//
// The Empty verdict is leader-only (S5 pre-resolution); this responder only reports state.
// empty_lsns_ is checked first: a slot in both empty_lsns_ and the journal returns is_empty=true
// (Empty beats data, the reconciliation invariant from S5).
//
// The state_mu_ lock is held only for the up-front classification pass below, dropped before any
// co_await read_slot() call to avoid holding a mutex across a suspension point. The snapshot can go
// stale before the reads: a login committing meanwhile may drop a slot classified present, and free
// its blocks once it applies. The requester then gets an old-session slot that login dropped, as it
// does from a member that hasn't committed the login yet. Each slot carries its journal term, so the
// requester rejects one a login it committed dropped (dropped_by_login_locked()).
//
// A read_slot() I/O error aborts the batch immediately (fail-fast); the partial result is discarded. So does a slot
// the journal reclaim has dropped (see the classification below).

async_result< std::vector< JournalSlot > > CraftReplDev::fetch_data(std::vector< int64_t > lsns) {
    // A snapshot install drains every op in progress and admits none until it completes (see
    // begin_snapshot_install()).
    auto const admission = admit_op();
    if (!admission) co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
    // A faulted partition's slots no longer match the replica set's, so they can't be evidence for anyone's
    // resolution. Failing makes it a non-responder, which only makes other members' rounds more cautious.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("fetch_data rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    enum class SlotKind { Empty, Present, Absent };

    std::vector< SlotKind > kinds;
    kinds.reserve(lsns.size());
    {
        std::lock_guard lk{state_mu_};
        // A joiner's lack of a slot above its commit_lsn is no evidence: asked for one it lacks, it answers as a member
        // behind an install barrier does, as a non-responder. What it holds there (the client's writes since its swap
        // point, the Empty verdicts of committed Syncs) is evidence as anyone's, and may be the only copy left: a
        // leader that can't fetch it can't publish the Sync this joiner needs to catch up. At or below its commit_lsn
        // it holds each slot or its Empty verdict, as every member does (none is missing there). Until the client's
        // swap point clears the joiner flag, settled with no client included: one that missed a login since can't
        // tell that client's writes went around it.
        pending_joiner_locked(); // clears the flag once it reached the swap point
        bool const joiner = durable_.joiner != 0;
        auto const commit_lsn = state_.commit_lsn;
        for (int64_t lsn : lsns) {
            if (lsn >= 0 && lsn <= std::max(reclaimed_upto_, reclaim_target_)) {
                // Held here, and reclaimed from the journal since (or by the reclaim running): the batch fails.
                // Omitting the slot would read as "not held here", which a leader can count toward verdicting a
                // committed slot Empty. Checked before the Empty verdicts, so any answer for a slot shows the journal
                // floor is below it, as a RetainFrom validation needs (sources_hold_above()); nothing else fetches at
                // or below the floor, since it is at most every member's commit_lsn. A reclaim's target counts, because
                // the pin a validation follows doesn't stop a reclaim already running.
                LOGW("fetch_data rejected: lsn={} is reclaimed (journal reclaimed up to {}, reclaiming to {})", lsn,
                     reclaimed_upto_, reclaim_target_);
                co_return std::unexpected(std::make_error_condition(std::errc::result_out_of_range));
            } else if (empty_lsns_.contains(lsn)) {
                kinds.push_back(SlotKind::Empty);
            } else if (lsn >= 0 && lsn <= state_.last_append_lsn && !missing_lsns_.contains(lsn)) {
                kinds.push_back(SlotKind::Present);
            } else if (joiner && lsn > commit_lsn) {
                LOGD("fetch_data rejected: a joiner not yet at the client's swap point lacks lsn={}, above its "
                     "commit_lsn {}",
                     lsn, commit_lsn);
                co_return std::unexpected(make_error_condition(volume_error::OFFLINE));
            } else {
                kinds.push_back(SlotKind::Absent);
            }
        }
    }

    std::vector< JournalSlot > result;
    result.reserve(lsns.size());

    for (size_t i = 0; i < lsns.size(); ++i) {
        const int64_t lsn = lsns[i];
        switch (kinds[i]) {
        case SlotKind::Empty:
            result.push_back(JournalSlot{.lsn = lsn, .is_empty = true});
            break;
        case SlotKind::Present: {
            auto slot_r = co_await journal_->read_slot(lsn);
            if (!slot_r) co_return std::unexpected(slot_r.error());
            slot_r->lsn = lsn;
            co_await fill_payload(*slot_r);
            result.push_back(std::move(*slot_r));
            break;
        }
        case SlotKind::Absent:
            break; // omit from result (not-present-here)
        }
    }

    co_return result;
}

bool CraftReplDev::payload_servable_locked(int64_t lsn, uint64_t term) const {
    // Without a store, or with a journal that can't reclaim, superseded blocks go at once or at the durable frontier
    // (release_superseded(), release_held_blocks()): a record's block may belong to another slot by now.
    if (!state_store_ || reclaim_unsupported_) return false;
    auto const hold_from = durable_.hold_superseded_from;
    if (hold_from == CraftDurableState::k_hold_unknown || lsn <= hold_from) return false;
    if (lsn <= std::max(reclaimed_upto_, reclaim_target_) || lsn > state_.last_append_lsn) return false;
    if (empty_lsns_.contains(lsn) || missing_lsns_.contains(lsn)) return false;
    return !dropped_by_login_locked(lsn, term) && !voided_by_install_locked(lsn);
}

// The bytes come through the slot's own record: while it is servable, its blocks are its own (a superseded one is held
// until the reclaim passes the slot that replaced it, an Empty or dropped slot's go only after its verdict or drop).
// The check after the read is what makes that hold for the read: every free of a slot's blocks follows the change that
// makes it unservable, under state_mu_, so a slot still servable after the read was read whole before any free. The
// requester checks the bytes against the slot's checksums as well (install_fetched_slot()).
sisl::async::task< void > CraftReplDev::fill_payload(JournalSlot& slot) {
    if (slot.is_empty || slot.all_zeros || slot.len_bytes == 0) co_return;
    {
        std::lock_guard lk{state_mu_};
        if (!payload_servable_locked(slot.lsn, slot.term)) co_return;
    }
    auto const len = static_cast< uint32_t >(slot.len_bytes);
    // HomeStore reads into an aligned buffer only.
    sisl::io_blob_safe aligned{len, 512};
    sisl::sg_list sg{.size = len, .iovs = {iovec{aligned.bytes(), len}}};
    if (auto r = co_await journal_->read_data(slot.blkid, sg); !r) {
        LOGW("fetch: reading the bytes of lsn={} failed: {} -- served without them", slot.lsn, r.error().message());
        co_return;
    }
    {
        std::lock_guard lk{state_mu_};
        if (!payload_servable_locked(slot.lsn, slot.term)) {
            LOGD("fetch: lsn={} stopped being servable during its read -- served without its bytes", slot.lsn);
            co_return;
        }
    }
    auto bytes = std::make_shared< std::vector< uint8_t > >(aligned.cbytes(), aligned.cbytes() + len);
    slot.data = sisl::sg_list{.size = len, .iovs = {iovec{bytes->data(), len}}};
    slot.owned_data = std::move(bytes);
}

// After a restart deferred_frees_ and journal_blocks_ are empty; rebuild_overlay() refilled journal_blocks_ above
// commit_lsn. This reads the records in (floor, commit_lsn]: their blocks go into journal_blocks_, so an index write
// superseding one knows its owner, and a block one names that the restored index no longer maps was superseded before
// the restart and is still allocated (a block is freed only once its record is under the persisted floor). Each such
// block is held again, owned by its record, and freed with that record's reclaim: no replay can supersede it again,
// as nothing maps it and its owner isn't applied again. The slots above commit_lsn are applied again from the journal,
// which supersedes their blocks anew (keep_replay_owned()). Records at or below hold_superseded_from are skipped: older
// code may have freed their blocks already, and freeing them again is worse than leaking them.
#ifdef _PRERELEASE
async_status CraftReplDev::hold_superseded_blocks_with(read_index_fn_t read_fn) {
    co_return co_await hold_superseded_blocks(&read_fn);
}
#endif

async_status CraftReplDev::hold_superseded_blocks(read_index_fn_t const* read_fn) {
    if (!state_store_) co_return ok();
    // Not behind an install barrier: the index is partly replaced, and the install may have freed blocks records below
    // the frontier still name (release_snapshot_frees()). Its completion drops the journal up to its commit, records
    // and all, so nothing is left for this to hold; a block it would have held leaks rather than being freed twice.
    if (installing_.load()) co_return ok();
    bool const compare = read_fn || indx_tbl_;
    int64_t lo, hi, replacing;
    {
        std::lock_guard lk{state_mu_};
        if (durable_.hold_superseded_from == CraftDurableState::k_hold_unknown) co_return ok();
        lo = std::max({reclaimed_upto_, durable_.hold_superseded_from, int64_t{-1}}) + 1;
        hi = state_.commit_lsn;
        // An index write can't supersede such a block again: nothing maps it, and its owner, at or below the frontier,
        // isn't applied again. So only its record holds it, not the slot that replaced it, which may be any up to the
        // tail; bounded by the frontier, it goes with that record's reclaim. Bounded by the tail instead, it would
        // outlive the record until the frontier passed the tail, and a second restart before that would lose it.
        replacing = state_.commit_lsn;
    }
    size_t held = 0;
    for (int64_t lsn = lo; lsn <= hi; ++lsn) {
        {
            std::lock_guard lk{state_mu_};
            if (empty_lsns_.contains(lsn) || voided_by_install_locked(lsn)) continue;
        }
        co_await detail::unwind_if_deep(); // see rebuild_overlay()
        auto slot = co_await journal_->read_slot(lsn);
        if (!slot) {
            auto const e = slot.error();
            if (e == std::errc::result_out_of_range || e == std::errc::no_such_file_or_directory) continue;
            co_return std::unexpected(e);
        }
        if (slot->all_zeros || slot->len_bytes == 0) continue;
        {
            std::lock_guard lk{state_mu_};
            if (dropped_by_login_locked(lsn, slot->term)) continue; // its blocks went with the login
            note_journal_blocks_locked(lsn, slot->blkid);
        }
        if (!compare) continue;
        auto const nlbas = static_cast< lba_t >(slot->len_bytes / lba_size_);
        auto const start = static_cast< lba_t >(slot->lba_off_bytes / lba_size_);
        index_kv_list_t kvs;
        auto const r = read_fn ? (*read_fn)(start, start + nlbas - 1, kvs)
                               : indx_tbl_->read_from_index(start, start + nlbas - 1, kvs);
        if (!r) co_return std::unexpected(r.error());
        std::unordered_map< lba_t, homestore::blk_id > mapped;
        for (auto const& [key, value] : kvs)
            mapped.emplace(key.lba(), value.blkid());
        // The slot's blocks in LBA order, one per LBA.
        std::vector< homestore::blk_id > superseded;
        lba_t lba = start;
        auto pieces = slot->blkid.iterate();
        while (auto piece = pieces.next()) {
            for (homestore::blk_count_t i = 0; i < piece->blk_count(); ++i, ++lba) {
                homestore::blk_id const b{piece->blk_num() + i, 1, piece->chunk_num()};
                auto it = mapped.find(lba);
                if (it == mapped.end() || it->second.chunk_num() != b.chunk_num() ||
                    it->second.blk_num() != b.blk_num())
                    superseded.push_back(b);
            }
        }
        if (superseded.empty()) continue;
        held += superseded.size();
        std::lock_guard lk{state_mu_};
        for (auto const& b : superseded)
            hold_block_locked(replacing, lsn, b, /*listed=*/false);
    }
    if (held > 0) LOGI("restart: {} superseded blocks of slots in [{}, {}] held again", held, lo, hi);
    co_return ok();
}

// ─── ranged, size-bounded fetch (docs/craft/resync.md §4.3, §4.7) ────────────

async_result< FetchRangeResult > CraftPeerFetcher::fetch_range(std::vector< LsnRange > ranges, uint64_t /*max_bytes*/,
                                                               uint32_t timeout_ms) {
    std::vector< int64_t > lsns;
    for (auto [lo, hi] : ranges)
        for (int64_t l = lo; l <= hi; ++l)
            lsns.push_back(l);
    auto r = co_await fetch_data(lsns, timeout_ms);
    if (!r) co_return std::unexpected(r.error());
    std::sort(r->begin(), r->end(), [](JournalSlot const& a, JournalSlot const& b) { return a.lsn < b.lsn; });
    co_return FetchRangeResult{.slots = std::move(*r), .next = -1, .reclaimed_below = -1};
}

async_result< FetchRangeResult > CraftReplDev::fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                           size_t max_slots) {
    auto r = co_await scan_range(std::move(ranges), max_bytes, std::max< size_t >(max_slots, 1));
    // A partition that faulted during the scan serves nothing, the prefix read before the fault included: as
    // fetch_data() refuses a faulted partition's slots, its journal and state are no longer evidence.
    if (r && faulted_.load(std::memory_order_acquire)) {
        LOGE("fetch_range: the partition faulted during the scan -- failing the response");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    co_return r;
}

async_result< FetchRangeResult > CraftReplDev::scan_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                          size_t max_slots) {
    if (faulted_.load(std::memory_order_acquire)) { // as fetch_data()
        LOGE("fetch_range rejected: partition permanently faulted");
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    // A peer's request: scanned slot by slot below, so it must be safe to walk (see scannable()).
    if (!scannable(ranges)) {
        LOGW("fetch_range rejected: ranges out of order, overlapping, or with an unsafe endpoint");
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    FetchRangeResult out;
    uint64_t bytes = 0;
    int64_t scanned = 0;
    // The journal's reclaim point, if it covers lsn: then reported, and the rest of the request served past it.
    // Reported capped at one past the request's last dLSN, because a requester rejects a floor above its request (it
    // would set aside slots it never asked about); a later request past this one learns the rest.
    int64_t const floor_cap = ranges.empty() ? -1 : ranges.back().second + 1;
    auto const reclaimed_over = [this, &out, floor_cap](int64_t lsn) -> std::optional< int64_t > {
        std::lock_guard lk{state_mu_};
        if (lsn < 0 || lsn > reclaimed_upto_) return std::nullopt;
        out.reclaimed_below = std::max(out.reclaimed_below, std::min(reclaimed_upto_ + 1, floor_cap));
        return reclaimed_upto_;
    };
    for (size_t ri = 0; ri < ranges.size(); ++ri) {
        auto [lo, hi] = ranges[ri];
        for (int64_t lsn = lo; lsn <= hi; ++lsn) {
            // A full reply ends before the next dLSN, so the requester continues from there.
            if (scanned >= k_fetch_range_max_scan || out.slots.size() >= max_slots) {
                out.next = lsn;
                co_return out;
            }
            ++scanned;
            // Below the floor nothing is served, Empty verdicts included: the requester leaves that whole part to a
            // baseline, so it needs no slot by slot answer there.
            if (auto const upto = reclaimed_over(lsn)) {
                lsn = std::min(hi, *upto); // skip the rest of the reclaimed part of this range
                continue;
            }
            // One slot at a time through fetch_data (same Empty / present / absent rules), so the budget is checked
            // after every slot and at most one payload past it is read: a batched read would load and drop the surplus.
            auto r = co_await fetch_data({lsn});
            if (!r) {
                // Reclaimed since the check above. Skipped only once the published reclaim point covers it: the
                // reclaim truncates the journal before it publishes the new point, and skipping to an older one would
                // rewind the scan and serve slots twice. Until then the caller gets the error and asks again.
                if (r.error() == std::errc::result_out_of_range) {
                    if (auto const upto = reclaimed_over(lsn)) {
                        lsn = std::min(hi, *upto);
                        continue;
                    }
                }
                // Any other read error (EIO, say) ends the response at this slot, keeping what was served, because
                // failing it would discard that prefix and a retry would read it again only to fail at the same slot:
                // the requester could never get past it. Only with nothing served yet does the request fail.
                if (!out.slots.empty() || out.reclaimed_below >= 0) {
                    LOGW("fetch_range: reading lsn={} failed: {} -- ending the response there", lsn,
                         r.error().message());
                    out.next = lsn;
                    co_return out;
                }
                co_return std::unexpected(r.error());
            }
            if (r->empty()) continue; // absent here
            auto& slot = r->front();
            // Always return at least one slot; past that, stop before exceeding max_bytes.
            uint64_t const sz = (slot.is_empty || slot.all_zeros) ? 0 : slot.len_bytes;
            if (!out.slots.empty() && bytes + sz > max_bytes) {
                out.next = lsn;
                co_return out;
            }
            bytes += sz;
            out.slots.push_back(std::move(slot));
            if (bytes >= max_bytes) {
                // Budget reached: everything after this slot is the continuation.
                if (lsn < hi) {
                    out.next = lsn + 1;
                    co_return out;
                }
                if (ri + 1 < ranges.size()) {
                    out.next = ranges[ri + 1].first;
                    co_return out;
                }
            }
        }
    }
    co_return out; // next = -1: everything requested was covered
}

// ─── overlay rebuild on restart (S3) ─────────────────────────────────────────
//
// A fresh CraftReplDev's overlay_ starts empty -- nothing else repopulates the appended-but-not-
// yet-committed entries after a restart. It also commits each live slot's blocks to the allocator again
// (CraftJournalBackend::commit_data()). A record a committed login dropped isn't live: the login's truncation is
// logical, so the record stays in the log, but its blocks were freed and may belong to someone else by now. It reads as
// missing, as before the restart, until a write or catch-up replaces it. Walks (commit_lsn, last_append_lsn], skipping
// missing/ Empty-verdicted lsns (nothing to read for those), and adds each slot's version of its LBAs to the overlay
// through populate_overlay(), as write()'s post-flight update does. Missing lsns are skipped, not a stop
// condition (unlike commit_impl(), which must stall at the first gap since it advances a CONTIGUOUS prefix): a hole
// only means that ONE lsn's entry isn't locally present; later lsns in the same range can still hold real,
// out-of-order-appended entries that must not be skipped too.

async_result< int64_t > CraftReplDev::rebuild_overlay() {
    int64_t commit_lsn, last_append_lsn, replay_upto;
    int64_t live = -1;
    {
        std::lock_guard lk{state_mu_};
        commit_lsn = state_.commit_lsn;
        last_append_lsn = state_.last_append_lsn;
        replay_upto = replay_upto_;
    }

    for (int64_t lsn = commit_lsn + 1; lsn <= last_append_lsn; ++lsn) {
        bool is_missing, is_empty;
        {
            std::lock_guard lk{state_mu_};
            is_missing = missing_lsns_.contains(lsn);
            is_empty = empty_lsns_.contains(lsn);
        }
        if (is_missing || is_empty) continue;

        // read_slot() completes inline: without this the walk nests one resume per slot, and a restart with a few
        // thousand uncommitted slots overflowed the reactor's stack (block_hammer BH-018).
        co_await detail::unwind_if_deep();
        auto slot_r = co_await journal_->read_slot(lsn);
        if (!slot_r) {
            // Never journalled here (the restored range reaches up to the Sync watermark): missing, catch-up fills it.
            // Any other read error is a fault.
            auto const e = slot_r.error();
            if (e != std::errc::result_out_of_range && e != std::errc::no_such_file_or_directory)
                co_return std::unexpected(e);
            std::lock_guard lk{state_mu_};
            missing_lsns_.insert(lsn);
            continue;
        }
        bool dropped;
        {
            std::lock_guard lk{state_mu_};
            dropped = dropped_by_login_locked(lsn, slot_r->term) || voided_by_install_locked(lsn);
            if (dropped) missing_lsns_.insert(lsn);
        }
        if (dropped) continue;
        live = lsn;
        if (lsn <= replay_upto && !slot_r->all_zeros) {
            // Applied again later, it must tell its own block, or a newer one's, from one it supersedes.
            std::lock_guard lk{state_mu_};
            auto pieces = slot_r->blkid.iterate();
            while (auto piece = pieces.next())
                replay_blocks_[{piece->chunk_num(), piece->blk_num()}] = {piece->blk_count(), lsn};
        }
        // A live slot's blocks: the allocator's record of them may not have been persisted before the restart, and
        // nothing holds them in memory after it. Committed again before anything here can allocate.
        if (!slot_r->all_zeros) {
            if (auto r = journal_->commit_data(slot_r->blkid, /* recovering = */ true); !r)
                co_return std::unexpected(r.error());
            // Applied again later, its index writes supersede blocks whose owners journal_blocks_ must know. A record
            // journalled before holding started isn't one (its blocks may have been freed and handed out since).
            std::lock_guard lk{state_mu_};
            auto const hold_from = durable_.hold_superseded_from;
            if (hold_from != CraftDurableState::k_hold_unknown && lsn > hold_from)
                note_journal_blocks_locked(lsn, slot_r->blkid);
        }
        // A malformed record is skipped, not fatal: the replayed journal isn't being mutated.
        populate_overlay_from_slot(lsn, *slot_r, slot_r->blkid);
    }

    co_return live;
}

// ─── RAFT listener ────────────────────────────────────────────────────────────

// Validates the entry and queues it for the apply queue, which applies it in log order and then completes this
// member's own proposal. An entry that doesn't parse fails the proposal here and never enters the queue.
void CraftReplDev::CraftRaftListener::on_commit(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                                                std::vector< homestore::multi_blk_id > const& /* blkids */,
                                                cintrusive< homestore::repl_req_ctx >& ctx) {
    owner_->last_commit_call_lsn_.store(lsn);
    owner_->commit_calls_begun_.fetch_add(1);
    commit_entry(lsn, header, key, ctx);
    owner_->commit_calls_ended_.fetch_add(1);
}

void CraftReplDev::CraftRaftListener::commit_entry(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                                                   cintrusive< homestore::repl_req_ctx >& ctx) {
    auto const invalid = [&ctx] {
        complete_proposal(ctx, std::unexpected(make_error_condition(volume_error::INVALID_ENTRY)));
    };
    auto const type = craft_entry_type(header);
    if (!type) {
        LOGE("on_commit lsn={} header malformed ({} bytes)", lsn, header.size());
        return invalid();
    }
    PendingApply entry{.lsn = lsn, .type = *type, .ctx = ctx};
    std::vector< int64_t > empty_slots;

    switch (entry.type) {
    case CraftEntryType::SyncRSCommitLSN: {
        auto sync = parse_sync_rs_commit_lsn(key);
        if (!sync) {
            LOGE("on_commit lsn={} SyncRSCommitLSN key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        entry.rs_commit_lsn = sync->rs_commit_lsn;
        entry.client_token = sync->client_token;
        entry.term = sync->term;
        entry.login_term = sync->login_term;
        empty_slots = std::move(sync->empty_slots);
        break;
    }
    case CraftEntryType::InternalLogin: {
        auto const login = parse_internal_login(key);
        if (!login) {
            LOGE("on_commit lsn={} InternalLogin key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        entry.client_token = login->client_token;
        entry.term = login->term;
        entry.rs_commit_lsn = login->rs_commit_lsn;
        break;
    }
    case CraftEntryType::LoginAborted: {
        auto const aborted = parse_login_aborted(key);
        if (!aborted) {
            LOGE("on_commit lsn={} LoginAborted key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        entry.client_token = aborted->client_token;
        entry.term = aborted->term;
        break;
    }
    case CraftEntryType::InternalLogout: {
        auto const logout = parse_internal_logout(key);
        if (!logout) {
            LOGE("on_commit lsn={} InternalLogout key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        entry.client_token = logout->client_token;
        entry.term = logout->term;
        break;
    }
    case CraftEntryType::RetainFrom: {
        // Pinned at pre-commit already (CraftGroupListener::on_pre_commit); again here for a member that had no device
        // then. Nothing to apply in order.
        auto const r = parse_retain_from(key);
        if (!r) {
            LOGE("on_commit lsn={} RetainFrom key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->pin_retain(r->raft_idx, r->digest, r->w, lsn);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::ReleaseRetain: {
        auto const r = parse_release_retain(key);
        if (!r) {
            LOGE("on_commit lsn={} ReleaseRetain key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->release_retain(r->raft_idx, r->digest, lsn);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::RetainOwner: {
        // Pinned at pre-commit already (CraftGroupListener::on_pre_commit); again here for a member that had no device
        // then.
        auto const r = parse_retain_owner(key);
        if (!r) {
            LOGE("on_commit lsn={} RetainOwner key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->commit_owner_pin(r->owner, r->w, lsn);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::ReleaseOwner: {
        auto const r = parse_release_owner(key);
        if (!r) {
            LOGE("on_commit lsn={} ReleaseOwner key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->release_owner(r->owner, r->entry, lsn);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::CompactThrough: {
        auto const r = parse_compact_through(key);
        if (!r) {
            LOGE("on_commit lsn={} CompactThrough key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->begin_retention_round(lsn, *r);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::LogCompacted: {
        auto const r = parse_log_compacted(key);
        if (!r) {
            LOGE("on_commit lsn={} LogCompacted key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->note_log_compacted(*r);
        complete_proposal(ctx, ok());
        return;
    }
    case CraftEntryType::RetentionCut: {
        auto const r = parse_retention_cut(key);
        if (!r) {
            LOGE("on_commit lsn={} RetentionCut key malformed ({} bytes)", lsn, key.size());
            return invalid();
        }
        owner_->apply_retention_cut(r->round, r->cut);
        complete_proposal(ctx, ok());
        return;
    }
    default:
        LOGE("on_commit lsn={} unrecognized CraftEntryType={}", lsn, static_cast< uint8_t >(entry.type));
        return invalid();
    }
    owner_->enqueue_apply(std::move(entry), empty_slots);
}

// ─── RAFT-term fence (resync.md 4.7) ──────────────────────────────────────────

void CraftReplDev::note_raft_term(uint64_t term) {
    if (term <= raft_term_.load(std::memory_order_acquire)) return;
    std::lock_guard lk{state_mu_};
    if (term <= durable_.raft_term) return;
    // In the image from now on; the next persist writes it. A restart before that replays the entry, which reports it
    // again.
    durable_.raft_term = term;
    raft_term_.store(term, std::memory_order_release);
}

// Every leader-only operation checks leadership here before it first suspends, so the term it starts at is recorded
// then, not only once it builds its first request: a fresh leader deposed while its login persists its fence would
// otherwise send that login's first poll with 0.
//
// The term is read before the leadership checks, and not again after: a leader can step down, and a successor's
// entry commit here, between them. Read after, the successor's term would be taken for this leader's, and a request it
// still sends would pass the fence of every member at that term. Read before, it is at most the term this member held
// while it led: a leader learns of a later term only by stepping down.
bool CraftReplDev::leading_here() const { return leading_at(raft_term()); }

bool CraftReplDev::leading_at(uint64_t term) const {
    if (!raft_proposer_->is_leader()) return false;
    if (raft_proposer_->is_ready_for_traffic()) {
        auto led = led_raft_term_.load(std::memory_order_acquire);
        while (led < term && !led_raft_term_.compare_exchange_weak(led, term, std::memory_order_acq_rel)) {}
    }
    return true;
}

uint64_t CraftReplDev::peer_request_raft_term(bool leader_op) const {
    auto const mine = raft_term(); // before the checks (leading_here())
    if (raft_proposer_ && raft_proposer_->is_leader() && raft_proposer_->is_ready_for_traffic()) {
        auto led = led_raft_term_.load(std::memory_order_acquire);
        while (led < mine && !led_raft_term_.compare_exchange_weak(led, mine, std::memory_order_acq_rel)) {}
        return mine;
    }
    // Deposed: a leader-only operation is still that leader's, as far as a responder can tell.
    return leader_op ? led_raft_term_.load(std::memory_order_acquire) : 0;
}

std::optional< std::error_condition > CraftReplDev::refuse_raft_term(uint64_t requester_term) const {
    auto const mine = raft_term();
    if (requester_term == 0 || requester_term >= mine) return std::nullopt;
    LOGW("peer request refused: it is from a leader of RAFT term {}, and this member has committed an entry of term {}",
         requester_term, mine);
    return craft::make_error_condition(craft::craft_error::STALE_TERM);
}

// ─── RAFT apply queue ─────────────────────────────────────────────────────────

void CraftReplDev::enqueue_apply(PendingApply entry, std::vector< int64_t > const& empty_slots, bool replay) {
    std::optional< std::error_condition > rejected;
    bool start = false;
    std::optional< int64_t > applied_before_restart;
    bool fault_pending = false;
    {
        std::lock_guard lk{apply_mu_};
        if (replay) {
            // Off the held list in the section that decides it, so an image taken meanwhile holds it held or decided.
            // Not at its front: stop_apply() dropped the list and answered its proposer already.
            if (install_held_.empty() || install_held_.front().entry.lsn != entry.lsn) return;
            install_held_.pop_front();
        }
        if (apply_stopped_) {
            rejected = std::make_error_condition(std::errc::operation_canceled);
        } else if (faulted_.load(std::memory_order_acquire)) {
            // A faulted partition applies nothing more (no catch-up, no journal or index writes): its record and its
            // journal stay as the fault left them, for whoever recovers it by hand. Entries held while a recovery that
            // failed ran end here too.
            rejected = make_error_condition(volume_error::INTERNAL_ERROR);
        } else if (!replay && entry.lsn <= restored_raft_idx_) {
            // Applied before the restart, and its effects restored from the image: applying it again could e.g. free
            // the blocks of a slot it voided a second time. Or held when the image was taken, and held (or decided)
            // again from it: the log replay delivering it once more must not hold it twice. Checked before the hold.
            applied_before_restart = restored_raft_idx_;
        } else if (holding_for_install_ && !replay) {
            install_held_.push_back(InstallHeldCommit{.entry = std::move(entry), .empty_slots = empty_slots});
            return;
        } else {
            // Fences take effect at commit; only I/O waits for the queue. Both session rules below are decided here,
            // in log order, so every replica decides them the same way.
            if (entry.type == CraftEntryType::SyncRSCommitLSN) {
                bool replaced;
                bool aborted;
                bool ended;
                {
                    std::lock_guard sl{state_mu_};
                    replaced = entry.term < login_fence_term_;
                    aborted = entry.login_term != 0 && entry.login_term <= aborted_upto_;
                    // An ordinary Sync of a session a committed InternalLogout ended. A login's Sync carries the old
                    // session's term too, and settles it for the next login: it isn't this.
                    ended = entry.login_term == 0 && logged_out_at_locked(entry.term);
                }
                if (aborted) {
                    // A login's Sync committing behind its login's LoginAborted (forwarded, or delayed). Rejected,
                    // because its verdicts rest on the fence the abort lifted, and the old session may have written,
                    // and been acked, since.
                    LOGW("SyncRSCommitLSN({}) lsn={}: its login (term {}) was aborted -- rejected", entry.rs_commit_lsn,
                         entry.lsn, entry.login_term);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else if (ended) {
                    // A former leader's round, delayed or forwarded, committing behind the logout: the session has no
                    // client to settle for, and settling a detached volume is the leader stand-in's job
                    // (check_lease()).
                    LOGW("SyncRSCommitLSN({}) lsn={}: session {} was logged out -- rejected", entry.rs_commit_lsn,
                         entry.lsn, entry.term);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else if (replaced) {
                    // Proposed in a session that a committed InternalLogin has since replaced (another leader's round
                    // after a leadership change, or one behind a timed-out login): the new session starts at that
                    // login's watermark, so this entry mustn't settle slots past it.
                    LOGW("SyncRSCommitLSN({}) lsn={}: session {} was replaced by a committed login -- rejected",
                         entry.rs_commit_lsn, entry.lsn, entry.term);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else if (auto to_free = install_sync_rs_commit_lsn(entry.rs_commit_lsn, empty_slots, fault_pending);
                           to_free) {
                    // Its verdicts fence write() and its watermark fences pre_resolve_slots() from now on.
                    entry.to_free = std::move(*to_free);
                    entry.empty_slots = std::move(empty_slots);
                    std::lock_guard sl{state_mu_};
                    note_sync_mark_locked(entry.rs_commit_lsn, entry.lsn);
                } else {
                    rejected = to_free.error();
                }
            } else if (entry.type == CraftEntryType::InternalLogin) {
                std::lock_guard sl{state_mu_};
                // A login that isn't newer than one committed ahead of it is ignored when it applies (STALE_TERM), so
                // only a newer one is checked, or acts, here.
                int64_t const floor =
                    std::max(applied_sync_lsn_, login_rs_.empty() ? int64_t{-1} : login_rs_.rbegin()->second);
                if (entry.term > login_fence_term_ && entry.term <= aborted_upto_) {
                    // A committed LoginAborted ended this login's term: an abort is final, so the late InternalLogin is
                    // ignored and installs nothing (resync.md §4.6, "Abort").
                    LOGW("InternalLogin(term={}) lsn={}: the term was aborted (aborted up to {}) -- rejected",
                         entry.term, entry.lsn, aborted_upto_);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else if (entry.term > login_fence_term_ && entry.rs_commit_lsn < floor) {
                    // A Sync or a login committed ahead of it moved the watermark past this login's, which only another
                    // leader can do (a leadership change mid-login): the session would start below committed slots,
                    // and logins' watermarks must never decrease (dropped_by_login_locked() relies on it). It doesn't
                    // fence the old session it no longer replaces.
                    LOGW("InternalLogin(term={}) lsn={}: its watermark {} is below a committed one ({}) -- rejected",
                         entry.term, entry.lsn, entry.rs_commit_lsn, floor);
                    rejected = craft::make_error_condition(craft::craft_error::NO_QUORUM);
                } else if (entry.term > login_fence_term_) {
                    // Dropped at commit, not apply, so a later Sync's install (made at its commit) lands on the
                    // truncated tail instead of being undone by it. The blocks are freed at apply.
                    if (auto dropped = truncate_tail_locked(entry.rs_commit_lsn); dropped) {
                        entry.to_free = std::move(dropped->slots);
                        // The old session can't write while the login waits for its turn; the login applies in order.
                        login_fence_term_ = entry.term;
                        // Its own poll's fence, on a member it reached, is now satisfied; one it missed takes it here.
                        fence_term_ = std::max(fence_term_, entry.term);
                        durable_.fence_term = fence_term_;
                        // A peer that missed this login can still hand over a slot it dropped, and after a restart
                        // this member's journal still holds them: the image keeps it too.
                        login_rs_.emplace(entry.term, entry.rs_commit_lsn);
                        durable_.logins.emplace(entry.term, entry.rs_commit_lsn);
                    } else {
                        // This member has indexed past the watermark: the session would start below data it serves.
                        LOGE("InternalLogin(term={}) lsn={}: can't truncate to {} -- faulting the partition",
                             entry.term, entry.lsn, entry.rs_commit_lsn);
                        faulted_.store(true, std::memory_order_release);
                        fault_pending = true; // the record is marked once the locks are released
                        rejected = make_error_condition(volume_error::INTERNAL_ERROR);
                    }
                }
            }
            if (entry.type == CraftEntryType::LoginAborted) {
                std::lock_guard sl{state_mu_};
                if (entry.term <= login_fence_term_) {
                    // That login installed first (or a newer one did): RAFT ordered the two, and the install won.
                    LOGW("LoginAborted(term={}) lsn={}: a login at term {} already committed -- ignored", entry.term,
                         entry.lsn, login_fence_term_);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else {
                    // Final for its term: an InternalLogin for it is rejected from now on, and no login takes it again.
                    aborted_upto_ = std::max(aborted_upto_, entry.term);
                    durable_.aborted_upto = aborted_upto_;
                    // Lifts the login's own fence, re-admitting the old session; a newer login's fence is left alone.
                    if (fence_term_ == entry.term) {
                        LOGI("LoginAborted(term={}) lsn={}: fence lifted back to session {}", entry.term, entry.lsn,
                             state_.term);
                        fence_term_ = state_.term;
                        durable_.fence_term = fence_term_;
                    }
                }
            }
            if (entry.type == CraftEntryType::InternalLogout) {
                std::lock_guard sl{state_mu_};
                // Against the latest committed login, not state_.term: that's applied state, and a member whose
                // queue lags (InternalLogin(T) committed, not yet applied) would reject a logout of T that the leader
                // accepted, then admit T once the login applies.
                if (entry.term != login_fence_term_) {
                    // A login committed ahead of it replaced the session it names, so it ends nothing: rejected
                    // rather than ending the newer session, whose client never asked.
                    LOGW("InternalLogout(term={}) lsn={}: the latest committed login is {} -- rejected", entry.term,
                         entry.lsn, login_fence_term_);
                    rejected = craft::make_error_condition(craft::craft_error::STALE_TERM);
                } else if (!logged_out_at_locked(entry.term)) {
                    // At commit, in log order, as a login's fence is, because a write or Sync of the old session
                    // committing behind it must already see the session ended. The term stays (C3).
                    logged_out_term_ = entry.term;
                    durable_.logged_out_term = entry.term;
                    if (state_.term == entry.term) {
                        state_.client_token = 0;
                        client_commit_lsn_ = -1; // no client: nothing caps a round, and no round runs (watchdog)
                    }
                    // else the login for this term hasn't applied yet: apply_internal_login() installs it ended.
                    // The image's token is cleared on its own test, because the login's apply sets durable_ before it
                    // awaits its persist and only then state_: a logout committing in between would otherwise leave
                    // the ended session's token in every later image, and a restart would restore it.
                    if (durable_.term == entry.term) durable_.client_token = 0;
                    LOGI("InternalLogout(term={}) lsn={}: session ended, no active client", entry.term, entry.lsn);
                }
                // else a retried logout whose first try committed: it has nothing left to do, and succeeds.
            }
            if (!rejected) {
                apply_queue_.push_back(std::move(entry));
                // else the running drainer, or resume_apply(), picks it up
                start = !apply_paused_ && !std::exchange(apply_running_, true);
            }
        }
    }
    if (rejected) {
        if (fault_pending) fault(); // marks the record, now outside the locks
        LOGW("apply lsn={} not applied: {}", entry.lsn, rejected->message());
        complete_proposal(entry.ctx, std::unexpected(*rejected));
        return;
    }
    if (applied_before_restart) {
        LOGD("apply lsn={} skipped: applied before the restart (up to raft lsn={})", entry.lsn,
             *applied_before_restart);
        complete_proposal(entry.ctx, ok());
        return;
    }
    // Starts inline: with nothing awaited, the entry has applied by the time on_commit() returns.
    if (start) detail::detach(drain_apply());
}

// Pops the next entry to apply, or marks the queue idle (waking stop_apply()) and returns nullopt.
std::optional< CraftReplDev::PendingApply > CraftReplDev::next_apply() {
    bool notify;
    decltype(apply_queue_) dropped;
    {
        std::lock_guard lk{apply_mu_};
        // Queued before a fault: dropped, as enqueue_apply() refuses the ones that commit after it.
        if (faulted_.load(std::memory_order_acquire)) dropped.swap(apply_queue_);
        if (!apply_queue_.empty() && !apply_stopped_ && !apply_paused_) {
            auto entry = std::move(apply_queue_.front());
            apply_queue_.pop_front();
            applying_ = entry.as_pending();
            applying_->to_free.clear(); // its frees may happen before its apply is recorded: a restart leaks them
            return entry;
        }
        applying_.reset();
        apply_running_ = false;
        notify = std::exchange(apply_idle_wanted_, false);
    }
    wake_login_waiters(); // outside the lock: login() re-checks
    for (auto const& e : dropped) {
        LOGW("apply lsn={} not applied: the partition is faulted", e.lsn);
        complete_proposal(e.ctx, std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR)));
    }
    if (notify) apply_idle_.complete(true); // outside the lock: resumes stop_apply()'s caller
    return std::nullopt;
}

// Applies queued entries one at a time until the queue is empty, completing each entry's proposal with its outcome.
async_status CraftReplDev::drain_apply() {
    auto self = shared_from_this(); // holds the device across every apply's co_awaits
    while (auto entry = next_apply()) {
        // An escaping exception would end the drainer with apply_running_ still set: the queue would never drain
        // again, and stop_apply() would never return.
        status outcome;
        try {
            outcome = co_await apply_one(*entry);
        } catch (std::exception const& e) {
            // The apply stopped partway, so its state can't be trusted: fault the partition, as a failed recovery does.
            LOGE("apply lsn={} threw: {} -- faulting the partition", entry->lsn, e.what());
            fault();
            outcome = std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        } catch (...) {
            LOGE("apply lsn={} threw an unknown exception -- faulting the partition", entry->lsn);
            fault();
            outcome = std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        bool const applied = static_cast< bool >(outcome);
        if (!applied) LOGW("apply lsn={} failed: {}", entry->lsn, outcome.error().message());
        complete_proposal(entry->ctx, std::move(outcome));

        // Then the image records the entry as applied -- after the durable effects its apply wrote ahead -- so the log
        // replay after a restart skips it. A failed one too: what its apply wrote ahead is in the image either way (a
        // login's session, admitted after a restart), and applying it again would change nothing. If this persist
        // fails, the entry is applied again after a restart (from the image's pending entries or the log replay).
        {
            // In one step for every image taken: the entry is either pending or recorded as applied.
            std::lock_guard al{apply_mu_};
            std::lock_guard lk{state_mu_};
            durable_.last_applied_raft_idx = std::max(durable_.last_applied_raft_idx, entry->lsn);
            applying_.reset();
        }
        if (entry->type == CraftEntryType::InternalLogin) wake_login_waiters(); // login() re-checks the session term
        // Written now only where applying the entry again would do harm, a Sync that freed blocks, and for a login,
        // which is rare. A Sync that frees nothing, applied again, repeats its catch-up and its commit: its index rides
        // the next persist (a checkpoint's, a login's, a free's).
        if (entry->type != CraftEntryType::SyncRSCommitLSN || !entry->to_free.empty()) {
            if (auto r = co_await persist_state(); !r)
                LOGE("persisting the last applied raft lsn={} failed: {}", entry->lsn, r.error().message());
        }
    }
    co_return ok();
}

async_status CraftReplDev::apply_one(PendingApply const& entry) {
    switch (entry.type) {
    case CraftEntryType::SyncRSCommitLSN: // its state change was made at commit
        co_return co_await finish_sync_rs_commit_lsn(entry.rs_commit_lsn, entry.client_token, entry.to_free);
    case CraftEntryType::InternalLogin:
        // Its fence and truncation were made at commit. An ignored login fails STALE_TERM, which tells its proposer
        // that it lost the term.
        co_return co_await apply_internal_login(entry.client_token, entry.term, entry.to_free);
    case CraftEntryType::InternalLogout:
        // Its effects were made at commit; applied, the image records them (logged_out_term, the cleared token).
        co_return ok();
    case CraftEntryType::LoginAborted:
        // Its effects were made at commit. Applied, it's recorded in the image, which keeps the lowered fence and
        // aborted_upto (written by this apply's persist, or a later one).
        co_return ok();
    default: // on_commit() queues only the types above
        co_return std::unexpected(make_error_condition(volume_error::INVALID_ENTRY));
    }
}

async_status CraftReplDev::stop_apply() {
    // Catch-up first, before the wait for the apply below, because HomeBlocks' timer keeps sweeping meanwhile and would
    // start a pending retry, and the apply in progress would start a runner.
    refuse_catch_up();
    std::deque< PendingApply > dropped;
    bool wait;
    {
        std::lock_guard lk{apply_mu_};
        apply_stopped_ = true;
        dropped.swap(apply_queue_);
        // And those held behind an install barrier, undecided: none is applied now either.
        for (auto& h : install_held_)
            dropped.push_back(std::move(h.entry));
        install_held_.clear();
        wait = apply_running_;
        if (wait) apply_idle_wanted_ = true;
    }
    wake_login_waiters(); // they see the queue stopped
    for (auto& entry : dropped)
        complete_proposal(entry.ctx, std::unexpected(std::make_error_condition(std::errc::operation_canceled)));
    if (!dropped.empty()) LOGI("apply queue stopped: {} committed entr(ies) not applied", dropped.size());
    if (wait) co_await apply_idle_;
    // The catch-up runner fills slots off the queue, so it is stopped too: once this returns the volume may release
    // the chunks it would write to.
    co_await stop_catch_up();
    co_return ok();
}

async_status CraftReplDev::stop(bool keep_queued) {
    // No new unfinished-login cleanup; the running one's waits end now, and it is waited for below, once the proposer
    // has ended its proposals, because its peer fetcher and proposer aren't the device's to keep alive: a cleanup
    // resuming after teardown would use them freed. The same for a detached step (check_lease()): a stand-in's login
    // ends its waits on the cancel and gives up as any login past its deadline does.
    std::shared_ptr< Canceller > cleanup;
    std::shared_ptr< Canceller > detached;
    {
        std::lock_guard lk{state_mu_};
        unfinished_login_stopped_ = true;
        cleanup = unfinished_login_cancel_;
        detached_stopped_ = true;
        detached = detached_cancel_;
    }
    if (cleanup) cleanup->cancel();
    if (detached) detached->cancel();
    refuse_catch_up(); // before the wait for the apply below, as stop_apply() says
    if (keep_queued) {
        bool wait;
        {
            std::lock_guard lk{apply_mu_};
            apply_paused_ = true; // the drainer ends after the apply in progress; what commits now stays queued
            wait = apply_running_;
            if (wait) apply_idle_wanted_ = true;
        }
        if (wait) co_await apply_idle_;
        co_await stop_catch_up(); // a shutdown: the slots stay missing, for a Sync after the restart
    } else {
        (void)co_await stop_apply();
    }
    shared< sisl::async::value_awaitable< bool > > checkpointed;
    {
        std::lock_guard lk{state_mu_};
        checkpoints_stopped_ = true;
        if (checkpoints_running_ > 0)
            checkpointed = checkpoints_idle_ = std::make_shared< sisl::async::value_awaitable< bool > >();
    }
    if (checkpointed) co_await *checkpointed;
    // After the triggers in flight: each may have taken the frontier to commit_lsn already.
    if (keep_queued) co_await advance_frontier_to_commit();
    shared< sisl::async::value_awaitable< bool > > reclaimed;
    {
        std::lock_guard lk{state_mu_};
        reclaim_stopped_ = true;
        if (reclaim_running_) reclaimed = reclaim_idle_ = std::make_shared< sisl::async::value_awaitable< bool > >();
    }
    if (reclaimed) co_await *reclaimed;
    stop_watchdog();
    if (raft_proposer_) raft_proposer_->stop(); // the pending proposals of its rounds end
    shared< sisl::async::value_awaitable< bool > > cleaned;
    shared< sisl::async::value_awaitable< bool > > stepped;
    {
        std::lock_guard lk{state_mu_};
        if (unfinished_login_running_)
            cleaned = unfinished_login_idle_ = std::make_shared< sisl::async::value_awaitable< bool > >();
        if (detached_running_) stepped = detached_idle_ = std::make_shared< sisl::async::value_awaitable< bool > >();
    }
    if (cleaned) co_await *cleaned;
    if (stepped) co_await *stepped;
    co_return ok();
}

#ifdef _PRERELEASE
void CraftReplDev::pause_apply() {
    std::lock_guard lk{apply_mu_};
    apply_paused_ = true; // an apply in progress finishes; the drainer then stops
}

void CraftReplDev::resume_apply() {
    bool start;
    {
        std::lock_guard lk{apply_mu_};
        apply_paused_ = false;
        start = !apply_queue_.empty() && !std::exchange(apply_running_, true);
    }
    if (start) detail::detach(drain_apply());
}

std::vector< std::string > CraftReplDev::invariant_violations() {
    std::vector< std::string > found;
    {
        std::lock_guard lk{apply_mu_};
        if (apply_running_ || !apply_queue_.empty())
            found.push_back(fmt::format("apply queue not idle: {} queued, drainer {}", apply_queue_.size(),
                                        apply_running_ ? "running" : "not running"));
        if (!apply_running_ && applying_)
            found.push_back(fmt::format("raft lsn {} still marked as being applied", applying_->raft_idx));
    }
    std::lock_guard sl{state_mu_};
    if (login_fence_term_ < state_.term)
        found.push_back(fmt::format("login fence term {} below the session term {}", login_fence_term_, state_.term));
    if (durable_.durable_commit_lsn > state_.commit_lsn)
        found.push_back(fmt::format("durable commit frontier {} above commit_lsn {}", durable_.durable_commit_lsn,
                                    state_.commit_lsn));
    for (int64_t lsn : durable_.empty_lsns)
        if (!empty_lsns_.contains(lsn)) found.push_back(fmt::format("durable verdict {} is not in effect", lsn));
    if (durable_.logins != login_rs_)
        found.push_back(fmt::format("the image's login history ({} logins) differs from the one in effect ({})",
                                    durable_.logins.size(), login_rs_.size()));
    // dropped_by_login_locked() consults only the first login after a slot's term, which is enough only while
    // committed logins' watermarks never decrease.
    for (auto it = login_rs_.begin(); it != login_rs_.end() && std::next(it) != login_rs_.end(); ++it)
        if (std::next(it)->second < it->second)
            found.push_back(fmt::format("login at term {} has watermark {}, below term {}'s {}", std::next(it)->first,
                                        std::next(it)->second, it->first, it->second));
    for (int64_t lsn : empty_lsns_)
        if (missing_lsns_.contains(lsn)) found.push_back(fmt::format("lsn {} is both missing and Empty", lsn));
    for (int64_t lsn : truncated_in_flight_)
        if (!in_flight_write_dlsns_.contains(lsn))
            found.push_back(fmt::format("lsn {} marked dropped in flight, but no write is in flight", lsn));
    if (auto const n = std::ranges::count_if(
            drain_waiters_, [this](DrainWaiter const& w) { return !writes_in_flight_locked(w.upto_term); });
        n > 0)
        found.push_back(fmt::format("{} drain waiter(s) with no write they wait for in flight", n));
    if (resuming_drains_) found.push_back("a release still marked as resuming drains");
    if (!missing_lsns_.empty() && *missing_lsns_.rbegin() > state_.last_append_lsn)
        found.push_back(
            fmt::format("missing lsn {} above last_append {}", *missing_lsns_.rbegin(), state_.last_append_lsn));
    // commit_lsn means indexed up to there, which takes every slot up to it appended and present.
    if (!missing_lsns_.empty() && *missing_lsns_.begin() <= state_.commit_lsn)
        found.push_back(
            fmt::format("missing lsn {} at or below commit_lsn {}", *missing_lsns_.begin(), state_.commit_lsn));
    if (state_.commit_lsn > state_.last_append_lsn)
        found.push_back(fmt::format("commit_lsn {} above last_append {}", state_.commit_lsn, state_.last_append_lsn));

    std::lock_guard ol{overlay_mu_};
    std::unordered_map< int64_t, uint32_t > owned; // overlay entries per lsn
    for (auto const& [lba, versions] : overlay_) {
        if (versions.empty()) found.push_back(fmt::format("overlay lba {} has no versions", lba));
        for (auto const& [_, entry] : versions) {
            ++owned[entry.lsn];
            // A truncation prunes every entry above the new frontier.
            if (entry.lsn > state_.last_append_lsn)
                found.push_back(fmt::format("overlay lba {} (lsn {}) is above last_append {}", lba, entry.lsn,
                                            state_.last_append_lsn));
            // Every slot at or below commit_lsn is in the index, so the read path no longer serves it from here.
            if (entry.lsn <= state_.commit_lsn && !empty_lsns_.contains(entry.lsn))
                found.push_back(fmt::format("overlay lba {} (lsn {}) is at or below commit_lsn {}, so never indexed",
                                            lba, entry.lsn, state_.commit_lsn));
            auto const extent = overlay_extent_.find(entry.lsn);
            if (extent == overlay_extent_.end()) {
                found.push_back(fmt::format("overlay lba {} (lsn {}) has no extent", lba, entry.lsn));
            } else if (lba < extent->second.start_lba || lba >= extent->second.start_lba + extent->second.nlbas) {
                found.push_back(fmt::format("overlay lba {} (lsn {}) is outside its extent [{}, +{})", lba, entry.lsn,
                                            extent->second.start_lba, extent->second.nlbas));
            }
        }
    }
    for (auto const& [lsn, extent] : overlay_extent_) {
        auto const it = owned.find(lsn);
        uint32_t const live = it == owned.end() ? 0 : it->second;
        if (live == 0) {
            found.push_back(fmt::format("extent of lsn {} outlived its overlay entries", lsn));
        } else if (extent.live != live) {
            found.push_back(
                fmt::format("extent of lsn {} counts {} entries, the overlay has {}", lsn, extent.live, live));
        }
    }
    return found;
}
#endif

void CraftReplDev::CraftRaftListener::on_rollback(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                                                  cintrusive< homestore::repl_req_ctx >& ctx) {
    LOGW("on_rollback lsn={}", lsn);
    // A RetainFrom pinned at pre-commit and never committed holds nothing.
    if (craft_entry_type(header) == CraftEntryType::RetainFrom) {
        if (auto const r = parse_retain_from(key)) owner_->unpin_retain(r->raft_idx, r->digest, lsn);
    }
    if (craft_entry_type(header) == CraftEntryType::RetainOwner) {
        if (auto const r = parse_retain_owner(key)) owner_->unpin_owner(r->owner, lsn);
    }
    complete_proposal(ctx, std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER)));
}

// Fired by HomeStore wherever this partition's repl_dev is recovered on restart. Fire-and-forget,
// same as on_watchdog_tick() -- this runs in a plain callback context, not a coroutine caller
// awaiting a result. Sets recovering_ BEFORE detaching the recovery coroutine so no write()/read()/
// keep_alive() that arrives after on_restart() fires but before rebuild_overlay() completes can ever
// observe a partially-rebuilt overlay (write()/read()/keep_alive() all reject with OFFLINE while
// recovering_ is set -- per SDSTOR-22905, the overlay must be fully rebuilt before the volume accepts
// new client I/O). recover() clears the flag once rebuild_overlay() actually succeeds -- see its
// own doc comment for what happens on failure instead.
//
// Reachable more than once, in principle, if HomeStore's repl_dev_listener contract ever allows
// on_restart() to fire again on the same instance -- there is no code-level guard against that here;
// correctness for that case currently rests entirely on HomeStore's calling convention (observed today:
// fired at most once per instance per restart cycle), not on anything this class enforces itself.
//
// With a state store, recover() first restores state_ from the durable image and the journal, then rebuilds the
// overlay over (commit_lsn, last_append_lsn]. Without one, state_ stays at its defaults and the walk is empty.
void CraftReplDev::CraftRaftListener::on_restart() {
    owner_->recovering_.store(true, std::memory_order_release);
    detail::detach(owner_->recover());
}

// Awaits restore_state(), then rebuild_overlay(), to completion, then queues again the entries the image held as
// pending. On success, clears recovering_ -- the volume resumes
// accepting client I/O against a now-complete overlay. On FAILURE (e.g. a corrupt journal record),
// does the opposite of what a naive "always clear, log and move on" version would: leaves recovering_
// set and additionally sets faulted_ (checked first, ahead of recovering_, by every client-
// facing entry point), so the partition permanently rejects I/O with INTERNAL_ERROR instead of quietly
// resuming against an overlay that stopped partway through -- entries at and above the failing LSN
// were never populated, so any subsequent read for an LBA only covered by one of those entries would
// otherwise silently fall through to stale, already-superseded index/committed state with no error at
// all. A stuck-rejecting partition is a visible, actionable failure; a partition silently serving stale
// data is not. There is deliberately no self-healing path out of this state here -- an operator
// decision (or a future re-sync-from-peer mechanism) is required.
async_status CraftReplDev::recover() {
    recovering_.store(true, std::memory_order_release);
    result< std::vector< CraftPendingEntry > > pending;
    status r;
    // A recovery that throws (a journal read HomeStore fails with an exception) fails like any other: escaping, the
    // exception would leave the volume's reattach, and with it init and every checkpoint, waiting forever.
    try {
        // An image or journal tail that can't be read faults the partition just as a failed rebuild does: restarting
        // it empty would forget its session and verdicts.
        pending = co_await restore_state();
        if (!pending) {
            r = std::unexpected(pending.error());
        } else if (auto live = co_await rebuild_overlay(); !live) {
            r = std::unexpected(live.error());
        } else {
            // The journal's tail may be a record a login dropped: the appended range ends at the highest live slot, or
            // at what the image says was reached (a Sync's watermark marks the slots up to it missing, catch-up fills
            // them), and so does the replay window, as nothing above it was ever indexed.
            {
                std::lock_guard lk{state_mu_};
                auto const journal_top = replay_upto_; // the journal's tail or the frontier (restore_state())
                state_.last_append_lsn =
                    std::max({*live, durable_.sync_watermark, durable_.durable_commit_lsn, applied_sync_lsn_});
                missing_lsns_.erase(missing_lsns_.upper_bound(state_.last_append_lsn), missing_lsns_.end());
                replay_upto_ = std::min(replay_upto_, state_.last_append_lsn);
                // An image from code that freed superseded blocks at the durable frontier: any slot journalled so far
                // may have lost its block, and only those after it are held (written with the next persist).
                if (durable_.hold_superseded_from == CraftDurableState::k_hold_unknown)
                    durable_.hold_superseded_from = std::max(journal_top, state_.last_append_lsn);
            }
            // A journal or index read that fails here fails the recovery, as one in rebuild_overlay() does.
            r = co_await hold_superseded_blocks();
        }
        // A Sync still queued frees, when it applies, the slots its verdicts voided: their blocks stay the
        // allocator's until then (rebuild_overlay() skips Empty slots).
        if (r) {
            for (auto const& p : *pending) {
                for (int64_t lsn : p.to_free) {
                    auto const slot = co_await journal_->read_slot(lsn);
                    if (!slot) {
                        // Never journalled here: nothing held. Any other read error fails the recovery, as in
                        // rebuild_overlay(): skipped, the slot's blocks would stay free, and the Sync's free, reading
                        // the slot again, would free them after the allocator may have handed them out.
                        auto const e = slot.error();
                        if (e == std::errc::result_out_of_range || e == std::errc::no_such_file_or_directory) continue;
                        r = std::unexpected(e);
                        break;
                    }
                    if (slot->all_zeros) continue; // nothing held: nothing to free either
                    if (r = journal_->commit_data(slot->blkid, /* recovering = */ true); !r) break;
                }
                if (!r) break;
            }
        }
    } catch (std::exception const& e) {
        LOGE("restart recovery threw: {}", e.what());
        r = std::unexpected(std::make_error_condition(std::errc::io_error));
    } catch (...) {
        LOGE("restart recovery threw an unknown exception");
        r = std::unexpected(std::make_error_condition(std::errc::io_error));
    }
    if (!r) {
        LOGE("restart recovery failed: {} -- partition permanently faulted, will "
             "not accept client I/O (see faulted_'s doc comment)",
             r.error().message());
        fault();
        co_return r;
    }
    requeue_pending(std::move(*pending));
    recovering_.store(false, std::memory_order_release);
    // Blocks restored from the image whose bounds the restored frontier and floor already satisfy (a crash after those
    // were saved, before the release saved the image without them): released now, as nothing else may move a bound on
    // an idle partition.
    request_reclaim(/*release=*/true);
    co_return r;
}

// An entry queued again here applies without its commit-time state change: the image already holds a Sync's verdicts
// and its watermark (restore_state()), the journal walk rebuilt the rest, and making the change again could find a
// verdict the restored frontier has passed. A Sync still queued at the restart frees the slots its verdicts voided, as
// it would have (recover() kept their blocks allocated); the one being applied comes without them, as its frees may
// have happened: freeing twice is worse than leaking. An InternalLogin raises the login fence again, as at commit, and
// frees the slots its commit dropped the same way: the image holds it in the login history, so the walk skipped their
// records, and recover() kept their blocks allocated. A LoginAborted's commit-time effects (aborted_upto, the lowered
// fence) are in the image too: it applies as is.
void CraftReplDev::requeue_pending(std::vector< CraftPendingEntry > pending) {
    bool start = false;
    bool decide_held = false;
    {
        std::lock_guard lk{apply_mu_};
        for (auto const& p : pending) {
            if (p.raft_idx <= restored_raft_idx_) continue; // applied before the restart
            if (p.held) {
                // Committed behind an install barrier, undecided: held again, behind the barrier the image restored
                // (decided when the install completes), or decided below, on the restored state, if the install had
                // completed. The log replay delivering it again skips it (restored_raft_idx_).
                restored_raft_idx_ = p.raft_idx;
                if (std::any_of(install_held_.begin(), install_held_.end(),
                                [&p](auto const& h) { return h.entry.lsn == p.raft_idx; }))
                    continue; // held already
                install_held_.push_back(InstallHeldCommit{.entry = PendingApply{.lsn = p.raft_idx,
                                                                                .type = p.type,
                                                                                .rs_commit_lsn = p.rs_commit_lsn,
                                                                                .client_token = p.client_token,
                                                                                .term = p.term,
                                                                                .login_term = p.login_term},
                                                          .empty_slots = p.empty_slots});
                if (!holding_for_install_) {
                    holding_for_install_ = true;
                    decide_held = true;
                }
                continue;
            }
            {
                std::lock_guard sl{state_mu_};
                if (p.type == CraftEntryType::InternalLogin) login_fence_term_ = std::max(login_fence_term_, p.term);
                // A Sync's apply releases the holds; a login's drops slots above its watermark, which the reclaim
                // floor can't pass before the login has applied.
                if (p.type == CraftEntryType::SyncRSCommitLSN)
                    awaiting_free_.insert(p.to_free.begin(), p.to_free.end());
            }
            apply_queue_.push_back(PendingApply{.lsn = p.raft_idx,
                                                .type = p.type,
                                                .rs_commit_lsn = p.rs_commit_lsn,
                                                .client_token = p.client_token,
                                                .to_free = p.to_free,
                                                .term = p.term,
                                                .login_term = p.login_term,
                                                .empty_slots = p.empty_slots});
            restored_raft_idx_ = p.raft_idx; // the log replay delivers it too
        }
        {
            // The entries queued or held again here are decided before the restart too: the log replay skips them, so
            // their Syncs leave no mark either, and a move's compaction reaches them through applied_before_restart_.
            std::lock_guard sl{state_mu_};
            applied_before_restart_ = std::max(applied_before_restart_, restored_raft_idx_);
        }
        start = !apply_queue_.empty() && !apply_paused_ && !std::exchange(apply_running_, true);
    }
    if (start) detail::detach(drain_apply());
    if (decide_held) release_install_held_commits();
}

// ─── durable partition state (S8 / SDSTOR-22745) ─────────────────────────────

namespace {
constexpr uint64_t k_durable_magic = 0x31425354'46415243ull; // "CRAFTSB1" little-endian
// v4 adds the login fence and aborted_upto (S7 / SDSTOR-22910) at the header's end. A v3 image still decodes, with both
// 0: a partition upgraded mid-life restarts as it was.
// v5 adds logged_out_term (S7 / SDSTOR-26202) after them. A v4 image decodes with it 0, because no logout existed then.
// v6 adds the journal floor and the read gate a snapshot install sets, and the count of RetainFrom pins (SDSTOR-26659),
// after it; the pins follow the pending entries, and the RAFT index of the install the barrier belongs to ends the
// header. A v5 or older image decodes with no install (all -1) and no pins, because neither existed then.
// v7 adds the RAFT term of the CRAFT entries committed (the peer plane's fence) at the header's end. A v6 or older
// image decodes with it 0: the fence then starts from the entries committed after the restart.
// v8 adds hold_superseded_from: a v7 or older image decodes with it unknown (CraftDurableState::k_hold_unknown).
// v9 adds the held blocks no record names, counted in the header and stored at the image's end; older images hold none.
// v10 adds the joiner flag and its first target at the header's end; an older image is no joiner's.
// v11 adds the members' own pins, counted at the header's end and stored at the image's end; an older image holds none.
constexpr uint32_t k_durable_version = 11;
constexpr uint32_t k_durable_version_v10 = 10;
constexpr uint32_t k_durable_version_v9 = 9;
constexpr uint32_t k_durable_version_v8 = 8;
constexpr uint32_t k_durable_version_v7 = 7;
constexpr uint32_t k_durable_version_v6 = 6;
constexpr uint32_t k_durable_version_v5 = 5;
constexpr uint32_t k_durable_version_v4 = 4;
constexpr uint32_t k_durable_version_v3 = 3;
#pragma pack(push, 1)
struct DurableHeaderV3 {
    uint64_t magic;
    uint32_t version;
    uint32_t n_empty;
    uint32_t n_logins;
    uint32_t n_pending;
    uint64_t term;
    uint64_t client_token;
    int64_t last_applied_raft_idx;
    int64_t durable_commit_lsn;
    int64_t sync_watermark;
};
struct DurableHeaderV4 : DurableHeaderV3 {
    uint64_t fence_term;
    uint64_t aborted_upto;
};
struct DurableHeaderV5 : DurableHeaderV4 {
    uint64_t logged_out_term;
};
struct DurableHeaderV6 : DurableHeaderV5 {
    int64_t journal_floor;
    int64_t read_gate;
    int64_t install_p;
    int64_t install_gate_floor;
    uint32_t n_voided;
    uint32_t n_pins;
    int64_t install_raft_idx;
};
struct DurableHeaderV7 : DurableHeaderV6 {
    uint64_t raft_term;
};
struct DurableHeaderV8 : DurableHeaderV7 {
    int64_t hold_superseded_from;
};
struct DurableHeaderV9 : DurableHeaderV8 {
    uint32_t n_held;
};
struct DurableHeaderV10 : DurableHeaderV9 {
    uint8_t joiner;
    int64_t first_target;
};
struct DurableHeader : DurableHeaderV10 {
    uint32_t n_owner_pins;
};
struct OwnerPinRecord {
    uint8_t owner[16];
    int64_t w;
    int64_t entry;
};
struct HeldRecord {
    int64_t replacing;
    int64_t owner;
    uint32_t chunk;
    uint32_t blk;
};
static_assert(sizeof(DurableHeaderV4) == sizeof(DurableHeaderV3) + 2 * sizeof(uint64_t), "the image header is packed");
static_assert(sizeof(DurableHeaderV5) == sizeof(DurableHeaderV4) + sizeof(uint64_t), "the image header is packed");
static_assert(sizeof(DurableHeaderV6) == sizeof(DurableHeaderV5) + 5 * sizeof(int64_t) + 2 * sizeof(uint32_t),
              "the image header is packed");
static_assert(sizeof(DurableHeaderV7) == sizeof(DurableHeaderV6) + sizeof(uint64_t), "the image header is packed");
static_assert(sizeof(DurableHeaderV8) == sizeof(DurableHeaderV7) + sizeof(int64_t), "the image header is packed");
static_assert(sizeof(DurableHeaderV9) == sizeof(DurableHeaderV8) + sizeof(uint32_t), "the image header is packed");
static_assert(sizeof(DurableHeaderV10) == sizeof(DurableHeaderV9) + sizeof(uint8_t) + sizeof(int64_t),
              "the image header is packed");
static_assert(sizeof(DurableHeader) == sizeof(DurableHeaderV10) + sizeof(uint32_t), "the image header is packed");
static_assert(sizeof(HeldRecord) == 24, "the image's held records are packed");
struct PinRecord {
    int64_t raft_idx;
    uint32_t digest;
    int64_t w;
    int64_t entry;
};
struct LoginRecord {
    uint64_t term;
    int64_t rs_commit_lsn;
};
struct PendingRecord { // followed by n_free int64_t: CraftPendingEntry::to_free
    int64_t raft_idx;
    uint8_t type;
    int64_t rs_commit_lsn;
    uint64_t client_token;
    uint64_t term;
    uint32_t n_free;
};
// v6: followed by n_free int64_t, then n_verdicts int64_t: CraftPendingEntry::empty_slots. login_term and held
// (CraftPendingEntry) were added to v6 before any release wrote it, so v6 has one record layout. v7 keeps it.
struct PendingRecordV6 : PendingRecord {
    uint32_t n_verdicts;
    uint64_t login_term;
    uint8_t held;
};
#pragma pack(pop)
} // namespace

std::vector< uint8_t > encode_durable_state(CraftDurableState const& s) {
    // Empty verdicts and logins are rare, and the pending entries are the apply queue's: none gets near 2^32.
    RELEASE_ASSERT(s.empty_lsns.size() <= std::numeric_limits< uint32_t >::max() &&
                       s.logins.size() <= std::numeric_limits< uint32_t >::max() &&
                       s.pending.size() <= std::numeric_limits< uint32_t >::max(),
                   "{} Empty verdicts, {} logins or {} pending entries overflow the image", s.empty_lsns.size(),
                   s.logins.size(), s.pending.size());
    size_t frees = 0;
    for (auto const& p : s.pending)
        frees += p.to_free.size() + p.empty_slots.size();
    DurableHeader h;
    static_cast< DurableHeaderV3& >(h) = DurableHeaderV3{k_durable_magic,
                                                         k_durable_version,
                                                         static_cast< uint32_t >(s.empty_lsns.size()),
                                                         static_cast< uint32_t >(s.logins.size()),
                                                         static_cast< uint32_t >(s.pending.size()),
                                                         s.term,
                                                         s.client_token,
                                                         s.last_applied_raft_idx,
                                                         s.durable_commit_lsn,
                                                         s.sync_watermark};
    h.fence_term = s.fence_term;
    h.aborted_upto = s.aborted_upto;
    h.logged_out_term = s.logged_out_term;
    h.journal_floor = s.journal_floor;
    h.read_gate = s.read_gate;
    h.install_p = s.install_p;
    h.install_gate_floor = s.install_gate_floor;
    h.install_raft_idx = s.install_raft_idx;
    h.n_voided = static_cast< uint32_t >(s.install_voided.size());
    h.n_pins = static_cast< uint32_t >(s.retain_pins.size());
    h.raft_term = s.raft_term;
    h.hold_superseded_from = s.hold_superseded_from;
    h.n_held = static_cast< uint32_t >(s.held_blocks.size());
    h.joiner = s.joiner;
    h.first_target = s.first_target;
    h.n_owner_pins = static_cast< uint32_t >(s.owner_pins.size());
    std::vector< uint8_t > out(sizeof(h) + s.empty_lsns.size() * sizeof(int64_t) +
                               s.logins.size() * sizeof(LoginRecord) + s.pending.size() * sizeof(PendingRecordV6) +
                               frees * sizeof(int64_t) + s.retain_pins.size() * sizeof(PinRecord) +
                               s.install_voided.size() * sizeof(int64_t) + s.held_blocks.size() * sizeof(HeldRecord) +
                               s.owner_pins.size() * sizeof(OwnerPinRecord));
    std::memcpy(out.data(), &h, sizeof(h));
    size_t off = sizeof(h);
    for (int64_t lsn : s.empty_lsns) {
        std::memcpy(out.data() + off, &lsn, sizeof(lsn));
        off += sizeof(lsn);
    }
    for (auto const& [term, rs] : s.logins) {
        LoginRecord const r{.term = term, .rs_commit_lsn = rs};
        std::memcpy(out.data() + off, &r, sizeof(r));
        off += sizeof(r);
    }
    for (auto const& p : s.pending) {
        PendingRecordV6 r;
        static_cast< PendingRecord& >(r) = PendingRecord{.raft_idx = p.raft_idx,
                                                         .type = static_cast< uint8_t >(p.type),
                                                         .rs_commit_lsn = p.rs_commit_lsn,
                                                         .client_token = p.client_token,
                                                         .term = p.term,
                                                         .n_free = static_cast< uint32_t >(p.to_free.size())};
        r.n_verdicts = static_cast< uint32_t >(p.empty_slots.size());
        r.login_term = p.login_term;
        r.held = p.held ? 1 : 0;
        std::memcpy(out.data() + off, &r, sizeof(r));
        off += sizeof(r);
        for (auto const* v : {&p.to_free, &p.empty_slots}) {
            for (int64_t lsn : *v) {
                std::memcpy(out.data() + off, &lsn, sizeof(lsn));
                off += sizeof(lsn);
            }
        }
    }
    for (auto const& pin : s.retain_pins) {
        PinRecord const r{.raft_idx = pin.raft_idx, .digest = pin.digest, .w = pin.w, .entry = pin.entry};
        std::memcpy(out.data() + off, &r, sizeof(r));
        off += sizeof(r);
    }
    for (int64_t lsn : s.install_voided) {
        std::memcpy(out.data() + off, &lsn, sizeof(lsn));
        off += sizeof(lsn);
    }
    for (auto const& b : s.held_blocks) {
        HeldRecord const r{.replacing = b.replacing, .owner = b.owner, .chunk = b.chunk, .blk = b.blk};
        std::memcpy(out.data() + off, &r, sizeof(r));
        off += sizeof(r);
    }
    for (auto const& pin : s.owner_pins) {
        OwnerPinRecord r{.owner = {}, .w = pin.w, .entry = pin.entry};
        std::copy(pin.owner.begin(), pin.owner.end(), r.owner);
        std::memcpy(out.data() + off, &r, sizeof(r));
        off += sizeof(r);
    }
    return out;
}

std::optional< CraftDurableState > decode_durable_state(uint8_t const* buf, size_t len) {
    if (buf == nullptr || len < sizeof(DurableHeaderV3)) return std::nullopt;
    DurableHeader h{};
    std::memcpy(static_cast< DurableHeaderV3* >(&h), buf, sizeof(DurableHeaderV3));
    if (h.magic != k_durable_magic) return std::nullopt;
    h.journal_floor = -1; // no install ever: the log store's floor alone, no read gate, nothing voided
    h.read_gate = -1;
    h.install_p = -1;
    h.install_gate_floor = -1;
    h.install_raft_idx = -1;
    h.n_voided = 0;
    h.n_pins = 0;
    h.raft_term = 0;                                            // no fence known
    h.hold_superseded_from = CraftDurableState::k_hold_unknown; // written by code that freed at the durable frontier
    h.n_held = 0;                                               // nothing held without a record
    h.joiner = 0;                                               // its members all predate joining
    h.first_target = -1;
    h.n_owner_pins = 0; // no member's own pin
    size_t hsize;
    if (h.version == k_durable_version) {
        hsize = sizeof(DurableHeader);
    } else if (h.version == k_durable_version_v10) {
        hsize = sizeof(DurableHeaderV10); // no member's own pin
    } else if (h.version == k_durable_version_v9) {
        hsize = sizeof(DurableHeaderV9); // no joiner
    } else if (h.version == k_durable_version_v8) {
        hsize = sizeof(DurableHeaderV8); // no held blocks saved
    } else if (h.version == k_durable_version_v7) {
        hsize = sizeof(DurableHeaderV7); // superseded blocks freed at the durable frontier
    } else if (h.version == k_durable_version_v6) {
        hsize = sizeof(DurableHeaderV6); // no RAFT term
    } else if (h.version == k_durable_version_v5) {
        hsize = sizeof(DurableHeaderV5); // no snapshot install
    } else if (h.version == k_durable_version_v4) {
        hsize = sizeof(DurableHeaderV4); // no logout
    } else if (h.version == k_durable_version_v3) {
        hsize = sizeof(DurableHeaderV3); // no fence, nothing aborted
    } else {
        return std::nullopt;
    }
    if (len < hsize) return std::nullopt;
    std::memcpy(&h, buf, hsize);
    // The pending records are of variable size: checked one by one below, and that they end the image exactly.
    if ((len - hsize) / sizeof(int64_t) < h.n_empty) return std::nullopt;
    CraftDurableState s{.term = h.term,
                        .client_token = h.client_token,
                        .last_applied_raft_idx = h.last_applied_raft_idx,
                        .durable_commit_lsn = h.durable_commit_lsn,
                        .sync_watermark = h.sync_watermark,
                        .fence_term = h.fence_term,
                        .aborted_upto = h.aborted_upto,
                        .logged_out_term = h.logged_out_term,
                        .journal_floor = h.journal_floor,
                        .read_gate = h.read_gate,
                        .install_p = h.install_p,
                        .install_gate_floor = h.install_gate_floor,
                        .install_raft_idx = h.install_raft_idx,
                        .raft_term = h.raft_term,
                        .hold_superseded_from = h.hold_superseded_from,
                        .joiner = h.joiner,
                        .first_target = h.first_target};
    if (h.joiner > 1 || h.first_target < -1) return std::nullopt;
    int64_t prev = -1;
    for (uint32_t i = 0; i < h.n_empty; ++i) {
        int64_t lsn;
        std::memcpy(&lsn, buf + hsize + i * sizeof(int64_t), sizeof(lsn));
        if (lsn <= prev) return std::nullopt; // strictly ascending, and not negative
        s.empty_lsns.insert(s.empty_lsns.end(), lsn);
        prev = lsn;
    }
    size_t off = hsize + static_cast< size_t >(h.n_empty) * sizeof(int64_t);
    if ((len - off) / sizeof(LoginRecord) < h.n_logins) return std::nullopt;
    for (uint32_t i = 0; i < h.n_logins; ++i) {
        LoginRecord r;
        std::memcpy(&r, buf + off, sizeof(r));
        off += sizeof(r);
        // Ascending terms, watermarks that never decrease: dropped_by_login_locked() relies on both.
        if (!s.logins.empty() && (r.term <= s.logins.rbegin()->first || r.rs_commit_lsn < s.logins.rbegin()->second))
            return std::nullopt;
        s.logins.emplace_hint(s.logins.end(), r.term, r.rs_commit_lsn);
    }
    int64_t prev_idx = -1;
    bool seen_held = false;
    // A v6 (or later) record also counts its verdicts, and says whether it is held.
    size_t const rsize = h.version >= k_durable_version_v6 ? sizeof(PendingRecordV6) : sizeof(PendingRecord);
    for (uint32_t i = 0; i < h.n_pending; ++i) {
        PendingRecordV6 r{};
        if (len - off < rsize) return std::nullopt;
        std::memcpy(&r, buf + off, rsize);
        off += rsize;
        auto const type = static_cast< CraftEntryType >(r.type);
        if (r.raft_idx <= prev_idx) return std::nullopt; // strictly ascending
        if (type != CraftEntryType::SyncRSCommitLSN && type != CraftEntryType::InternalLogin &&
            type != CraftEntryType::LoginAborted && type != CraftEntryType::InternalLogout)
            return std::nullopt;
        if ((len - off) / sizeof(int64_t) < r.n_free) return std::nullopt;
        // A held entry is undecided, so it frees nothing yet; and it committed behind the barrier, after every entry
        // decided before it: once one is held, the rest are.
        if (r.held > 1 || (r.held && r.n_free != 0) || (seen_held && !r.held)) return std::nullopt;
        seen_held = seen_held || r.held;
        CraftPendingEntry p{.raft_idx = r.raft_idx,
                            .type = type,
                            .rs_commit_lsn = r.rs_commit_lsn,
                            .client_token = r.client_token,
                            .term = r.term,
                            .login_term = r.login_term,
                            .held = r.held != 0};
        p.to_free.resize(r.n_free);
        std::memcpy(p.to_free.data(), buf + off, r.n_free * sizeof(int64_t));
        off += r.n_free * sizeof(int64_t);
        if ((len - off) / sizeof(int64_t) < r.n_verdicts) return std::nullopt;
        p.empty_slots.resize(r.n_verdicts);
        std::memcpy(p.empty_slots.data(), buf + off, r.n_verdicts * sizeof(int64_t));
        off += r.n_verdicts * sizeof(int64_t);
        s.pending.push_back(std::move(p));
        prev_idx = r.raft_idx;
    }
    if ((len - off) / sizeof(PinRecord) < h.n_pins) return std::nullopt;
    for (uint32_t i = 0; i < h.n_pins; ++i) {
        PinRecord r;
        std::memcpy(&r, buf + off, sizeof(r));
        off += sizeof(r);
        s.retain_pins.push_back(CraftRetainPin{.raft_idx = r.raft_idx, .digest = r.digest, .w = r.w, .entry = r.entry});
    }
    if ((len - off) / sizeof(int64_t) < h.n_voided) return std::nullopt;
    prev = -1;
    for (uint32_t i = 0; i < h.n_voided; ++i) {
        int64_t lsn;
        std::memcpy(&lsn, buf + off, sizeof(lsn));
        off += sizeof(lsn);
        if (lsn <= prev) return std::nullopt; // strictly ascending, and not negative
        s.install_voided.insert(s.install_voided.end(), lsn);
        prev = lsn;
    }
    if ((len - off) / sizeof(HeldRecord) < h.n_held) return std::nullopt;
    for (uint32_t i = 0; i < h.n_held; ++i) {
        HeldRecord r;
        std::memcpy(&r, buf + off, sizeof(r));
        off += sizeof(r);
        if (r.chunk > std::numeric_limits< homestore::chunk_num_t >::max()) return std::nullopt;
        if (r.owner < -1 || r.owner >= r.replacing) return std::nullopt; // the owner wrote it before it was superseded
        s.held_blocks.push_back(CraftHeldBlock{.replacing = r.replacing,
                                               .owner = r.owner,
                                               .chunk = static_cast< homestore::chunk_num_t >(r.chunk),
                                               .blk = static_cast< homestore::blk_num_t >(r.blk)});
    }
    if ((len - off) / sizeof(OwnerPinRecord) < h.n_owner_pins) return std::nullopt;
    for (uint32_t i = 0; i < h.n_owner_pins; ++i) {
        OwnerPinRecord r;
        std::memcpy(&r, buf + off, sizeof(r));
        off += sizeof(r);
        CraftOwnerPin pin{.owner = {}, .w = r.w, .entry = r.entry};
        std::copy(std::begin(r.owner), std::end(r.owner), pin.owner.begin());
        bool const dup = std::ranges::any_of(s.owner_pins, [&pin](auto const& e) { return e.owner == pin.owner; });
        if (dup || pin.owner.is_nil() || pin.entry < 1 || pin.w < -1) return std::nullopt; // one per member
        s.owner_pins.push_back(pin);
    }
    if (off != len) return std::nullopt;
    // A logout ends a committed session: the applied one, or a login in the history that hasn't applied yet.
    if (s.logged_out_term > std::max(s.term, s.logins.empty() ? uint64_t{0} : s.logins.rbegin()->first))
        return std::nullopt;
    return s;
}

namespace {
// The record is this partition's, in this format, and holds the image its header announces.
bool valid_state_record(volume_id_t const& vol_id, homestore::superblk< craft_state_sb_t >& sb) {
    if (sb.is_empty()) return false;
    auto const buf = sb.raw_buf(); // may be longer than the record: rounded up to the meta blk alignment
    auto const* const hdr = sb.get();
    return buf->size() >= sizeof(craft_state_sb_t) && hdr->magic == craft_state_sb_t::k_magic &&
        hdr->version == craft_state_sb_t::k_version && hdr->vol_id == vol_id &&
        hdr->image_len <= buf->size() - sizeof(craft_state_sb_t);
}

// The image goes in the partition's own meta blk record, after a craft_state_sb_t header. The mutex orders a persist
// against destroy(), which the volume's destroy calls while a persist round may still be running.
class HomeStoreCraftStateStore : public CraftStateStore {
public:
    HomeStoreCraftStateStore(volume_id_t vol_id, homestore::superblk< craft_state_sb_t > sb) :
            vol_id_{vol_id}, sb_{std::move(sb)} {
        // The image a boot found in the record counts as written: the first checkpoint after a restart doesn't
        // rewrite every partition's record.
        if (valid_state_record(vol_id_, sb_) && !sb_.get()->faulted) {
            auto const* const image = sb_.raw_buf()->cbytes() + sizeof(craft_state_sb_t);
            written_.assign(image, image + sb_.get()->image_len);
        }
    }

    result< std::optional< CraftDurableState > > load() override {
        std::lock_guard lk{mu_};
        if (sb_.is_empty()) return std::nullopt;
        auto const buf = sb_.raw_buf(); // may be longer than the record: rounded up to the meta blk alignment
        auto const* const hdr = sb_.get();
        std::optional< CraftDurableState > d;
        if (valid_state_record(vol_id_, sb_)) {
            if (hdr->faulted) return std::unexpected(std::make_error_condition(std::errc::state_not_recoverable));
            d = decode_durable_state(buf->cbytes() + sizeof(craft_state_sb_t), hdr->image_len);
        }
        if (!d) return std::unexpected(std::make_error_condition(std::errc::illegal_byte_sequence));
        return d;
    }

    async_status persist(CraftDurableState const& s) override {
        auto image = encode_durable_state(s);
        std::lock_guard lk{mu_};
        if (destroyed_) co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
        if (faulted_) co_return std::unexpected(std::make_error_condition(std::errc::state_not_recoverable));
        // Every checkpoint saves every partition, most of them unchanged since: the record already holds this image.
        if (image == written_) co_return ok();
        // A new buffer each time, sized to this image; the record keeps its meta blk.
        sb_.create(static_cast< uint32_t >(sizeof(craft_state_sb_t) + image.size()));
        sb_->vol_id = vol_id_;
        sb_->image_len = static_cast< uint32_t >(image.size());
        std::memcpy(sb_.raw_buf()->bytes() + sizeof(craft_state_sb_t), image.data(), image.size());
        sb_.write();
        written_ = std::move(image);
        co_return ok();
    }

    void destroy() override {
        std::lock_guard lk{mu_};
        destroyed_ = true;
        sb_.destroy();
    }

    void mark_faulted() override {
        std::lock_guard lk{mu_};
        if (destroyed_ || faulted_) return;
        faulted_ = true;
        mark_craft_state_faulted(vol_id_, sb_);
    }

private:
    std::mutex mu_;
    volume_id_t const vol_id_;
    homestore::superblk< craft_state_sb_t > sb_;
    std::vector< uint8_t > written_; // the image this store last wrote to the record; none yet: empty
    bool destroyed_{false};
    bool faulted_{false};
};
} // namespace

unique< CraftStateStore > make_homestore_state_store(volume_id_t vol_id, homestore::superblk< craft_state_sb_t > sb) {
    return std::make_unique< HomeStoreCraftStateStore >(vol_id, std::move(sb));
}

// Keeps the image when the record has one, for whoever looks at it later.
void seed_craft_state(volume_id_t vol_id, homestore::superblk< craft_state_sb_t >& sb, CraftDurableState const& s) {
    auto const image = encode_durable_state(s);
    sb.create(static_cast< uint32_t >(sizeof(craft_state_sb_t) + image.size()));
    sb->vol_id = vol_id;
    sb->image_len = static_cast< uint32_t >(image.size());
    std::memcpy(sb.raw_buf()->bytes() + sizeof(craft_state_sb_t), image.data(), image.size());
    sb.write();
}

void mark_craft_state_faulted(volume_id_t vol_id, homestore::superblk< craft_state_sb_t >& sb) {
    if (!valid_state_record(vol_id, sb)) {
        sb.create(static_cast< uint32_t >(sizeof(craft_state_sb_t)));
        sb->vol_id = vol_id;
    }
    sb->faulted = 1;
    sb.write();
}

void CraftReplDev::fault() {
    faulted_.store(true, std::memory_order_release);
    if (state_store_) state_store_->mark_faulted(); // the store marks the record once
    // A login waiting for a committed login to apply may wait for an apply that never comes now: it re-checks and fails
    // INTERNAL_ERROR. Called with no lock held, as wake_login_waiters() needs.
    wake_login_waiters();
}

async_status CraftReplDev::save_state() {
    if (!faulted_.load(std::memory_order_acquire)) {
        auto r = co_await persist_state();
        if (!faulted_.load(std::memory_order_acquire)) co_return r;
    }
    // Faulted before, during or right after the save (its own write may have won the race with the mark): only once
    // the mark is durable, whoever makes it, as the checkpoint may cover entries this record lacks.
    if (state_store_) state_store_->mark_faulted();
    co_return ok();
}

async_status CraftReplDev::persist_state() {
    if (!state_store_) co_return ok();
    shared< sisl::async::shared_awaitable< bool > > round;
    bool start;
    {
        std::lock_guard lk{state_mu_};
        if (!persist_next_) persist_next_ = std::make_shared< sisl::async::shared_awaitable< bool > >();
        round = persist_next_;
        start = !std::exchange(persist_running_, true);
    }
    if (start) detail::detach(run_persist());
    if (co_await *round) co_return ok();
    co_return std::unexpected(std::make_error_condition(std::errc::io_error));
}

// The one writer behind persist_state(). Each round writes the image as it is when the round is taken, which holds
// every update its callers made before joining it; a caller joining meanwhile waits for the next round.
async_status CraftReplDev::run_persist() {
    auto self = shared_from_this();
    for (;;) {
        shared< sisl::async::shared_awaitable< bool > > round;
        CraftDurableState image;
        {
            // The entries not applied yet go with the image, taken together: apply_mu_ first, as enqueue_apply() takes
            // the two.
            std::lock_guard al{apply_mu_};
            std::lock_guard lk{state_mu_};
            round = std::exchange(persist_next_, nullptr);
            if (!round) {
                persist_running_ = false;
                co_return ok();
            }
            image = durable_;
            if (applying_) image.pending.push_back(*applying_);
            for (auto const& e : apply_queue_)
                image.pending.push_back(e.as_pending());
            // Committed behind the install barrier, after every queued entry: HomeStore's log replay skips what a
            // checkpoint covers, so they go in the image, undecided.
            for (auto const& h : install_held_)
                image.pending.push_back(h.as_pending());
        }
        // An escaping exception would end the writer with persist_running_ still set: no persist would complete again.
        status r;
        try {
            // A faulted partition persists nothing more: its record stays as fault() marked it.
            if (faulted_.load(std::memory_order_acquire))
                r = std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
            else
                r = co_await state_store_->persist(image);
        } catch (std::exception const& e) {
            LOGE("persisting the durable partition state threw: {}", e.what());
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        } catch (...) {
            LOGE("persisting the durable partition state threw an unknown exception");
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        if (!r) LOGE("persisting the durable partition state failed: {}", r.error().message());
        // Whichever round makes a durable commit frontier durable -- the checkpoint's own, or a later one after that
        // failed -- is what the journal reclaim follows.
        bool frontier_persisted = false;
        bool floor_persisted = false;
        if (r) {
            std::lock_guard lk{state_mu_};
            std::erase_if(unvoided_unsaved_, [&image](int64_t l) { return !image.install_voided.contains(l); });
            if (image.durable_commit_lsn > persisted_durable_commit_) {
                persisted_durable_commit_ = image.durable_commit_lsn;
                prune_undurable_owners_locked();
                frontier_persisted = true;
            }
            // So is the journal floor, whichever round writes it: a reclaim whose own save failed has its blocks
            // released by a later one, without waiting for another truncation.
            if (image.journal_floor > persisted_reclaim_floor_) {
                persisted_reclaim_floor_ = image.journal_floor;
                forget_journal_blocks_upto_locked(persisted_reclaim_floor_);
                floor_persisted = true;
            }
            if (reclaim_unsupported_ && image.hold_superseded_from == CraftDurableState::k_hold_unknown &&
                !hold_off_durable_) {
                hold_off_durable_ = true;
                floor_persisted = true;
            }
            // A release whose save failed: released again now, though neither bound may have moved.
            if (std::exchange(release_retry_, false)) floor_persisted = true;
        }
        round->complete(static_cast< bool >(r)); // never under state_mu_: resumes the round's callers
        if (frontier_persisted || floor_persisted) request_reclaim(/*release=*/floor_persisted);
    }
}

async_result< std::vector< CraftPendingEntry > > CraftReplDev::restore_state() {
    if (!state_store_) co_return std::vector< CraftPendingEntry >{};
    result< std::optional< CraftDurableState > > loaded;
    try {
        loaded = state_store_->load();
    } catch (std::exception const& e) {
        LOGE("restore_state: loading the durable partition state threw: {}", e.what());
        loaded = std::unexpected(std::make_error_condition(std::errc::io_error));
    }
    if (!loaded) {
        LOGE("restore_state: durable partition state unreadable: {}", loaded.error().message());
        co_return std::unexpected(loaded.error());
    }
    // Never persisted: a new partition. Its journal may still hold writes acked before its first persist (a write at
    // term 0 needs no login): it starts from the default image, and its journal is read as any other's.
    CraftDurableState const d = loaded->value_or(CraftDurableState{});

    auto tail = co_await journal_->tail_lsn();
    if (!tail) {
        LOGE("restore_state: journal tail unavailable: {}", tail.error().message());
        co_return std::unexpected(tail.error());
    }
    {
        std::lock_guard lk{state_mu_};
        durable_ = d;
        durable_.pending.clear(); // returned instead, and queued again by recover()
        state_.term = d.term;
        state_.client_token = d.client_token;
        login_rs_ = d.logins;
        fence_term_ = d.fence_term;
        aborted_upto_ = d.aborted_upto;
        logged_out_term_ = d.logged_out_term;
        // Entries committed before the restore (none, as the device is published after it) would have raised it
        // already.
        durable_.raft_term = std::max(d.raft_term, raft_term_.load(std::memory_order_acquire));
        raft_term_.store(durable_.raft_term, std::memory_order_release);
        // A login that committed but didn't apply is in the history: its fence holds again.
        login_fence_term_ =
            std::max({login_fence_term_, d.term, d.logins.empty() ? uint64_t{0} : d.logins.rbegin()->first});
        state_.commit_lsn = d.durable_commit_lsn;
        indexing_lsn_ = d.durable_commit_lsn;
        state_.last_append_lsn = std::max({*tail, d.sync_watermark, d.durable_commit_lsn});
        applied_sync_lsn_ = std::max(applied_sync_lsn_, d.sync_watermark);
        empty_lsns_ = d.empty_lsns;
        missing_lsns_.clear(); // rebuild_overlay() marks every slot above commit_lsn that the journal doesn't hold
        replay_upto_ = std::max(*tail, d.durable_commit_lsn);
        last_checkpoint_lsn_ = d.durable_commit_lsn;
        reclaimed_upto_ = std::max(journal_->reclaimed_upto(), d.journal_floor);
        persisted_reclaim_floor_ = reclaimed_upto_; // both durable
        // The blocks held with no record naming them, as saved: freed once the frontier passes their replacing slot.
        // durable_ already lists them.
        for (auto const& h : d.held_blocks) {
            homestore::blk_id const b{h.blk, 1, h.chunk};
            if (held_keys_.insert({h.chunk, h.blk}).second)
                deferred_frees_.push_back({.replacing = h.replacing, .owner = h.owner, .block = b, .listed = true});
        }
        persisted_durable_commit_ = d.durable_commit_lsn;
        read_gate_ = d.read_gate;
        // A voided dLSN at or below the durable commit is one recovery doesn't read.
        durable_.install_voided.erase(durable_.install_voided.begin(),
                                      durable_.install_voided.upper_bound(d.durable_commit_lsn));
        retain_pins_.clear();
        for (auto const& pin : d.retain_pins)
            retain_pins_[{pin.raft_idx, pin.digest}] =
                RetainPinState{.w = pin.w, .since = std::chrono::steady_clock::now(), .entry = pin.entry};
        owner_pins_.clear();
        for (auto const& pin : d.owner_pins)
            owner_pins_[pin.owner] = OwnerPinState{.committed = std::pair{pin.w, pin.entry}, .appended = {}};
    }
    if (d.read_gate == k_install_in_progress) {
        // A snapshot install was in progress: the journal and the index are partly replaced, so the partition takes
        // no op until the install (the snapshot nuraft sends again) completes.
        installing_.store(true);
        {
            // The barrier as begin_snapshot_install() raised it: no pending entry may apply into the partly replaced
            // index or journal (requeue_pending() starts nothing while paused), and no catch-up runs.
            std::lock_guard al{apply_mu_};
            apply_paused_ = true;
            holding_for_install_ = true;
        }
        {
            std::lock_guard lk{state_mu_};
            catch_up_held_ = true;
            install_barrier_durable_ = true; // read from the image
        }
        LOGW("restore_state: a snapshot install was in progress: the partition stays offline until it completes");
    }
    {
        std::lock_guard lk{apply_mu_};
        restored_raft_idx_ = d.last_applied_raft_idx;
    }
    {
        std::lock_guard lk{state_mu_};
        applied_before_restart_ = d.last_applied_raft_idx;
    }
    LOGI("restore_state: term={} commit_lsn={} journal tail={} sync_watermark={} empties={} logins={} "
         "last_applied_raft_idx={} pending={}",
         d.term, d.durable_commit_lsn, *tail, d.sync_watermark, d.empty_lsns.size(), d.logins.size(),
         d.last_applied_raft_idx, d.pending.size());
    co_return d.pending;
}

// ─── journal reclaim (S8) ─────────────────────────────────────────────────────

// Without a state store nothing is persisted, so the persisted frontier stays -1 and nothing is ever reclaimed: the
// journal is then the only copy.
int64_t CraftReplDev::reclaim_floor_locked() const {
    auto floor = std::min(persisted_durable_commit_, retained_all_committed_locked());
    for (auto const& [_, pin] : retain_pins_)
        floor = std::min(floor, pin.w);        // a snapshot receiver replays every slot above W from the journals
    for (auto const& [_, pin] : owner_pins_) { // nor what a member still fetching holds its own pin on
        if (pin.committed) floor = std::min(floor, pin.committed->first);
        for (auto const& [entry, w] : pin.appended)
            floor = std::min(floor, w);
    }
    // Nor past the record of a held block whose replacing slot isn't durable yet (undurable_owners_).
    if (!undurable_owner_lsns_.empty()) floor = std::min(floor, *undurable_owner_lsns_.begin() - 1);
    return awaiting_free_.empty() ? floor : std::min(floor, *awaiting_free_.begin() - 1);
}

// The retention cap (resync.md 4.8): a member that went silent holds all_committed_lsn at its last commit_lsn, and the
// journal would grow without bound behind it. Past the cap only that vote gives way, and only up to the cut a
// retention round made safe (apply_retention_cut()): every log but the ones of the members it names behind is
// compacted past them, so each gets a snapshot once back. Up to the newest Sync this member committed at most, so that
// the first Sync at or above the reclaim stays. The durable frontier doesn't keep one: the client's commits move it
// too, checkpointed, while its keep_alives prompt no Sync.
int64_t CraftReplDev::retained_all_committed_locked() const {
    auto const cap = HB_DYNAMIC_CONFIG(craft_journal_retention_slots);
    if (cap == 0 || state_.last_append_lsn < 0 || sync_marks_.empty() || retention_cut_ < 0)
        return state_.all_committed_lsn;
    // A cut passes a member only for a snapshot to bring it back: with snapshots or the compaction off, none would.
    if (!HB_DYNAMIC_CONFIG(craft_snapshot_enabled) || !HB_DYNAMIC_CONFIG(craft_log_compaction_enabled))
        return state_.all_committed_lsn;
    // No underflow: last_append_lsn >= 0 and keep >= 1.
    auto const keep = static_cast< int64_t >(std::min< uint64_t >(cap, std::numeric_limits< int64_t >::max()));
    return std::max(state_.all_committed_lsn,
                    std::min({state_.last_append_lsn - keep, sync_marks_.back().watermark, retention_cut_}));
}

void CraftReplDev::note_retention_cap_locked() {
    auto const cap = HB_DYNAMIC_CONFIG(craft_journal_retention_slots);
    auto const keep = static_cast< int64_t >(std::min< uint64_t >(cap, std::numeric_limits< int64_t >::max()));
    bool const capped =
        cap != 0 && state_.last_append_lsn >= 0 && state_.last_append_lsn - keep > state_.all_committed_lsn;
    if (capped == retention_capped_) return;
    retention_capped_ = capped;
    if (capped) {
        LOGW("journal retention cap ({} slots) reached: all_committed_lsn={} holds the reclaim below the tail {}; it "
             "goes past it only up to a retention round's cut (now {}), past members that get a snapshot once back",
             cap, state_.all_committed_lsn, state_.last_append_lsn, retention_cut_);
    } else {
        LOGI("journal retention cap released: all_committed_lsn={} is within it again (tail {})",
             state_.all_committed_lsn, state_.last_append_lsn);
    }
}

void CraftReplDev::request_reclaim(bool release) {
    {
        std::lock_guard lk{state_mu_};
        prune_retain_pins_locked();
        prune_owner_pins_locked();
        note_retention_cap_locked();
        if (reclaim_running_) {
            // Released again before the runner goes idle: its own release may be past already.
            if (release) release_requested_ = true;
            return;
        }
        if (reclaim_stopped_ || installing_.load()) return;
        // With nothing to reclaim, the runner still runs to free what a newly persisted floor releases.
        bool const reclaim = !reclaim_unsupported_ && reclaim_floor_locked() > reclaimed_upto_;
        if (!reclaim && !release) return;
        reclaim_running_ = true;
    }
    detail::detach(run_reclaim());
}

// The one runner: reclaims to the current floor, and again while the floor keeps rising meanwhile.
async_status CraftReplDev::run_reclaim() {
    auto self = shared_from_this();
    shared< sisl::async::value_awaitable< bool > > idle; // a stop() waiting for this runner to end
    status ended = ok();
    for (;;) {
        int64_t floor;
        {
            std::lock_guard lk{state_mu_};
            floor = reclaim_floor_locked();
            // A faulted partition's journal stays as the fault left it, a runner already going included.
            if (reclaim_stopped_ || reclaim_unsupported_ || faulted_.load(std::memory_order_acquire) ||
                floor <= reclaimed_upto_)
                break;
            reclaim_target_ = floor;
        }
        // An escaping exception would end the runner with reclaim_running_ still set: no reclaim would run again.
        status r;
        try {
            r = co_await journal_->reclaim_upto(floor);
        } catch (std::exception const& e) {
            LOGE("journal reclaim to {} threw: {}", floor, e.what());
            r = std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        std::lock_guard lk{state_mu_};
        if (!r) {
            if (r.error() == std::errc::operation_not_supported) {
                reclaim_unsupported_ = true;
                // Its superseded blocks go at the frontier from now on, while their records stay: no record is served
                // any more, and the image says so before the first of those frees, so a restart neither serves nor
                // holds again a block freed this way (it reads the journal as written before holding started).
                durable_.hold_superseded_from = CraftDurableState::k_hold_unknown;
            } else {
                LOGE("journal reclaim to {} failed: {} -- tried again on the next trigger", floor, r.error().message());
            }
            reclaim_target_ = reclaimed_upto_;
            ended = r;
            break;
        }
        reclaimed_upto_ = floor;
        LOGD("journal reclaimed to {}", floor);
    }
    // The blocks the reclaimed slots' successors superseded, once no record names them. The log store's truncation
    // isn't durable until the device's is, so after a crash its records can come back; the floor is persisted first,
    // as the image's journal_floor, so a restart neither serves them nor holds their blocks again after they are freed.
    int64_t floor = -1;
    bool save = false;
    {
        std::lock_guard lk{state_mu_};
        if (reclaimed_upto_ > durable_.journal_floor) durable_.journal_floor = reclaimed_upto_;
        floor = durable_.journal_floor;
        // Also one an earlier save failed to write, or holding turned off (even with nothing reclaimed yet, floor -1):
        // saved now, not at the next truncation or some unrelated save.
        save = floor > persisted_reclaim_floor_ || (reclaim_unsupported_ && !hold_off_durable_);
    }
    if (save) {
        if (auto p = co_await persist_state(); !p) {
            LOGE("persisting the journal floor {} failed: {} -- the blocks it would release wait", floor,
                 p.error().message());
        } else {
            std::lock_guard lk{state_mu_};
            persisted_reclaim_floor_ = std::max(persisted_reclaim_floor_, floor);
            if (reclaim_unsupported_) hold_off_durable_ = true;
            // Only now: a block superseded before this would be taken for a reclaimed slot's (owner -1) and freed at
            // the frontier, while a restart behind the old floor could still find its record.
            forget_journal_blocks_upto_locked(persisted_reclaim_floor_);
        }
    }
    // Still marked running until the frees are done: a stop() or an install drain that finds the runner idle must find
    // nothing being freed either. A release asked for meanwhile (a save that succeeded after one that failed) runs
    // here too, before the runner goes idle.
    for (;;) {
        (void)co_await release_held_blocks();
        std::lock_guard lk{state_mu_};
        if (std::exchange(release_requested_, false) && !reclaim_stopped_) continue;
        reclaim_running_ = false;
        reclaim_target_ = reclaimed_upto_;
        idle = std::exchange(reclaim_idle_, nullptr);
        break;
    }
    if (idle) idle->complete(true); // outside the lock: resumes stop()
    co_return ended;
}

// ─── RAFT log compaction after the retention cap (resync.md 4.8, S8) ──────────
//
// The cap reclaims slots a member that went silent still needs, and RAFT alone won't tell it: back, it would apply
// the Syncs it missed and fetch slots no journal holds. Compacting the leader's log past it makes nuraft send it a
// snapshot instead (resync.md Case 6). Where it stands against the reclaim is read from the RAFT log: a member without
// the first Sync whose watermark is at or above the reclaimed slots hasn't settled them. Each member keeps the Syncs it
// commits, so a new leader has them too.

// The Syncs below the reclaim go; the first at or above it stays, the one at it too. Past all_committed_lsn the reclaim
// stops at the newest one (retained_all_committed_locked()): one stays, also once writes stop.
void CraftReplDev::pop_reclaimed_sync_marks_locked() {
    while (!sync_marks_.empty() && sync_marks_.front().watermark < reclaimed_upto_)
        sync_marks_.pop_front();
}

void CraftReplDev::note_sync_mark_locked(int64_t watermark, int64_t raft_idx) {
    // The first Sync with a watermark is the one a member must have, so one that doesn't raise it is left out.
    if (!sync_marks_.empty() && (watermark <= sync_marks_.back().watermark || raft_idx <= sync_marks_.back().raft_idx))
        return;
    pop_reclaimed_sync_marks_locked();
    sync_marks_.push_back(SyncMark{.watermark = watermark, .raft_idx = raft_idx});
    if (sync_marks_.size() <= k_max_sync_marks) return;
    // Half the resolution, keeping the front (the first at or above the reclaim) and the newest.
    std::deque< SyncMark > kept;
    for (size_t i = 0; i < sync_marks_.size(); ++i) {
        if (i % 2 == 0 || i + 1 == sync_marks_.size()) kept.push_back(sync_marks_[i]);
    }
    sync_marks_ = std::move(kept);
}

CraftReplDev::MetricsSample CraftReplDev::metrics_sample() const {
    MetricsSample s;
    // Into HomeStore: outside the lock, as claim_log_compaction() reads them.
    auto* const proposer = raft_proposer_;
    int64_t last = -1;
    std::vector< CraftRaftProposer::PeerLogPosition > positions;
    if (proposer && proposer->is_leader() && proposer->is_ready_for_traffic()) {
        last = proposer->last_log_index();
        if (last >= 0) positions = proposer->peer_log_positions();
    }
    auto const read = std::chrono::steady_clock::now();
    {
        std::lock_guard lk{state_mu_};
        s.commit_lsn = state_.commit_lsn;
        s.last_append_lsn = state_.last_append_lsn;
        s.missing_slots = static_cast< int64_t >(missing_lsns_.size());
        s.catch_up_target = catch_up_target_;
        s.catch_up_reclaimed_below = catch_up_reclaimed_below_;
        s.owner_pins_pruned = owner_pins_pruned_;
        s.journal_floor = reclaimed_upto_;
        s.log_compacted_through = log_compacted_through_;
        s.retention_cut = retention_cut_;
        // No leadership notice yet: no index is known to be this leadership's (as claim_log_compaction() takes it).
        auto const led_for = led_since_ == std::chrono::steady_clock::time_point{}
            ? std::chrono::microseconds{0}
            : std::chrono::duration_cast< std::chrono::microseconds >(read - led_since_);
        auto const ceiling = elected_log_idx_ >= 0 ? std::min(elected_log_idx_, last) : last;
        for (auto const& p : positions) {
            auto const idx = peer_index_current_locked(p, led_for) ? std::min(p.idx, last) : std::min(p.idx, ceiling);
            s.member_lag_raft_entries = std::max(s.member_lag_raft_entries, last - idx);
        }
    }
    s.snapshot_installing = installing_.load(std::memory_order_acquire);
    if (s.snapshot_installing) {
        s.snapshot_regions = static_cast< int64_t >(install_regions_.load(std::memory_order_relaxed));
        s.snapshot_regions_installed =
            static_cast< int64_t >(install_regions_installed_.load(std::memory_order_relaxed));
    }
    return s;
}

craft_status CraftReplDev::status_of(MetricsSample const& m) const {
    craft_status s;
    s.data.commit_lsn = m.commit_lsn;
    s.data.last_append_lsn = m.last_append_lsn;
    s.data.journal_floor = m.journal_floor;
    s.data.missing_slots = m.missing_slots;
    s.data.catch_up_target = m.catch_up_target;
    s.data.catch_up_reclaimed_below = m.catch_up_reclaimed_below;
    s.data.snapshot_installing = m.snapshot_installing;
    s.data.snapshot_regions_installed = m.snapshot_regions_installed;
    s.data.snapshot_regions = m.snapshot_regions;
    std::lock_guard lk{state_mu_};
    s.data.all_committed_lsn = state_.all_committed_lsn;
    s.data.durable_commit_lsn = durable_.durable_commit_lsn;
    s.data.sync_watermark = durable_.sync_watermark;
    s.session.term = state_.term;
    s.session.login_fence_term = login_fence_term_;
    s.session.client_token = state_.client_token;
    s.session.aborted_upto = aborted_upto_;
    s.session.recovering = recovering_.load(std::memory_order_acquire);
    s.session.faulted = faulted_.load(std::memory_order_acquire);
    return s;
}

std::optional< int64_t > CraftReplDev::claim_log_compaction(std::chrono::steady_clock::time_point now) {
    auto* const proposer = raft_proposer_;
    if (!proposer) return std::nullopt;
    if (faulted_.load(std::memory_order_acquire) || recovering_.load(std::memory_order_acquire)) return std::nullopt;
    // The log is the snapshot's until then; and a receiver restarted behind its barrier may lead, but captures no
    // snapshot to serve, so a compaction would leave its peers none.
    if (installing_.load(std::memory_order_acquire)) return std::nullopt;
    {
        auto const me = proposer->my_id();
        std::lock_guard lk{state_mu_};
        if (auto const through = claim_round_compaction_locked(me, now)) return through;
    }
    if (!proposer->is_leader() || !proposer->is_ready_for_traffic()) return std::nullopt;
    if (auto const trim = claim_joiner_trim(*proposer, now)) return trim;
    if (HB_DYNAMIC_CONFIG(craft_journal_retention_slots) == 0) return std::nullopt;
    return claim_retention_plan(*proposer, now);
}

// ─── the retention cap's rounds (docs/craft/api.md, Retention cap) ───────────
//
// Compact first, then reclaim. The cap reclaims slots a member that went silent still needs, and RAFT alone won't tell
// it: back, it would apply the Syncs it missed and fetch slots no journal holds (C2). So the cap waits until no
// member's RAFT log holds the Sync that names them, the first at or above the cut: a member without it can then only
// get a snapshot, from whichever member leads. A round asks every member to compact its own log, as the leader's
// alone would leave a follower that leads next to serve the Syncs from its log (HomeStore keeps a follower's entries
// for a member that lags).

std::optional< int64_t > CraftReplDev::claim_round_compaction_locked(craft::peer_id_t const& me,
                                                                     std::chrono::steady_clock::time_point now) {
    if (!retention_round_ || log_compaction_claimed_ >= 0 || now < next_log_compaction_) return std::nullopt;
    auto const& r = *retention_round_;
    // A member named behind too: it committed the round, so it is past `through` on RAFT now (one a snapshot brought
    // past the round has none), and its commit_lsn bounds the cut like any other's.
    if (r.compacted.contains(me) || log_compacted_through_ >= r.through) return std::nullopt;
    // A snapshot pinned below it is followed from the entry after it: the log keeps that until the pin goes.
    if (!retain_pins_.empty() && retain_pins_.begin()->first.first < r.through) return std::nullopt;
    log_compaction_claimed_ = r.through;
    LOGI("retention round at {}: compacting this member's RAFT log through {}", r.entry, r.through);
    return r.through;
}

std::optional< std::vector< craft::peer_id_t > >
CraftReplDev::behind_members_locked(CraftRaftProposer const& proposer,
                                    std::vector< CraftRaftProposer::PeerLogPosition > const& positions,
                                    std::vector< craft::peer_id_t > const& members, int64_t through,
                                    std::chrono::steady_clock::time_point read, bool* unmoved) const {
    auto const me = proposer.my_id();
    // In microseconds, as since_reply is: comparing in nanoseconds would overflow converting microseconds::max().
    auto const led_for = std::chrono::duration_cast< std::chrono::microseconds >(read - led_since_);
    std::vector< craft::peer_id_t > behind;
    for (auto const& m : members) {
        if (m == me) continue;
        auto const p = std::ranges::find(positions, m, &CraftRaftProposer::PeerLogPosition::id);
        if (p != positions.end() && peer_index_current_locked(*p, led_for)) {
            if (p->idx < through) behind.push_back(m);
        } else if (was_behind_locked(m, through, p == positions.end() ? nullptr : &*p, read)) {
            behind.push_back(m);
        } else {
            // Replying, but nuraft's election entry was the last append it took: on an idle partition nothing moves
            // its index again (claim_joiner_trim()'s nudge).
            if (unmoved && p != positions.end() && p->since_reply <= led_for) *unmoved = true;
            return std::nullopt; // anywhere, with or without the Sync
        }
    }
    return behind;
}

// A completed round left no log holding its Syncs but the ones of the members it named behind: such a member gets past
// it only by a snapshot, after which it replies, and says it compacted if the round is still the last one. Recorded by
// the leader that cut, for its own leadership only: another member's record may lack the entries that cleared one.
bool CraftReplDev::recorded_behind_locked(craft::peer_id_t const& m, int64_t through) const {
    return completed_behind_ && completed_behind_->gen == leadership_gen_ && completed_behind_->through <= through &&
        completed_behind_->members.contains(m);
}

// Behind still only while silent since the cut: a member that replied since is back, maybe by a snapshot that left no
// evidence, and its index decides once it moves.
bool CraftReplDev::was_behind_locked(craft::peer_id_t const& m, int64_t through,
                                     CraftRaftProposer::PeerLogPosition const* p,
                                     std::chrono::steady_clock::time_point read) const {
    if (!recorded_behind_locked(m, through)) return false;
    if (!p) return true;
    auto const since_cut = std::chrono::duration_cast< std::chrono::microseconds >(
        std::max(read - completed_behind_->at, std::chrono::steady_clock::duration::zero()));
    return p->since_reply > since_cut;
}

std::optional< int64_t > CraftReplDev::claim_retention_plan(CraftRaftProposer& proposer,
                                                            std::chrono::steady_clock::time_point now) {
    auto const started = std::chrono::steady_clock::now(); // `now` may be a test's
    auto const cap = HB_DYNAMIC_CONFIG(craft_journal_retention_slots);
    auto const interval = std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
    // Into HomeStore: outside the lock. The log index is kept only if no election was seen: read after `now`, the time
    // a reply then counts from.
    auto const log_idx = proposer.last_log_index();
    auto const positions = proposer.peer_log_positions();
    auto const members = proposer.config_members();
    // Each member's time since its reply is taken as the positions are read, after `now`: the lead is measured to then
    // as well. Measured to `now`, a reply since the election could count as one before it.
    auto const read = now + (std::chrono::steady_clock::now() - started);
    std::lock_guard lk{state_mu_};
    if (log_compaction_claimed_ >= 0 || now < next_log_compaction_) return std::nullopt;
    // A round being proposed commits as the one under way (begin_retention_round()).
    if (retention_in_flight_.load(std::memory_order_acquire)) return std::nullopt;
    // Elected again, its notice not handled yet: the indexes recorded are the last leadership's.
    if (elections_noted_.load(std::memory_order_acquire) != elections_handled_) return std::nullopt;
    // A leadership notice that found no device (a reattach, a create) is followed by another, which captures the
    // members' indexes: until then a late vote reply could make an old index look moved.
    if (!election_baseline_) return std::nullopt;
    if (retention_round_ && !retention_round_->cut_applied &&
        now - retention_round_->since < std::max< std::chrono::seconds >(interval * 4, std::chrono::seconds{1}))
        return std::nullopt; // under way
    // A round at most every interval: with this log compacted for it already, nothing else spaces them.
    if (retention_round_ && interval > std::chrono::seconds::zero() && now - retention_round_->since < interval)
        return std::nullopt;
    if (retention_plan_ && retention_plan_->gen == leadership_gen_ &&
        retention_plan_->cut > std::max(state_.all_committed_lsn, retention_cut_)) {
        // Planned: once compacted for, tend_retention() proposes it.
        if (log_compacted_through_ >= retention_plan_->through) return std::nullopt;
        // Nor past a snapshot pinned since a claim of it was dropped (below).
        if (!retain_pins_.empty() && retain_pins_.begin()->first.first < retention_plan_->through) return std::nullopt;
        log_compaction_claimed_ = retention_plan_->through;
        return retention_plan_->through;
    }
    retention_plan_.reset();
    if (state_.last_append_lsn < 0 || sync_marks_.empty()) return std::nullopt;
    // No underflow: last_append_lsn >= 0 and keep >= 1.
    auto const keep = static_cast< int64_t >(std::min< uint64_t >(cap, std::numeric_limits< int64_t >::max()));
    auto const cut = std::min(state_.last_append_lsn - keep, sync_marks_.back().watermark);
    if (cut <= std::max(state_.all_committed_lsn, retention_cut_)) return std::nullopt;
    // The newest is at or above it. Thinned out (note_sync_mark_locked()), the one found may be a little later than the
    // first: more members count as behind, none less.
    auto const first = std::ranges::find_if(sync_marks_, [cut](SyncMark const& m) { return m.watermark >= cut; });
    auto const through = first->raft_idx;
    if (through < 1) return std::nullopt;
    // A snapshot still pinned is installed and then followed from the entry after it: the log keeps that.
    if (!retain_pins_.empty() && retain_pins_.begin()->first.first < through) return std::nullopt;
    bool unmoved = false;
    auto behind = behind_members_locked(proposer, positions, members, through, read, &unmoved);
    if (!behind && unmoved && now >= next_index_nudge_) {
        index_nudge_due_ = true;
        next_index_nudge_ = now + interval;
    }
    // The cap passes only the members a snapshot brings back: with none behind, the one holding all_committed_lsn is
    // past the Sync, and the round's cut would stop at its commit_lsn.
    if (!behind || behind->empty()) return std::nullopt;
    std::string names;
    for (auto const& m : *behind)
        names += (names.empty() ? "" : ", ") + boost::uuids::to_string(m);
    LOGW("journal past the retention cap ({} slots below the tail {}, all_committed_lsn {}): a round to reclaim up to "
         "{} for members {}, behind the Sync at RAFT index {}; compacting this member's log through it first",
         keep, state_.last_append_lsn, state_.all_committed_lsn, cut, names, through);
    retention_plan_ =
        RetentionPlan{.through = through, .cut = cut, .behind = std::move(*behind), .gen = leadership_gen_};
    if (log_compacted_through_ >= through) return std::nullopt;
    log_compaction_claimed_ = through;
    return through;
}

void CraftReplDev::tend_retention() {
    auto* const proposer = raft_proposer_;
    if (!proposer || faulted_.load(std::memory_order_acquire) || installing_.load(std::memory_order_acquire)) return;
    if (retention_in_flight_.exchange(true)) return;
    auto const started = std::chrono::steady_clock::now();
    // Into HomeStore: outside the lock.
    auto const me = proposer->my_id();
    bool const leading = proposer->is_leader() && proposer->is_ready_for_traffic();
    std::vector< CraftRaftProposer::PeerLogPosition > positions;
    std::vector< craft::peer_id_t > members;
    if (leading) {
        positions = proposer->peer_log_positions();
        members = proposer->config_members();
    }
    auto const read = std::chrono::steady_clock::now();
    CraftEntryHeader hdr{CraftEntryType::LogCompacted};
    std::vector< uint8_t > key;
    {
        std::lock_guard lk{state_mu_};
        auto const led_for = std::chrono::duration_cast< std::chrono::microseconds >(read - led_since_);
        bool const lead_known = election_baseline_ && led_since_ <= started &&
            elections_noted_.load(std::memory_order_acquire) == elections_handled_;
        auto const& r = retention_round_;
        if (r && !r->compacted.contains(me) && log_compacted_through_ >= r->through) {
            // Named behind too, once a snapshot brought it past `through`: it then bounds the cut as any other.
            key = serialize_log_compacted(me, r->entry, state_.commit_lsn);
        } else if (leading && lead_known && retention_plan_ && retention_plan_->gen == leadership_gen_ &&
                   log_compacted_through_ >= retention_plan_->through) {
            // Named as this log, compacted, now sees them: a member that the log brought past `through` meanwhile
            // isn't behind any more, and says it compacted, as every other member.
            auto const behind = behind_members_locked(*proposer, positions, members, retention_plan_->through, read);
            // Nor once the members' commits moved past its cut meanwhile: it would reclaim nothing more.
            if (behind && !behind->empty() &&
                retention_plan_->cut > std::max(state_.all_committed_lsn, retention_cut_)) {
                hdr.type = CraftEntryType::CompactThrough;
                key = serialize_compact_through(retention_plan_->through, retention_plan_->cut, *behind);
            }
            retention_plan_.reset(); // replanned if it doesn't commit
            if (key.empty()) {
                next_log_compaction_ = read + std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
            }
        } else if (leading && lead_known && r && !r->cut_applied && !members.empty()) {
            // Complete once every member said it compacted, but the ones still behind. One named behind that is past
            // `through` now got there by a snapshot, or from a log not compacted yet: it says it compacted too. Still
            // behind only on evidence: an index this leadership trusts below `through`, or, silent since the
            // election, the last completed round's (a leader elected mid-round may have sent it the Syncs). A trusted
            // index at or past `through` overrides that. Never
            // this member: it leads, so it holds them.
            auto cut = r->cut;
            bool complete = true;
            for (auto const& m : members) {
                auto const said = r->compacted.find(m);
                if (said != r->compacted.end()) {
                    cut = std::min(cut, said->second);
                    continue;
                }
                auto const p = std::ranges::find(positions, m, &CraftRaftProposer::PeerLogPosition::id);
                bool const trusted = p != positions.end() && peer_index_current_locked(*p, led_for);
                // A return pin isn't one: the snapshot may be from before `through`, and the member may hold the Sync
                // since. Past it, the member compacts for the round and says so.
                bool const still_behind = m != me && r->behind.contains(m) &&
                    (trusted ? p->idx < r->through
                             : was_behind_locked(m, r->through, p == positions.end() ? nullptr : &*p, read));
                if (!still_behind) {
                    complete = false;
                    break;
                }
            }
            if (complete && cut > std::max(retention_cut_, state_.all_committed_lsn)) {
                hdr.type = CraftEntryType::RetentionCut;
                key = serialize_retention_cut(r->entry, cut);
                cut_proposed_ = CutProposed{.round = r->entry, .gen = leadership_gen_};
            }
        }
    }
    if (key.empty()) {
        retention_in_flight_.store(false, std::memory_order_release);
        return;
    }
    detail::detach([](shared< CraftReplDev > self, CraftEntryHeader hdr, std::vector< uint8_t > key) -> async_status {
        // Cleared however the proposal ends, a throw included (detach() swallows it): the next sweep tries again.
        struct clear_in_flight {
            CraftReplDev* dev;
            ~clear_in_flight() { dev->retention_in_flight_.store(false, std::memory_order_release); }
        } const guard{self.get()};
        auto const r =
            co_await self->raft_proposer_->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)},
                                                   sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
        if (!r) {
            auto const what = hdr.type == CraftEntryType::CompactThrough ? "round"
                : hdr.type == CraftEntryType::RetentionCut               ? "cut"
                                                                         : "compaction notice";
            LOGW("retention round: proposing this member's {} failed: {}; tried again", what, r.error().message());
        }
        co_return ok();
    }(shared_from_this(), hdr, std::move(key)));
}

void CraftReplDev::begin_retention_round(int64_t entry, CompactThroughEntry const& round) {
    std::lock_guard lk{state_mu_};
    // Its `through` is a Sync before it in the log.
    if (round.through >= entry) {
        LOGE("retention round at {}: compacting through {}, not before it: ignored", entry, round.through);
        return;
    }
    if (retention_round_ && retention_round_->entry >= entry) return; // replayed
    retention_round_ = RetentionRound{.entry = entry,
                                      .through = round.through,
                                      .cut = round.cut,
                                      .behind = {round.behind.begin(), round.behind.end()},
                                      .compacted = {},
                                      .returned = {},
                                      .since = std::chrono::steady_clock::now(),
                                      .cut_applied = false};
    // A member named behind may have pinned a snapshot already (commit_owner_pin()).
    for (auto const& m : retention_round_->behind)
        if (auto const pin = owner_pins_.find(m); pin != owner_pins_.end() && pin->second.committed)
            retention_round_->returned.emplace(m, pin->second.committed->first);
    retention_plan_.reset();
    LOGI("retention round at {}: every member but {} behind compacts its RAFT log through {}, then the cap may reclaim "
         "up to {}",
         entry, round.behind.size(), round.through, round.cut);
}

void CraftReplDev::note_log_compacted(LogCompactedEntry const& ack) {
    std::lock_guard lk{state_mu_};
    // Past the completed round by a snapshot: no longer known behind. So too once it says it compacted for any round
    // since, the one under way, or one a newer round replaced: either way it took part, and may be anywhere now.
    if (completed_behind_ && ack.round >= completed_behind_->entry) completed_behind_->members.erase(ack.member);
    if (!retention_round_ || retention_round_->entry != ack.round) return; // an earlier round's
    auto const [it, added] = retention_round_->compacted.try_emplace(ack.member, ack.commit_lsn);
    if (!added) it->second = std::max(it->second, ack.commit_lsn);
}

void CraftReplDev::apply_retention_cut(int64_t round, int64_t cut) {
    // Into HomeStore: outside the lock.
    std::optional< craft::peer_id_t > me;
    bool leading = false;
    if (raft_proposer_) {
        me = raft_proposer_->my_id();
        leading = raft_proposer_->is_leader();
    }
    {
        std::lock_guard lk{state_mu_};
        if (retention_round_ && retention_round_->entry == round && !retention_round_->cut_applied) {
            retention_round_->cut_applied = true;
            CompletedBehind done{.entry = retention_round_->entry,
                                 .through = retention_round_->through,
                                 .cut = cut,
                                 .members = {},
                                 .gen = leadership_gen_,
                                 .at = std::chrono::steady_clock::now()};
            // Nor one that pinned a snapshot, before the round or during it: it was back, wherever its W.
            for (auto const& m : retention_round_->behind)
                if (!retention_round_->compacted.contains(m) && !retention_round_->returned.contains(m))
                    done.members.insert(m);
            // The leader took this member as behind, yet it commits the cut, with no snapshot past the round: from a
            // log compacted past it, or a reply the leader read late (its index trails the member's own). In the latter
            // the other logs may not hold the slots it lacks above its commit_lsn, and no snapshot comes: a partition
            // move rebuilds it.
            if (me && done.members.contains(*me) && installed_through_ < retention_round_->through)
                LOGE("retention round at {} complete, naming this member behind its RAFT index {}: past it now "
                     "(commit_lsn {}), it may lack slots the others reclaim; if reads fail, move this partition",
                     round, retention_round_->through, state_.commit_lsn);
            // Only the leader that proposed the cut keeps it, in the leadership it proposed it in: a follower's may
            // lack what cleared a member (an install, an image a restart replays under), and it would exempt that
            // member once it leads; a leader elected before applying an earlier leader's cut didn't place the members
            // itself.
            if (leading && cut_proposed_ && cut_proposed_->round == round && cut_proposed_->gen == leadership_gen_) {
                completed_behind_ = std::move(done);
            } else {
                completed_behind_.reset();
            }
        }
        if (cut <= retention_cut_) return;
        LOGW("retention round at {} complete: the cap may reclaim up to {}, past members that get a snapshot once back",
             round, cut);
        retention_cut_ = cut;
    }
    request_reclaim(false);
}

int64_t CraftReplDev::retention_cut() const {
    std::lock_guard lk{state_mu_};
    return retention_cut_;
}

// The joiner's side of the reclaim (resync-plan step 1). Asked for by the move, not run every interval: each compaction
// forces two checkpoints, and only a member a move adds replays the log from its start; a member that was in the group
// holds the reclaim (all_committed_lsn) until it has the slots, unless the cap reclaims past it, and then the cap's own
// compaction puts it behind the log.
bool CraftReplDev::log_ready_for_joiner(craft::peer_id_t const& joiner) {
    std::lock_guard lk{state_mu_};
    if (trimmed_for_ == joiner) return true;
    if (!joiner_trim_target_locked()) {
        trim_for_.reset();
        return true;
    }
    if (trim_for_ != joiner) {
        trim_for_ = joiner;
        trim_frontier_ = *joiner_trim_target_locked();
        LOGI("member {} joins: compacting the RAFT log through its newest Sync first (journals reclaimed through {}), "
             "so that it gets a snapshot rather than the log",
             boost::uuids::to_string(joiner), reclaimed_upto_);
    }
    return false;
}

void CraftReplDev::forget_joiner(craft::peer_id_t const& joiner) {
    std::lock_guard lk{state_mu_};
    if (trimmed_for_ == joiner) trimmed_for_.reset();
    if (trim_for_ == joiner) trim_for_.reset();
    joining_.erase(joiner);
}

void CraftReplDev::note_joining(craft::peer_id_t const& joiner) {
    std::lock_guard lk{state_mu_};
    joining_.insert_or_assign(joiner, std::chrono::steady_clock::now());
}

std::optional< craft::peer_id_t > CraftReplDev::joining_outside(std::vector< craft::peer_id_t > const& members,
                                                                std::chrono::steady_clock::time_point observed) {
    auto const timeout = std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_retain_timeout_s)};
    auto const now = std::chrono::steady_clock::now();
    std::lock_guard lk{state_mu_};
    std::optional< craft::peer_id_t > outside;
    for (auto it = joining_.begin(); it != joining_.end();) {
        bool const in_config = std::find(members.begin(), members.end(), it->first) != members.end();
        if ((in_config && it->second < observed) || (timeout.count() > 0 && now - it->second > timeout)) {
            it = joining_.erase(it);
            continue;
        }
        if (in_config) { // noted after the list was read: kept, and not counted against it
            ++it;
            continue;
        }
        if (!outside) outside = it->first;
        ++it;
    }
    return outside;
}

// Through the newest Sync, not the first at or above the reclaim: the reclaim goes on after the move adds its member
// (it follows the client's all_committed_lsn, which each write raises), so a joiner replaying a Sync the journals hold
// now may find its slots reclaimed by the time it asks for them. A move that found nothing reclaimed yet would race it
// the same way. Through the newest, the joiner replays only the Syncs proposed after the snapshot. A member a few
// appends short of it holds the compaction there (claim_joiner_trim()), rather than getting a snapshot: the joiner
// replays those few Syncs too.
//
// The marks are this process's: the entries applied before a restart aren't replayed, so their Syncs left no mark.
// Those are at or below the last entry applied then, or the last one the image held pending (applied_before_restart_),
// which the compaction reaches too.
//
// A pinned snapshot holds the compaction at the pin, and the joiner isn't held for the rest: the pin keeps every
// journal's slots above its W, which the Syncs past the pin name, and a pin left by a former leader's transfer goes
// only at craft_retain_timeout_s.
std::optional< int64_t > CraftReplDev::joiner_trim_target_locked() {
    auto through = std::max(sync_marks_.empty() ? int64_t{-1} : sync_marks_.back().raft_idx, applied_before_restart_);
    if (!retain_pins_.empty()) through = std::min(through, retain_pins_.begin()->first.first);
    if (through < 1 || through <= log_compacted_through_) return std::nullopt;
    return through;
}

std::optional< int64_t > CraftReplDev::claim_joiner_trim(CraftRaftProposer& proposer,
                                                         std::chrono::steady_clock::time_point now) {
    auto const started = std::chrono::steady_clock::now(); // `now` may be a test's
    auto const interval = std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
    auto const due_locked = [this, now]() -> std::optional< int64_t > {
        if (!trim_for_ || log_compaction_claimed_ >= 0 || now < next_log_compaction_) return std::nullopt;
        return joiner_trim_target_locked();
    };
    {
        std::lock_guard lk{state_mu_};
        if (!due_locked()) return std::nullopt;
    }
    // Into HomeStore: outside the lock, as claim_log_compaction() reads them.
    auto const log_idx = proposer.last_log_index();
    auto const positions = proposer.peer_log_positions();
    auto const read = now + (std::chrono::steady_clock::now() - started);
    std::lock_guard lk{state_mu_};
    auto const target = due_locked(); // again: a claim, or a snapshot pinned, meanwhile
    if (!target) return std::nullopt;
    if (led_since_ == std::chrono::steady_clock::time_point{}) {
        led_since_ = now;
        elected_log_idx_ = log_idx;
    }
    // The members are waited for up to the frontier the move began with, not the target: under steady writes the
    // target is a newer Sync at each try, and a member a Sync behind it, replying, would hold the move forever. A
    // compaction since (the cap's) past the frontier made it moot: the target now is the new one.
    if (trim_frontier_ <= log_compacted_through_) trim_frontier_ = *target;
    auto const frontier = std::min(trim_frontier_, *target); // a snapshot pinned since bounds both
    // In microseconds, as since_reply is (claim_log_compaction()).
    auto const led_for = std::chrono::duration_cast< std::chrono::microseconds >(read - led_since_);
    auto through = *target;
    std::string passed;
    bool wait = false;
    bool unmoved = false; // a member waited for only because this leadership hasn't moved its index
    for (auto const& p : positions) {
        if (p.id == *trim_for_) continue;
        // Only an index of this leadership counts as past the frontier (claim_log_compaction()): one of an earlier
        // leadership, a late vote reply making it look fresh, may be of entries since lost.
        bool const current = peer_index_current_locked(p, led_for);
        if (current && p.idx >= frontier) {
            through = std::min(through, p.idx); // the joiner replays a few more entries; the member needs no snapshot
            continue;
        }
        if (p.since_reply <= interval) { // replaying, or not appended to since the election: waited for
            wait = true;
            unmoved |= !current;
            continue;
        }
        if (led_for < interval) { // silent, or not heard from since the election only
            wait = true;
            continue;
        }
        passed += (passed.empty() ? "" : ", ") + boost::uuids::to_string(p.id);
    }
    if (wait) {
        // The leadership notice may come after the members took nuraft's election entry: on an idle partition no
        // append would move their indexes again. An entry that changes nothing does, once an interval at most.
        if (unmoved && now >= next_index_nudge_) {
            index_nudge_due_ = true;
            next_index_nudge_ = now + interval;
        }
        return std::nullopt;
    }
    log_compaction_claimed_ = through;
    trim_claimed_for_ = *trim_for_;
    trim_claimed_gen_ = leadership_gen_;
    LOGI("compacting the RAFT log through {} (newest Sync {}, journals reclaimed through {}) for joining member {}{}",
         through, *target, reclaimed_upto_, boost::uuids::to_string(*trim_for_),
         passed.empty() ? std::string{} : fmt::format("; silent members {} behind it get a snapshot too", passed));
    return through;
}

void CraftReplDev::log_compaction_done(int64_t through, bool done, std::chrono::steady_clock::time_point now) {
    std::lock_guard lk{state_mu_};
    // The joiner the claim was for, under the leadership that claimed it: a move asking meanwhile (trim_for_ another
    // member's) may need the Syncs committed since, and a new leadership forgot the claim's joiner.
    if (auto const joiner = std::exchange(trim_claimed_for_, std::nullopt);
        joiner && done && trim_claimed_gen_ == leadership_gen_) {
        trimmed_for_ = joiner;
        if (trim_for_ == joiner) trim_for_.reset();
    }
    log_compaction_claimed_ = -1;
    next_log_compaction_ = now + std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
    log_compaction_ran_through_ = std::max(log_compaction_ran_through_, through);
    if (done) log_compacted_through_ = std::max(log_compacted_through_, through);
}

bool CraftReplDev::take_index_nudge() {
    std::lock_guard lk{state_mu_};
    return std::exchange(index_nudge_due_, false);
}

void CraftReplDev::drop_log_compaction(std::chrono::steady_clock::time_point now) {
    std::lock_guard lk{state_mu_};
    trim_claimed_for_.reset();
    log_compaction_claimed_ = -1;
    next_log_compaction_ = now + std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
}

bool CraftReplDev::log_compacted_past(int64_t raft_idx) const {
    std::lock_guard lk{state_mu_};
    return std::max(log_compaction_ran_through_, log_compaction_claimed_) > raft_idx;
}

// ─── Leader pre-resolution (S5 / SDSTOR-22907) ────────────────────────────────
//
// candidates is the union of missing_lsns_ ∩ [0, upto] and (last_append_lsn, upto] minus empty_lsns_.
//
// A slot written here is recorded the way write() records one: erased from missing_lsns_, last_append_lsn
// advanced, and any gap below it marked missing. So applying the entry doesn't mark it missing again, and
// fetch_data serves it (C2a). Each write claims its slot first, so write() and apply catch-up never journal it
// too; a slot with a write already in flight is left unresolved (H1). A slot at or below an applied
// SyncRSCommitLSN is never voted Empty: that entry already settled it as present (C2b).

async_result< CraftReplDev::PreResolution >
CraftReplDev::pre_resolve_slots(int64_t upto, uint64_t term,
                                std::optional< std::vector< craft::peer_id_t > > counted_lackers,
                                std::function< bool() > const& expired) {
    auto self = shared_from_this();
    // At login no usable reply means no quorum, not an unwired fetcher.
    auto const no_evidence = counted_lackers ? craft::make_error_condition(craft::craft_error::NO_QUORUM)
                                             : std::make_error_condition(std::errc::not_supported);
    std::vector< int64_t > candidates;
    {
        std::lock_guard lk{state_mu_};
        // Same guard shape as write()'s own k_max_ooo_gap check: upto will eventually
        // carry client/RAFT-controlled wire input (SDSTOR-22908), so it must be bounded against
        // last_append_lsn before it drives candidates' size or either loop below.
        static constexpr int64_t k_max_pre_resolve_gap = 1'000'000;
        if (upto > INT64_MAX - k_max_pre_resolve_gap) {
            LOGW("pre_resolve_slots rejected: upto={} exceeds safe LSN range", upto);
            co_return std::unexpected(make_error_condition(std::errc::invalid_argument));
        }
        if (upto - state_.last_append_lsn > k_max_pre_resolve_gap) {
            LOGW("pre_resolve_slots rejected: upto={} too far ahead of last_append_lsn={}", upto,
                 state_.last_append_lsn);
            co_return std::unexpected(make_error_condition(std::errc::value_too_large));
        }
        if (!session_current_locked(term)) {
            LOGW("pre_resolve_slots: term moved past the caller's ({} -> {}) -- abandoning upto={}", term, state_.term,
                 upto);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        candidates.reserve(missing_lsns_.size() +
                           static_cast< size_t >(std::max< int64_t >(0, upto - state_.last_append_lsn)));
        // missing_lsns_ is ordered, so once an entry exceeds upto every remaining entry does too --
        // stop instead of scanning the rest of the set.
        for (int64_t lsn : missing_lsns_) {
            if (lsn > upto) break;
            candidates.push_back(lsn);
        }
        for (int64_t lsn = state_.last_append_lsn + 1; lsn <= upto; ++lsn) {
            if (!empty_lsns_.contains(lsn)) candidates.push_back(lsn);
        }
    }
    if (candidates.empty()) co_return PreResolution{};

    if (peer_fetcher_ == nullptr || raft_proposer_ == nullptr) {
        LOGW("pre_resolve_slots: {} slot(s) <= {} unresolved but peer_fetcher_/raft_proposer_ not wired -- "
             "refusing to resolve",
             candidates.size(), upto);
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    if (!leading_here()) {
        LOGW("pre_resolve_slots: not leader -- refusing to resolve upto={}", upto);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    }

    auto responses = co_await peer_fetcher_->fetch_from_quorum(candidates, peer_fetch_timeout_ms_);
    if (!responses) {
        LOGE("pre_resolve_slots: fetch_from_quorum failed: {}", responses.error().message());
        co_return std::unexpected(responses.error());
    }

    // Checked again: leadership or the session may have changed during the fetch -- bail before any
    // local write rather than journal under a stale term.
    if (!leading_here()) {
        LOGW("pre_resolve_slots: lost leadership during quorum fetch -- abandoning upto={}", upto);
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    }
    // At or below settled_floor, an applied (or this leader's committed) SyncRSCommitLSN already settled every
    // slot, so one this leader still lacks there was settled present and never gets a fresh Empty (C2b).
    int64_t settled_floor;
    {
        std::lock_guard lk{state_mu_};
        if (!session_current_locked(term)) {
            LOGW("pre_resolve_slots: term changed during quorum fetch ({} -> {}) -- abandoning upto={}", term,
                 state_.term, upto);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        settled_floor = std::max(applied_sync_lsn_, last_proposed_sync_lsn_);
    }
    if (responses->empty()) {
        LOGE("pre_resolve_slots: fetch_from_quorum returned zero responding members for {} candidate(s)",
             candidates.size());
        co_return std::unexpected(no_evidence);
    }

    // Empty beats data even across members, regardless of response order: seeing Empty for an lsn purges
    // any data an earlier-processed member already reported for it (data-then-empty order), and the guard
    // on the emplace below blocks a later member's stale data from being (re-)inserted once an earlier
    // member has already verdicted the same lsn Empty (empty-then-data order).
    std::unordered_map< int64_t, JournalSlot* > data_by_lsn;
    data_by_lsn.reserve(candidates.size());
    std::unordered_set< int64_t > empty_by_quorum;
    empty_by_quorum.reserve(candidates.size());
    // Only distinct voters other than this leader, and at login only quiesced ones, count toward quorum-lacks evidence;
    // any other reply still contributes its slots (VoterTally).
    VoterTally tally{"pre_resolve_slots", raft_proposer_->my_id(), raft_proposer_->voters(),
                     std::move(counted_lackers)};
    int valid_member_count = 0; // usable replies, counted or not
    for (auto& reply : *responses) {
        if (auto bad_lsn = validate_fetch_response(candidates, reply.slots); bad_lsn) {
            // Reject only this member's response, not the whole quorum fetch -- a broadcast should
            // tolerate one misbehaving member without losing legitimate evidence from the rest.
            LOGW("pre_resolve_slots: a quorum member's response named lsn={} not requested (or duplicated) -- "
                 "discarding that member's entire reply",
                 *bad_lsn);
            continue;
        }
        if (tally.add(reply.member) == VoterTally::Reply::drop) continue;
        ++valid_member_count;
        // A slot a login dropped, from a member that missed it: the member doesn't hold a live one, so it lacks it.
        erase_login_dropped(reply.slots, "pre_resolve_slots");
        for (auto& slot : reply.slots) {
            if (slot.is_empty) {
                empty_by_quorum.insert(slot.lsn);
                data_by_lsn.erase(slot.lsn);
                continue;
            }
            if (empty_by_quorum.contains(slot.lsn)) continue;
            // The first copy counts as presence either way; a later one replaces it only if the first can't be
            // installed (no bytes, or bytes that don't match its checksums) and this one can: one member's bad copy
            // mustn't hide another's good one.
            auto [it, inserted] = data_by_lsn.emplace(slot.lsn, &slot);
            if (!inserted && !carries_payload(*it->second, lba_size_) && carries_payload(slot, lba_size_))
                it->second = &slot;
        }
    }
    if (valid_member_count == 0) {
        // No usable reply (every one malformed or this member's own). Fail closed rather than
        // falling through to mint an Empty verdict for every candidate with nothing behind it.
        LOGE("pre_resolve_slots: none of {} reply(ies) is usable -- no trustworthy evidence for {} candidate(s)",
             responses->size(), candidates.size());
        co_return std::unexpected(no_evidence);
    }

    // Every candidate is a slot this leader lacks, so it counts itself among the members lacking it. Unless it is a
    // pending joiner, whose lack is no evidence (pending_joiner()): it hands leadership off, and meanwhile issues none.
    bool const self_pending = pending_joiner();
    bool const quorum_lacks = !self_pending && tally.has_quorum();
    if (self_pending) {
        LOGW("pre_resolve_slots: this leader is a joiner still catching up -- no fresh Empty verdicts");
    } else if (!quorum_lacks) {
        LOGW("pre_resolve_slots: {} distinct voter(s) + self < quorum {} -- no fresh Empty verdicts", tally.counted(),
             tally.quorum_size());
    }

    auto const term_changed = [this, term] {
        std::lock_guard lk{state_mu_};
        return !session_current_locked(term);
    };

    PreResolution result;
    size_t capped = 0; // slots left unresolved by the missing_lsns_ cap
    for (int64_t lsn : candidates) {
        // A responder's Empty was already committed, so it wins over anything local.
        if (empty_by_quorum.contains(lsn)) {
            result.empty_slots.push_back(lsn);
            continue;
        }
        auto it = data_by_lsn.find(lsn);
        if (it == data_by_lsn.end()) {
            // Checked now, not before the fetch: a write() in flight owns the slot, and one that finished means
            // this leader holds it rather than lacking it.
            SlotClaim local;
            {
                std::lock_guard lk{state_mu_};
                local = peek_slot_write_locked(lsn);
            }
            if (local == SlotClaim::in_flight) {
                result.unresolved.push_back(lsn);
            } else if (local == SlotClaim::claimed) {
                // No responding member reported data or Empty: Empty only on quorum-lacks evidence, and only
                // above what an applied entry already settled.
                (quorum_lacks && lsn > settled_floor ? result.empty_slots : result.unresolved).push_back(lsn);
            }
            continue; // held: this leader has it now
        }
        JournalSlot* slot = it->second;
        SlotClaim claim{};
        bool at_capacity;
        {
            std::lock_guard lk{state_mu_};
            // A failed write above continues without a term check; claiming here would block the new session's
            // own write to this slot.
            if (!session_current_locked(term)) {
                LOGW("pre_resolve_slots: term changed mid-resolution -- abandoning at lsn={}", lsn);
                co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
            }
            // A login past its deadline starts no more slot I/O, because a long catch-up would keep its fence up (and
            // the owner out) long after the caller gave up; it aborts instead. The I/O in progress finishes.
            if (expired && expired()) {
                LOGW("pre_resolve_slots: login deadline passed -- abandoning at lsn={}", lsn);
                co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
            }
            // Same cap write() enforces: journaling this slot would open a gap past it.
            at_capacity = missing_at_capacity_locked(lsn);
            if (!at_capacity) claim = claim_slot_write_locked(lsn);
        }
        if (at_capacity) {
            result.unresolved.push_back(lsn);
            ++capped;
            continue;
        }
        if (claim == SlotClaim::in_flight) result.unresolved.push_back(lsn); // a write() in flight owns the slot
        if (claim != SlotClaim::claimed) continue;                           // held: it landed meanwhile
        SlotWriteClaim const release{this, lsn};
        // Same alloc -> write_slot -> blkid-guarded cleanup-on-failure pattern as
        // apply_sync_rs_commit_lsn's own catch-up loop -- see its comments for the HS_DATA_LINKED
        // rationale this mirrors.
        homestore::multi_blk_id blkid{};
        bool blkid_allocated = false;
        if (!carries_payload(*slot, lba_size_)) {
            LOGW("pre_resolve_slots: lsn={} fetched without its payload, or not matching its checksums ({} of {} "
                 "bytes) -- leaving as unresolved",
                 slot->lsn, slot->data.size, slot->len_bytes);
            result.unresolved.push_back(slot->lsn);
            continue;
        }
        if (!slot->all_zeros) {
            auto alloc_res = co_await journal_->alloc_write_data(slot->data, slot->len_bytes);
            if (!alloc_res) {
                LOGE("pre_resolve_slots: alloc_write_data failed lsn={}: {} -- leaving as unresolved", slot->lsn,
                     alloc_res.error().message());
                result.unresolved.push_back(slot->lsn);
                continue;
            }
            blkid = *alloc_res;
            blkid_allocated = true;
        }
        // Each slot's IO is another await: a new session must never see this one's slots journalled, nor
        // missing_lsns_ touched. Nothing references blkid yet, so it's safe to free here.
        if (term_changed()) {
            if (blkid_allocated) {
                if (auto fr = co_await journal_->free_data(blkid); !fr)
                    LOGE("pre_resolve_slots: free_data failed lsn={}: {}", slot->lsn, fr.error().message());
            }
            LOGW("pre_resolve_slots: term changed mid-resolution -- abandoning at lsn={}", slot->lsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        // At the term it was written at, not this session's: a requester can still tell a slot a login dropped.
        auto res = co_await journal_->write_slot(slot->lsn, slot->term, slot->lba_off_bytes, slot->len_bytes, blkid,
                                                 slot->all_zeros, slot->csums);
        if (!res) {
            LOGE("pre_resolve_slots: write_slot failed lsn={}: {} -- leaving as unresolved", slot->lsn,
                 res.error().message());
            if (res.error() == std::errc::timed_out) { // as in write()
                fault();
                co_return std::unexpected(res.error());
            }
            if (blkid_allocated) {
                if (auto fr = co_await journal_->free_data(blkid); !fr)
                    LOGE("pre_resolve_slots: free_data failed after write_slot failure lsn={}: {}", slot->lsn,
                         fr.error().message());
            }
            result.unresolved.push_back(slot->lsn);
            continue;
        }
        if (blkid_allocated) { // as in write()
            if (auto r = journal_->commit_data(blkid, /* recovering = */ false); !r) {
                fault();
                co_return std::unexpected(r.error());
            }
        }
        bool dropped = false;
        bool voided = false;
        bool fenced = false;
        {
            // As in write()'s post-flight: a fill a committed login dropped frees its own blocks, a voided one too, and
            // any other is published, even if a login fenced the round meanwhile. The round stops either way.
            std::lock_guard lk{state_mu_};
            if (truncated_in_flight_.contains(slot->lsn)) {
                dropped = true;
            } else if (empty_lsns_.contains(slot->lsn)) {
                // An Empty verdict applied during write_slot found the slot still missing, so it freed nothing and had
                // no entry to retire.
                voided = true;
            } else {
                missing_lsns_.erase(slot->lsn);
                // Live over an install-voided record. Persisted with the next image; a restart before that only
                // fetches it again.
                if (durable_.install_voided.erase(slot->lsn) > 0) unvoided_unsaved_.insert(slot->lsn);
                // Record a slot filled above the frontier the way write() does (C2a).
                for (int64_t gap = state_.last_append_lsn + 1; gap < slot->lsn; ++gap)
                    if (!empty_lsns_.contains(gap)) missing_lsns_.insert(gap);
                state_.last_append_lsn = std::max(state_.last_append_lsn, slot->lsn);
                // Readable like a write()'s slot until commit indexes it. A later Empty verdict finds the slot
                // present and retires this entry.
                populate_overlay_from_slot(slot->lsn, *slot, blkid);
                if (blkid_allocated) note_journal_blocks_locked(slot->lsn, blkid);
            }
            fenced = !session_current_locked(term);
        }
        // Freed while the claim is still held, so no other writer can journal the slot in between.
        if ((dropped || voided) && blkid_allocated) co_await free_once_durable(slot->lsn, blkid);
        if (dropped || fenced) {
            LOGW("pre_resolve_slots: term changed during write_slot -- abandoning at lsn={}", slot->lsn);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
    }
    if (capped > 0)
        LOGW("pre_resolve_slots: missing_lsns_ at capacity -- left {} slot(s) above the frontier unresolved", capped);
    co_return result;
}

// ─── RAFT apply helpers (S5 implements) ──────────────────────────────────────
//
// A SyncRSCommitLSN applies in two halves: install_sync_rs_commit_lsn() changes its state at commit (on_commit), and
// finish_sync_rs_commit_lsn() does its I/O when the apply queue reaches it.
//
// apply_sync_rs_commit_lsn (22886): empty_slots is range-checked against rs_commit_lsn first -- the only
// all-or-nothing gate on this apply. SyncRSCommitLSN verdicts are only ever defined for slots the leader
// pre-resolved up to rs_commit_lsn (S5). client_token is NOT checked against the current session. Past the
// range check, every step is best-effort
// forward progress: empty_slots are reconciled and the newly-spanned range is marked missing, the catch-up runner
// (request_catch_up()) fills in what it can from a peer, and last_append_lsn advances regardless of whether catch-up
// fully succeeded: a Sync only ever raises it (only a login's truncation lowers it). commit_lsn is different:
// it's the local contiguous prefix (CRAFT-Design), so it only advances up to the first still-unresolved Missing slot,
// skipping over Empty ones, even though rs_commit_lsn itself is a watermark the whole replica set already agreed on.
// A peer's fetch_range response gets its own all-or-nothing check (validate_range_response): unlike the range check
// above, this one can't gate the whole apply (gap marking and last_append_lsn already advanced by the time the
// response arrives), so a malformed response is instead treated exactly like a failed fetch.

result< std::vector< int64_t > > CraftReplDev::install_sync_rs_commit_lsn(int64_t rs_commit_lsn,
                                                                          std::vector< int64_t > const& empty_slots,
                                                                          bool& fault_pending) {
    // Validated before any state is touched -- an out-of-range verdict means the entry itself cannot be
    // trusted, not that this one slot should be skipped, so it gates the entire apply.
    for (int64_t lsn : empty_slots) {
        if (lsn < 0 || lsn > rs_commit_lsn) {
            LOGE("apply_sync_rs_commit_lsn: empty_slots lsn={} out of range [0, {}] -- rejecting entire apply", lsn,
                 rs_commit_lsn);
            return std::unexpected(make_error_condition(volume_error::INVALID_ENTRY));
        }
    }

    std::unordered_set< int64_t > to_free;
    std::lock_guard lk{state_mu_};
    // The entry's client_token is NOT gated against state_.client_token. Per the login sequence (CRAFT-Design),
    // SyncRSCommitLSN applies BEFORE InternalLogin (which sets state_.client_token), so an equality-fence
    // here would veto the very entry that carries login's own Empty verdicts,
    // and would also veto every post-restart watchdog SyncRSCommitLSN, since state_ is
    // in-memory-only and client_token resets to 0 across a restart. craft_client's reference
    // (MemCraftReplica::cold_apply_sync) discards the parameter outright for the same reason.
    // Exclusivity comes from RAFT's commit ordering plus the term fence every other IO already
    // checks (see apply_internal_login's header comment), not from an equality check here.

    // A verdict can't void a slot this replica already applied to its index, or one a running commit_impl() has
    // started indexing: freeing it would leave the index pointing at free blocks.
    for (int64_t lsn : empty_slots) {
        if (lsn <= std::max(state_.commit_lsn, indexing_lsn_) && !empty_lsns_.contains(lsn)) {
            LOGE("apply_sync_rs_commit_lsn: Empty verdict for lsn={} at or below commit_lsn={} (indexing_lsn={}) "
                 "-- faulting the partition rather than freeing indexed blocks",
                 lsn, state_.commit_lsn, indexing_lsn_);
            // Its caller marks the record (fault()) once its locks are released: the mark is a synchronous meta-blk
            // write, which every op waiting for state_mu_ would wait for too.
            faulted_.store(true, std::memory_order_release);
            fault_pending = true;
            return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
    }
    applied_sync_lsn_ = std::max(applied_sync_lsn_, rs_commit_lsn);

    for (int64_t lsn : empty_slots) {
        bool const was_missing = missing_lsns_.erase(lsn) > 0;
        if (!was_missing && lsn <= state_.last_append_lsn && !empty_lsns_.contains(lsn)) { to_free.insert(lsn); }
    }
    empty_lsns_.insert(empty_slots.begin(), empty_slots.end());

    // Everything newly spanned by this advance that isn't Empty-verdicted is a gap until catch-up
    // resolves it -- same idiom write() uses for gaps opened by an out-of-order dlsn.
    for (int64_t lsn = state_.last_append_lsn + 1; lsn <= rs_commit_lsn; ++lsn) {
        if (!empty_lsns_.contains(lsn)) missing_lsns_.insert(lsn);
    }
    state_.last_append_lsn = std::max(state_.last_append_lsn, rs_commit_lsn);

    // The image takes the verdicts and the watermark now, with the state change: every block a verdict voids, here or
    // by a write or fill it beats, is freed only once an image holding the verdict is durable (free_once_durable()). It
    // keeps them as long as empty_lsns_ does. Without a store nothing is persisted. ponytail: every verdict for the
    // partition's lifetime, in memory and in the image; prune below the client's acknowledged commit if Empty verdicts
    // ever pile up.
    if (state_store_) durable_.empty_lsns.insert(empty_slots.begin(), empty_slots.end());
    durable_.sync_watermark = std::max(durable_.sync_watermark, rs_commit_lsn);

    // The voided slots stop being readable now, not once their blocks are freed: commit never retires their overlay
    // entries, since its advance steps over Empty slots.
    for (int64_t lsn : to_free)
        retire_overlay_slot(lsn);
    awaiting_free_.insert(to_free.begin(), to_free.end());
    return std::vector< int64_t >(to_free.begin(), to_free.end());
}

async_status CraftReplDev::finish_sync_rs_commit_lsn(int64_t rs_commit_lsn, uint64_t client_token,
                                                     std::vector< int64_t > to_free) {
    // Lives in the coroutine frame across every co_await below, so the device outlives the apply even if every
    // external owner drops it mid-apply (drain_apply() holds one too). Requires a shared_ptr-owned CraftReplDev.
    auto self = shared_from_this();

    // The verdicts are durable before any of their blocks is freed (free_once_durable() says why): one persist for them
    // all.
    if (!to_free.empty()) {
        if (auto r = co_await persist_state(); !r) {
            LOGE("apply_sync_rs_commit_lsn: verdicts not durable: {} -- leaking {} voided slot(s) rather than risk "
                 "freeing them twice",
                 r.error().message(), to_free.size());
        } else {
            co_await free_slots(to_free, "apply_sync_rs_commit_lsn");
        }
        {
            // Released whether their free worked or not: a slot whose free failed is leaked on purpose. Most failures
            // are records a retry can't read either (corrupt, truncated, or a failing device), and holding the slot
            // would stop the reclaim for good.
            // ponytail: a leak is only logged; keep the failed lsns in the image and retry them if leaks ever matter.
            std::lock_guard lk{state_mu_};
            for (int64_t lsn : to_free) {
                if (auto it = awaiting_free_.find(lsn); it != awaiting_free_.end()) awaiting_free_.erase(it);
            }
        }
        request_reclaim(); // the reclaim may pass them now
    }

    // The slots still missing at or below the watermark are the runner's, so a slow peer holds back no entry queued
    // behind this one. With a peer that answers at once the runner has filled them by the time this returns.
    request_catch_up(rs_commit_lsn);
    // A runner started inline (a backend without reactors, see CraftJournalBackend::spawn()) may have faulted the
    // partition before returning (a fill whose journal write timed out), and one on a reactor may have by now. Nothing
    // more is indexed then, because the index must stay as the fault left it, the fills made before the
    // fault included; and the apply fails, as it did when it ran the catch-up itself.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGE("apply_sync_rs_commit_lsn: the partition faulted during catch-up -- rs_commit_lsn={} not applied",
             rs_commit_lsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }

    // commit_lsn (CRAFT-Design) is the LOCAL CONTIGUOUS prefix, distinct from rs_commit_lsn (the
    // replica-set-wide watermark RAFT already agreed on): it must skip over Empty slots but never
    // advance past an unresolved Missing one, even if catch-up above left holes below rs_commit_lsn.
    // Mirrors craft_client's reference MemCraftReplica::apply_up_to. It goes through commit_impl(), like
    // every other advance, so each slot it steps over reaches the index (and the checkpoint cadence).
    if (auto r = co_await advance_commit_for_sync(rs_commit_lsn); !r) co_return r; // faulted while it waited
    LOGT("apply_sync_rs_commit_lsn ok rs_commit_lsn={} client_token={}", rs_commit_lsn, client_token);
    co_return ok();
}

async_status CraftReplDev::apply_sync_rs_commit_lsn(int64_t rs_commit_lsn, uint64_t client_token,
                                                    std::vector< int64_t > empty_slots) {
    bool fault_pending = false;
    auto to_free = install_sync_rs_commit_lsn(rs_commit_lsn, empty_slots, fault_pending);
    if (!to_free) {
        if (fault_pending) fault(); // marks the record, outside the lock
        co_return std::unexpected(to_free.error());
    }
    co_return co_await finish_sync_rs_commit_lsn(rs_commit_lsn, client_token, std::move(*to_free));
}

// ─── follower catch-up (docs/craft/resync.md §4.3) ───────────────────────────

void CraftReplDev::request_catch_up(int64_t target) {
#ifdef _PRERELEASE
    if (test_hold_catch_up.load(std::memory_order_acquire)) {
        LOGI("catch-up: held by the test (target {})", target);
        return;
    }
#endif
    {
        std::lock_guard lk{state_mu_};
        // A target raised during a backoff gets a fresh failed-pass budget, as one raised during a pass does
        // (run_catch_up()), but not a shorter backoff: Syncs keep committing while a peer is down.
        if (target > catch_up_target_ && catch_up_retry_at_) catch_up_failed_passes_ = 0;
        catch_up_target_ = std::max(catch_up_target_, target);
        // An active runner takes the raised target before it stops, and a pending retry starts with it. A Sync doesn't
        // cut a backoff short, because Syncs keep committing while a peer is down.
        if (catch_up_stopped_ || catch_up_held_ || catch_up_running_ || catch_up_retry_at_ ||
            faulted_.load(std::memory_order_acquire))
            return;
        // Nothing to fetch and no indexing a runner gave up on: nothing to do.
        if ((missing_lsns_.empty() || *missing_lsns_.begin() > catch_up_target_) && !catch_up_index_pending_) return;
        catch_up_running_ = true;
        // Started from idle by a new Sync: a fresh retry budget, and a responder's reclaim floor is asked again,
        // because this run may reach a different one.
        catch_up_failed_passes_ = 0;
        catch_up_backoff_ = k_catch_up_min_backoff;
        catch_up_reclaimed_below_ = -1;
    }
    start_catch_up_runner();
}

void CraftReplDev::start_catch_up_runner() {
    // catch_up_running_ is already set. A spawn that throws (no worker reactor, say), or a runner that throws past its
    // own handlers (an allocation), must clear it, or no runner would start again and stop() would wait for one that
    // never ends.
    auto run = [](std::shared_ptr< CraftReplDev > self) -> sisl::async::task< void > {
        try {
            co_await self->run_catch_up();
        } catch (std::exception const& e) {
            LOGE("catch-up: the runner threw: {} -- left for the next SyncRSCommitLSN", e.what());
            self->abandon_catch_up_run();
        } catch (...) {
            LOGE("catch-up: the runner threw -- left for the next SyncRSCommitLSN");
            self->abandon_catch_up_run();
        }
    };
    try {
        if (journal_->spawn([self = shared_from_this(), run] { detail::detach(run(self)); })) return;
    } catch (...) {
        LOGE("catch-up: starting the runner failed -- left for the next SyncRSCommitLSN");
        abandon_catch_up_run();
        return;
    }
    // The backend couldn't start it off this reactor: a retry due now, which HomeBlocks' sweep starts from another
    // reactor (retry_catch_up()). Not a failed pass: nothing was fetched.
    LOGD("catch-up: no reactor other than the caller's -- the runner starts from the next sweep");
    shared< sisl::async::value_awaitable< bool > > idle;
    {
        std::lock_guard lk{state_mu_};
        if (!catch_up_running_) return;
        catch_up_running_ = false;
        if (!catch_up_stopped_) catch_up_retry_at_ = std::chrono::steady_clock::now();
        idle = std::exchange(catch_up_idle_, nullptr);
    }
    if (idle) idle->complete(true);
}

void CraftReplDev::abandon_catch_up_run() {
    shared< sisl::async::value_awaitable< bool > > idle;
    {
        std::lock_guard lk{state_mu_};
        if (!catch_up_running_) return; // the runner ended normally before it threw
        catch_up_running_ = false;
        idle = std::exchange(catch_up_idle_, nullptr);
    }
    if (idle) idle->complete(true);
}

void CraftReplDev::retry_catch_up(std::chrono::steady_clock::time_point now) {
    {
        std::lock_guard lk{state_mu_};
        if (catch_up_stopped_ || catch_up_held_ || catch_up_running_ || !catch_up_retry_at_ ||
            now < *catch_up_retry_at_)
            return;
        catch_up_retry_at_.reset();
        catch_up_running_ = true;
    }
    start_catch_up_runner();
}

// The one runner: passes over the missing slots up to the target until none is left, the target rising meanwhile
// included. A pass without progress ends it with a retry due a backoff later (retry_catch_up()), or for good after
// k_catch_up_max_failed_passes of them; the next Sync starts it again.
async_status CraftReplDev::run_catch_up() {
    auto self = shared_from_this();                      // a detached runner: holds the device across every co_await
    shared< sisl::async::value_awaitable< bool > > idle; // a stop() waiting for this runner to end
    // The target of the last advance made after seeing no hole left to fetch: the runner ends only after one, because
    // an advance after a pass can stop short (at a slot a client write still owned, which may publish while the
    // advance holds commit_mu_, so the write's own piggybacked commit skips it), and nothing else would retry it.
    std::optional< int64_t > advanced;
    // The commit_lsn the last rerun of the final advance started from (see `rerun` below).
    std::optional< int64_t > rerun_from;
    // Best effort, like the apply's: an exception from the index faults the partition, as one escaping an apply does.
    // Anything thrown is caught, not only std::exception, because one escaping here would end this detached runner
    // with catch_up_running_ still set: no runner would start again, and stop() would wait for it forever.
    // True if the index failed (commit_lsn stopped at a slot it could have indexed), as opposed to a stop at a hole.
    auto const advance = [this](int64_t target) -> sisl::async::task< bool > {
        if (faulted_.load(std::memory_order_acquire)) co_return false;
        bool index_failed = false;
        try {
            co_await advance_commit_for_sync(target, &index_failed);
        } catch (std::exception const& e) {
            LOGE("catch-up: commit advance toward {} threw: {} -- faulting the partition", target, e.what());
            fault();
        } catch (...) {
            LOGE("catch-up: commit advance toward {} threw -- faulting the partition", target);
            fault();
        }
        co_return index_failed;
    };
    for (;;) {
        int64_t target;
        int64_t reclaimed_before;
        std::vector< LsnRange > ranges; // missing slots <= target, as inclusive ranges
        {
            std::lock_guard lk{state_mu_};
            target = catch_up_target_;
            reclaimed_before = catch_up_reclaimed_below_;
            bool const stop = catch_up_stopped_ || catch_up_held_ || faulted_.load(std::memory_order_acquire);
            bool below_floor = false;
            if (!stop) {
                for (int64_t lsn : missing_lsns_) {
                    if (lsn > target) break; // missing_lsns_ is ordered
                    // Past the responder's retention: these need a baseline (snapshot, §4.9), not another fetch.
                    if (lsn < catch_up_reclaimed_below_) {
                        below_floor = true;
                        continue;
                    }
                    if (!ranges.empty() && ranges.back().second + 1 == lsn) {
                        ranges.back().second = lsn;
                    } else {
                        ranges.emplace_back(lsn, lsn);
                    }
                }
            }
            bool const fetchable = !ranges.empty() && peer_fetcher_ != nullptr;
            // The final advance stops at the first hole. If the slot just past commit_lsn isn't missing any more (a
            // client write published it while the advance held commit_mu_, so the write's own piggybacked commit
            // skipped it), nothing else would commit it, so the advance runs again. A slot still missing is left: the
            // write that fills it commits it itself, commit_mu_ being free by then. A rerun that got nowhere isn't
            // repeated, so this can't spin.
            bool const done = !fetchable && advanced && *advanced >= target;
            int64_t const next = state_.commit_lsn + 1;
            bool const rerun = done && next <= std::min(target, state_.last_append_lsn) &&
                !missing_lsns_.contains(next) && rerun_from != state_.commit_lsn;
            if (rerun) rerun_from = state_.commit_lsn;
            // Ended under the lock once nothing is left to fetch and commit_lsn has followed, so a Sync raising the
            // target right now is either seen here or starts a runner of its own after this one.
            if (stop || (done && !rerun)) {
                if (!stop && below_floor)
                    LOGW("catch-up: slots below {} are past the responder's retention -- left missing for baseline "
                         "recovery",
                         catch_up_reclaimed_below_);
                if (!stop && !ranges.empty())
                    LOGW("catch-up: missing slot(s) <= {} but no peer_fetcher_ wired -- leaving as missing", target);
                catch_up_running_ = false;
                idle = std::exchange(catch_up_idle_, nullptr);
                break;
            }
            if (!fetchable) ranges.clear(); // advance commit_lsn, then look again
        }
        size_t resolved = 0;
        if (ranges.empty()) {
            // Nothing left to fetch: the final advance. A stop at a hole left for a baseline ends the runner; an index
            // failure doesn't, because commit_lsn would then wait below the target for the next Sync. It is retried
            // like a pass without progress, with its backoff and failed-pass limit.
            bool const index_failed = co_await advance(target);
            {
                // Recorded for request_catch_up(): with every slot fetched, nothing is missing, so only this says a
                // Sync arriving after the runner gave up must start one again.
                std::lock_guard lk{state_mu_};
                catch_up_index_pending_ = index_failed;
            }
            if (!index_failed) {
                advanced = target;
                continue;
            }
            LOGW("catch-up: indexing toward {} failed with nothing left to fetch -- retried", target);
        } else {
            // An exception (a transport that throws) counts as a pass without progress, because escaping here would
            // leave catch_up_running_ set: no runner would start again, and stop() would wait forever.
            try {
                if (auto r = co_await catch_up_pass(std::move(ranges)); r) resolved = *r;
            } catch (std::exception const& e) {
                LOGE("catch-up: a pass toward {} threw: {}", target, e.what());
            } catch (...) { LOGE("catch-up: a pass toward {} threw", target); }
            co_await advance(target); // not the final one: see `advanced`
        }

        std::lock_guard lk{state_mu_};
        if (catch_up_stopped_ || catch_up_held_ || faulted_.load(std::memory_order_acquire))
            continue; // ends at the top
        if (resolved > 0) {
            // Progress: go again straight away for whatever is left, with a fresh budget.
            catch_up_failed_passes_ = 0;
            catch_up_backoff_ = k_catch_up_min_backoff;
            continue;
        }
        // The pass learned that part of the range is past retention: not a failure, and nothing to wait for.
        if (catch_up_reclaimed_below_ > reclaimed_before) continue;
        // A Sync that raised the target during this pass saw an active runner and started none: the raised target
        // gets a fresh failed-pass budget, rather than wait for the next Sync. The retry still waits out the backoff,
        // which isn't reset, because Syncs keep committing while a peer is down and each would otherwise trigger an
        // immediate fetch from it.
        if (catch_up_target_ > target) catch_up_failed_passes_ = 0;
        // No progress: the fetch failed, nobody returned the slots, their installs failed, or (with nothing left to
        // fetch) the index did.
        if (++catch_up_failed_passes_ >= k_catch_up_max_failed_passes) {
            LOGW("catch-up: no progress toward {} after {} pass(es) -- stopping until the next SyncRSCommitLSN", target,
                 catch_up_failed_passes_);
        } else {
            LOGD("catch-up: no progress toward {}, retrying in {} ms", target, catch_up_backoff_.count());
            catch_up_retry_at_ = std::chrono::steady_clock::now() + catch_up_backoff_;
            catch_up_backoff_ = std::min(catch_up_backoff_ * 2, k_catch_up_max_backoff);
        }
        catch_up_running_ = false;
        idle = std::exchange(catch_up_idle_, nullptr);
        break;
    }
    if (idle) idle->complete(true); // outside the lock: resumes stop()
    co_return ok();
}

async_result< size_t > CraftReplDev::catch_up_pass(std::vector< LsnRange > ranges) {
    uint64_t max_bytes;
    size_t max_slots;
    {
        std::lock_guard lk{state_mu_};
        max_bytes = catch_up_max_bytes_;
        max_slots = catch_up_max_slots_;
    }
    size_t resolved = 0;
    size_t i = 0;
    while (i < ranges.size()) {
        // Bound each request by slot count too: a request is itself a message.
        std::vector< LsnRange > batch;
        size_t slots = 0;
        while (i < ranges.size() && slots < max_slots) {
            auto [lo, hi] = ranges[i];
            size_t const room = max_slots - slots;
            if (static_cast< size_t >(hi - lo + 1) > room) {
                int64_t const cut = lo + static_cast< int64_t >(room) - 1;
                batch.emplace_back(lo, cut);
                ranges[i].first = cut + 1;
                slots += room;
                break;
            }
            batch.emplace_back(lo, hi);
            slots += static_cast< size_t >(hi - lo + 1);
            ++i;
        }
        // Follow the responder's continuation until this batch is covered.
        while (!batch.empty()) {
            {
                // Checked before every request, because a stop must not wait for the rest of a large gap, and a
                // faulted partition journals nothing more.
                std::lock_guard lk{state_mu_};
                if (catch_up_stopped_ || catch_up_held_ || faulted_.load(std::memory_order_acquire)) co_return resolved;
            }
            auto r = co_await peer_fetcher_->fetch_range(batch, max_bytes, peer_fetch_timeout_ms_);
            if (!r) {
                LOGE("catch-up: fetch_range failed: {} -- leaving the slots missing", r.error().message());
                co_return resolved;
            }
            // A response that breaks the contract can't be trusted, so none of it is applied, its retention floor
            // included: rather than cherry-picking the entries that look fine from a peer that has already proven
            // unreliable.
            if (auto bad = validate_range_response(batch, *r); bad) {
                LOGE("catch-up: fetch_range response lsn={} outside the request, out of order, or past `next` -- "
                     "rejecting the response",
                     *bad);
                co_return resolved;
            }
            if (r->reclaimed_below >= 0) {
                // Past retention on the responder: baseline recovery (§4.9) is the remedy, not a retry. Those slots
                // stay missing but are left out of later passes; the rest of the request continues. The floor never
                // passes this member's commit_lsn, so it strands only a slot still missing below it: a pass runs for
                // seconds from its runner's snapshot, and the slots it asks for may have been filled since.
                std::lock_guard lk{state_mu_};
                if (!missing_lsns_.empty() && *missing_lsns_.begin() < r->reclaimed_below) {
                    LOGW("catch-up: responder reclaimed below {} -- baseline recovery needed", r->reclaimed_below);
                    catch_up_reclaimed_below_ = std::max(catch_up_reclaimed_below_, r->reclaimed_below);
                } else {
                    LOGD("catch-up: responder reclaimed below {}, which this member already holds", r->reclaimed_below);
                }
            }
            bool const answered = !r->slots.empty();
            // A slot a login dropped, from a peer that missed the login, stays missing for a later pass to fill from
            // another peer (CraftPeerFetcher::fetch_data()). A login committing after this check can't drop one: each
            // slot is at or below a committed Sync's watermark, and a login below a committed Sync is rejected.
            erase_login_dropped(r->slots, "catch-up");
            for (auto& slot : r->slots) {
                {
                    // Checked before each install, because a batch can be thousands of slots, each a journal write,
                    // and a stop must not wait for all of them. An install already started finishes.
                    std::lock_guard lk{state_mu_};
                    if (catch_up_stopped_ || catch_up_held_ || faulted_.load(std::memory_order_acquire))
                        co_return resolved;
                }
                // An install that throws faults the partition, rather than counting as a failed fetch to retry,
                // because it may have stopped after submitting its journal write or publishing part of the slot's
                // state, which a retry can't tell apart from a slot nobody touched.
                result< bool > installed = false;
                try {
                    installed = co_await install_fetched_slot(slot);
                } catch (std::exception const& e) {
                    LOGE("catch-up: installing lsn={} threw: {} -- faulting the partition", slot.lsn, e.what());
                    installed = std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
                } catch (...) {
                    LOGE("catch-up: installing lsn={} threw -- faulting the partition", slot.lsn);
                    installed = std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
                }
                if (!installed) {
                    if (!faulted_.load(std::memory_order_acquire)) fault();
                    co_return std::unexpected(installed.error());
                }
                if (*installed) ++resolved;
            }
            if (r->next < 0) break;
            if (!answered && r->next <= batch.front().first) {
                LOGE("catch-up: fetch_range made no progress (next={}) -- abandoning this batch", r->next);
                break;
            }
            // Keep only the part of the batch at or after `next`.
            std::vector< LsnRange > rest;
            for (auto [lo, hi] : batch) {
                if (hi < r->next) continue;
                rest.emplace_back(std::max(lo, r->next), hi);
            }
            batch = std::move(rest);
        }
    }
    co_return resolved;
}

async_result< bool > CraftReplDev::install_fetched_slot(JournalSlot& slot) {
    // A fetch can outlast a fault (a later login whose persist failed, say): its slots are then installed nowhere,
    // data or Empty, because a faulted partition's journal and state stay as the fault left them.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGW("catch-up: lsn={} not installed: the partition is faulted", slot.lsn);
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }
    if (slot.is_empty) {
        std::lock_guard lk{state_mu_};
        empty_lsns_.insert(slot.lsn);
        missing_lsns_.erase(slot.lsn);
        co_return true;
    }
    if (!carries_payload(slot, lba_size_)) {
        LOGW("catch-up: lsn={} fetched without its payload, or not matching its checksums ({} of {} bytes) -- "
             "leaving as missing",
             slot.lsn, slot.data.size, slot.len_bytes);
        co_return false;
    }
    // Leave a slot with a write in flight to that write, and skip one that landed meanwhile (H1). One a client write
    // still owns isn't resolved yet: counted as progress, a peer that keeps returning it would drive the runner around
    // with no backoff.
    SlotClaim claim;
    {
        std::lock_guard lk{state_mu_};
        claim = claim_slot_write_locked(slot.lsn);
    }
    if (claim == SlotClaim::in_flight) co_return false;
    if (claim == SlotClaim::held) co_return true;
    SlotWriteClaim const release{this, slot.lsn};
    // HS_DATA_LINKED, same as write(): allocate blocks and write the payload before
    // journalling the block reference. all_zeros slots carry no data and skip alloc.
    homestore::multi_blk_id blkid{};
    bool blkid_allocated = false;
    if (!slot.all_zeros) {
        auto alloc_res = co_await journal_->alloc_write_data(slot.data, slot.len_bytes);
        if (!alloc_res) {
            LOGE("catch-up: alloc_write_data failed lsn={}: {} -- leaving as missing", slot.lsn,
                 alloc_res.error().message());
            co_return false;
        }
        blkid = *alloc_res;
        blkid_allocated = true;
    }
    // Checked again after the allocation's wait, during which a login whose persist failed may have faulted the
    // partition: nothing more is journalled then. The blocks are freed now, while nothing references them.
    if (faulted_.load(std::memory_order_acquire)) {
        LOGW("catch-up: lsn={} not journalled: the partition faulted", slot.lsn);
        if (blkid_allocated) {
            if (auto fr = co_await journal_->free_data(blkid); !fr)
                LOGE("catch-up: free_data failed lsn={}: {}", slot.lsn, fr.error().message());
        }
        co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    }

    // FIXME: write_slot has no all_zeros branch -- it serializes whatever blkid it's given
    // relying on multi_blk_id's own serialize()/serialized_size() to degrade safely for a
    // default instance. That's an implicit, undocumented dependency on HomeStore's current
    // behavior -- see SDSTOR-25613. At the slot's own term, as pre-resolution's fill journals it.
    auto res = co_await journal_->write_slot(slot.lsn, slot.term, slot.lba_off_bytes, slot.len_bytes, blkid,
                                             slot.all_zeros, slot.csums);
    if (!res) {
        LOGE("catch-up: write_slot failed lsn={}: {} -- leaving as missing", slot.lsn, res.error().message());
        if (res.error() == std::errc::timed_out) { // as in write()
            fault();
            co_return std::unexpected(res.error());
        }
        // Awaited, not detached: once the runner ends, stop() may let the volume release the chunks.
        if (blkid_allocated) {
            if (auto fr = co_await journal_->free_data(blkid); !fr)
                LOGE("catch-up: free_data failed after write_slot failure lsn={}: {}", slot.lsn, fr.error().message());
        }
        co_return false;
    }
    if (blkid_allocated) { // as in write()
        if (auto r = journal_->commit_data(blkid, /* recovering = */ false); !r) {
            fault();
            co_return std::unexpected(r.error());
        }
    }
    bool voided = false;
    bool faulted_during_write = false;
    {
        std::lock_guard lk{state_mu_};
        // Unlike a write() or a pre-resolution fill, a login committing meanwhile can't have dropped this slot: it's
        // at or below a committed Sync's watermark, and a login below a committed Sync is rejected.
        DEBUG_ASSERT(!truncated_in_flight_.contains(slot.lsn), "catch-up fill dropped by a login");
        // A fault during write_slot() (a login whose persist failed, say): nothing more is published, because a faulted
        // partition's state stays as the fault left it. The slot stays missing; its blocks stay with the journal
        // record that now references them.
        if (faulted_.load(std::memory_order_acquire)) {
            LOGW("catch-up: lsn={} journalled but not published: the partition faulted", slot.lsn);
            faulted_during_write = true;
        } else {
            // Same as pre_resolve_slots' fills: an Empty verdict applied during write_slot leaves this fill void;
            // otherwise it's readable until commit indexes it.
            voided = empty_lsns_.contains(slot.lsn);
            if (!voided) {
                missing_lsns_.erase(slot.lsn);
                if (durable_.install_voided.erase(slot.lsn) > 0) unvoided_unsaved_.insert(slot.lsn); // as above
                populate_overlay_from_slot(slot.lsn, slot, blkid);
                if (blkid_allocated) note_journal_blocks_locked(slot.lsn, blkid);
            }
        }
    }
    if (faulted_during_write) co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    // Freed while the claim is still held, as in pre_resolve_slots.
    if (voided && blkid_allocated) co_await free_once_durable(slot.lsn, blkid);
    co_return true; // installed, or voided: resolved either way
}

void CraftReplDev::refuse_catch_up() {
    std::lock_guard lk{state_mu_};
    catch_up_stopped_ = true;
    catch_up_retry_at_.reset();
}

sisl::async::task< void > CraftReplDev::stop_catch_up() {
    refuse_catch_up();
    shared< sisl::async::value_awaitable< bool > > idle;
    {
        std::lock_guard lk{state_mu_};
        if (catch_up_running_) idle = catch_up_idle_ = std::make_shared< sisl::async::value_awaitable< bool > >();
    }
    if (idle) co_await *idle;
}

// ─── InternalLogin apply (S5 / SDSTOR-22887, S7 / SDSTOR-22909) ──────────────
//
// "Enforce single-writer exclusivity" needs no explicit rejection here: every other RPC's term-fence
// check (STALE_TERM on mismatch) already does that. Overwriting state_.term is what invalidates any
// existing session -- a caller still presenting the old term is fenced out on its very next call.
//
// An entry whose term isn't newer than the session's is ignored outright, token included: a replay, or a second login
// that proposed the same term after the first one took it. Entries apply in log order, so every replica ignores the
// same ones. A newer one's fence and truncation were made at its commit (enqueue_apply()). Its apply makes the session
// durable, waits for the old session's writes still in flight, frees the slots it dropped, and only then admits it.
//
// The session, and with it the login's watermark, is made durable first. Before the dropped slots' blocks are freed: a
// restart tells their journal records dead by that watermark, and must not count them again. And before the session is
// admitted: once a write of it is acked, a restart must come back with its term, or the old session's writes would be
// admitted again. If persisting fails nothing is freed, the session isn't admitted (the login fence raised at commit
// keeps the old one out), and the partition faults: deciding later logins against a session the others moved past, it
// would admit one at this term that every other replica ignores.

async_status CraftReplDev::apply_internal_login(uint64_t client_token, uint64_t term,
                                                std::vector< int64_t > const& to_free) {
    {
        std::lock_guard lk{state_mu_};
        if (term <= state_.term) {
            LOGI("apply_internal_login: term {} isn't newer than the session's {} -- ignored (client_token={})", term,
                 state_.term, client_token);
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::STALE_TERM));
        }
        durable_.term = std::max(durable_.term, term);
        // A logout that committed behind this login, while it waited to apply, ended its session already: it's
        // installed ended, with no client, so it doesn't admit one again.
        durable_.client_token = logged_out_at_locked(term) ? 0 : client_token;
    }
    if (auto r = co_await persist_state(); !r) {
        LOGE("apply_internal_login: persisting session term={} failed: {} -- new session NOT admitted, partition "
             "faulted",
             term, r.error().message());
        fault();
        co_return r;
    }
    // The old session's writes still in flight land first: one above the watermark discards itself, one at or below it
    // is kept unacked.
    if (auto r = co_await finish_tail_truncation(to_free, "apply_internal_login"); !r)
        co_return std::unexpected(r.error());
    std::lock_guard lk{state_mu_};
    // Still newer: the session changes only here, one entry at a time, and at restore before the queue runs.
    state_.client_token = logged_out_at_locked(term) ? 0 : client_token;
    state_.term = term;
    client_commit_lsn_ = -1; // a new session starts with no confirmed prefix of its own
    LOGD("apply_internal_login client_token={} term={}", client_token, term);
    co_return ok();
}

// ─── snapshot (resync.md 4.9) ────────────────────────────────────────────────

craft_snapshot::control_tuple CraftReplDev::capture_snapshot_tuple() {
    craft_snapshot::control_tuple t;
    std::lock_guard al{apply_mu_}; // lock order: apply_mu_ before state_mu_ (as enqueue_apply)
    std::lock_guard sl{state_mu_};
    t.session_term = state_.term;
    t.client_token = state_.client_token;
    // A login committed at or below L but not applied yet: its session is L's.
    // The rule apply_internal_login() applies: only a strictly newer term replaces the session, and one a logout ended
    // has no client.
    auto const take_login = [this, &t](CraftEntryType type, uint64_t term, uint64_t token) {
        if (type != CraftEntryType::InternalLogin || term <= t.session_term) return;
        t.session_term = term;
        t.client_token = logged_out_at_locked(term) ? 0 : token;
    };
    if (applying_) take_login(applying_->type, applying_->term, applying_->client_token);
    for (auto const& e : apply_queue_)
        take_login(e.type, e.term, e.client_token);
    // aborted_upto and the logins change at commit, so they are L's. The fence also rises with a login's poll, ahead of
    // its entry: one raised after L is for a login whose outcome follows L in the log, which the receiver applies, so
    // carrying it only quiesces the old session's writes there as it does here (resync.md 4.6 I8).
    t.fence_term = fence_term_;
    t.aborted_upto = aborted_upto_;
    t.logged_out_term = logged_out_term_;
    t.logins.assign(login_rs_.begin(), login_rs_.end());
    t.data_watermark = state_.commit_lsn;
    t.sync_watermark = std::max(applied_sync_lsn_, state_.commit_lsn);
    // Every verdict, those at or below W too: a receiver that missed the Syncs that made them answers a late write to
    // one as EMPTY_SLOT, as this member does, and not as already written.
    auto const upto = std::max(t.data_watermark, t.sync_watermark);
    for (int64_t lsn : empty_lsns_)
        if (lsn <= upto) t.empty_lsns.push_back(lsn);
    std::sort(t.empty_lsns.begin(), t.empty_lsns.end());
    return t;
}

namespace {
// The real snapshot_source: the partition's own index and blocks. Its calls block on the device's coroutines, which
// is safe off a reactor, where nuraft reads snapshot objects.
class CraftReplDevSnapshotSource : public craft_snapshot::snapshot_source {
public:
    CraftReplDevSnapshotSource(shared< CraftReplDev > dev, uint64_t total_lbas) :
            dev_{std::move(dev)}, total_lbas_{total_lbas} {}

    uint32_t lba_size() const override { return dev_->lba_size(); }
    uint64_t total_lbas() const override { return total_lbas_; }
    int64_t last_append_lsn() const override { return dev_->snapshot_last_append_lsn(); }
    std::optional< std::vector< craft_snapshot::index_entry > > read_index(lba_t start, lba_t end) override {
        return dev_->snapshot_read_index(start, end);
    }
    bool read_blocks(homestore::blk_id const& blocks, uint8_t* buf) override {
        return dev_->snapshot_read_blocks(blocks, buf);
    }
    uint64_t free_epoch() const override { return dev_->blocks_freed_epoch(); }

private:
    shared< CraftReplDev > dev_;
    uint64_t total_lbas_;
};
} // namespace

unique< craft_snapshot::snapshot_source > CraftReplDev::make_snapshot_source(shared< CraftReplDev > dev,
                                                                             uint64_t total_lbas) {
    return std::make_unique< CraftReplDevSnapshotSource >(std::move(dev), total_lbas);
}

int64_t CraftReplDev::snapshot_last_append_lsn() const {
    std::lock_guard lk{state_mu_};
    // A gate an install left unreached bounds data this replica holds above its tail (fuzzy regions), so a snapshot
    // served from here bounds its receiver's reads by it too.
    auto const gate = read_gate_ != k_install_in_progress ? read_gate_ : int64_t{-1};
    return std::max(state_.last_append_lsn, gate);
}

std::optional< std::vector< craft_snapshot::index_entry > > CraftReplDev::snapshot_read_index(lba_t start, lba_t end) {
    if (!indx_tbl_) return std::nullopt;
    std::vector< craft_snapshot::index_entry > out;
    if (start >= end) return out;
    index_kv_list_t kvs;
    if (auto r = indx_tbl_->read_from_index(start, end - 1, kvs); !r) { // the index range is inclusive
        LOGW("snapshot: index read [{}, {}) failed: {}", start, end, r.error().message());
        return std::nullopt;
    }
    out.reserve(kvs.size());
    for (auto const& [k, v] : kvs)
        out.push_back(craft_snapshot::index_entry{.lba = k.lba(), .blkid = v.blkid(), .csum = v.checksum()});
    return out;
}

bool CraftReplDev::snapshot_read_blocks(homestore::blk_id const& blocks, uint8_t* buf) {
    // HomeStore reads into an aligned buffer only; the reader's isn't.
    auto const size = static_cast< uint32_t >(blocks.blk_count()) * lba_size_;
    sisl::io_blob_safe aligned{size, 512};
    sisl::sg_list sg;
    sg.size = size;
    sg.iovs.push_back(iovec{aligned.bytes(), size});
    homestore::multi_blk_id const run{blocks.blk_num(), blocks.blk_count(), blocks.chunk_num()};
    if (auto r = detail::sync_get(journal_->read_data(run, sg)); !r) {
        LOGW("snapshot: block read {} failed: {}", run.to_string(), r.error().message());
        return false;
    }
    std::memcpy(buf, aligned.cbytes(), size);
    return true;
}

// ─── snapshot install, the receiver's side (resync.md 4.9) ──────────────────

shared< void > CraftReplDev::admit_snapshot_read() {
    auto admission = admit_op();
    if (!admission) return nullptr;
    // The caller holds the device (the transfer's source does) for as long as it holds this.
    return std::make_shared< OpAdmission >(std::move(admission));
}

bool CraftReplDev::snapshot_drained() {
    if (active_ops_.load() != 0) return false;
    {
        std::lock_guard lk{state_mu_};
        if (catch_up_running_) return false; // ends at its next check, held by begin_snapshot_install()
    }
    {
        std::lock_guard lk{apply_mu_};
        if (apply_running_) return false;
    }
    if (commit_mu_.locked()) return false; // a commit run
    std::lock_guard lk{state_mu_};
    return !reclaim_running_ && checkpoints_running_ == 0;
}

void CraftReplDev::hold_new_replica_for_install() {
    if (installing_.exchange(true)) return;
    {
        std::lock_guard lk{apply_mu_};
        apply_paused_ = true;
        holding_for_install_ = true;
    }
    std::lock_guard lk{state_mu_};
    catch_up_held_ = true;
    install_barrier_durable_ = false; // begin_snapshot_install() drains, then saves it
    LOGI("snapshot install: barrier up on a new replica, saved when the install begins");
}

status CraftReplDev::mark_joiner() {
    {
        std::lock_guard lk{state_mu_};
        if (durable_.joiner) return ok();
        durable_.joiner = 1;
        durable_.first_target = -1;
    }
    if (auto r = detail::sync_get(persist_state()); !r) {
        // A restart would take the empty replica for an original member: it serves nothing instead.
        LOGE("marking the replica a joiner: persisting failed: {} -- faulting it", r.error().message());
        fault();
        return r;
    }
    LOGI("a joiner: its lack of a slot is no evidence until it holds every slot up to the client's swap point");
    return ok();
}

bool CraftReplDev::pending_joiner() {
    std::lock_guard lk{state_mu_};
    return pending_joiner_locked();
}

bool CraftReplDev::pending_joiner_locked() {
    if (!durable_.joiner) return false;
    if (durable_.first_target >= 0 && state_.commit_lsn >= durable_.first_target - 1) {
        // It holds every slot below the first one the client sent it: an ordinary member from here on, saved with the
        // next image.
        durable_.joiner = 0;
        LOGI("joiner caught up: commit_lsn={} reached the client's swap point ({})", state_.commit_lsn,
             durable_.first_target - 1);
        return false;
    }
    // Settled with no client (settle_joiner_without_session()): for that clientless session only. A client's session
    // may still route its writes around this member (one that never swapped it in), so it waits for that client's
    // swap point again.
    return !(clientless_settled_term_ && clientless_term_locked() == clientless_settled_term_);
}

// The session term when no client can write here: none ever (term 0: a login's term is never 0, so no write carries
// it), or the leader's stand-in's, whose login fenced the last client's term on every member that took it. Not a
// session merely logged out: its term is unchanged, so a member that hasn't applied the logout yet still takes the
// old client's writes; the leader stands in for it a lease later (check_lease()). And no login on its way (its fence
// above the session) to start one.
std::optional< uint64_t > CraftReplDev::clientless_term_locked() const {
    auto const term = state_.term;
    if (login_fence_term_ > term || fence_term_ > term) return std::nullopt;
    if (term == 0) return term;
    if (state_.client_token == k_stand_in_token && !logged_out_at_locked(term)) return term;
    return std::nullopt;
}

sisl::async::task< void > CraftReplDev::settle_joiner_without_session(uint32_t timeout_ms) {
    auto self = shared_from_this();
    // Not while a snapshot installs or a log replays here: commit_lsn and the session aren't this member's yet.
    if (snapshot_installing() || !pending_joiner() || !raft_proposer_ || !peer_fetcher_) co_return;
    std::optional< uint64_t > term;
    {
        std::lock_guard lk{state_mu_};
        if (catch_up_held_) co_return;
        term = clientless_term_locked();
    }
    if (!term) co_return;
    // As a follower: a joiner that led for a while, then handed off, is no deposed leader asking.
    auto const polled = co_await peer_fetcher_->poll_every_member_lsns_as_follower(*term, timeout_ms);
    if (!polled) co_return;
    // Every voter but this member: one silent may hold a slot no other has. Each at this member's session term, with no
    // login fencing it past it: a member ahead knows of a session (with writes or not) this one hasn't seen.
    auto const me = raft_proposer_->my_id();
    int64_t highest = -1;
    for (auto const& voter : raft_proposer_->voters()) {
        if (voter == me) continue;
        auto const it = std::ranges::find_if(*polled, [&voter](auto const& r) { return r.member == voter; });
        if (it == polled->end()) co_return;
        if (it->reply.term != *term || it->reply.fence_term > *term) {
            LOGD("joiner: member {} is at session term {} (fence {}), this one at {}: not settled",
                 boost::uuids::to_string(voter), it->reply.term, it->reply.fence_term, *term);
            co_return;
        }
        highest = std::max(highest, it->reply.lsns.last_append_lsn);
    }
    if (snapshot_installing()) co_return;
    // Checked again under the lock that clears the flag: a login meanwhile keeps it.
    std::lock_guard lk{state_mu_};
    if (catch_up_held_ || clientless_term_locked() != term) co_return;
    if (!durable_.joiner || state_.commit_lsn < highest) co_return;
    clientless_settled_term_ = term;
    LOGI("joiner settled with no client (session term {}): commit_lsn={} holds every member's last append ({}); "
         "pending again under a client's session until its swap point",
         *term, state_.commit_lsn, highest);
}

int64_t CraftReplDev::first_target() const {
    std::lock_guard lk{state_mu_};
    return durable_.first_target;
}

result< int64_t > CraftReplDev::begin_snapshot_install(std::chrono::milliseconds timeout, int64_t snapshot_idx) {
    if (installing_.exchange(true)) {
        bool durable;
        bool renamed = false;
        int64_t named = -1; // the snapshot it named before
        int64_t p;
        {
            std::lock_guard lk{state_mu_};
            catch_up_held_ = true; // a restart found one in progress: no runner started since (see restore_state())
            durable = install_barrier_durable_;
            // Raised again for another snapshot (a newer one replacing an unfinished transfer): the barrier names it
            // before the receiver saves that snapshot's record, so a restart never pairs the barrier with the record
            // of a transfer it no longer belongs to.
            if (durable_.install_raft_idx != snapshot_idx) {
                named = durable_.install_raft_idx;
                durable_.install_raft_idx = snapshot_idx;
                renamed = true;
            }
            // Already up: a transfer restarted, or a restart found one in progress. P is the one saved with the
            // barrier, because a restart trimmed the tail to the durable commit since.
            p = durable_.install_p >= 0 ? durable_.install_p : state_.last_append_lsn;
        }
        // The barrier's save failed when it went up, or it went up in memory on a new replica
        // (hold_new_replica_for_install()): nothing may be replaced or freed before it is durable. And not before what
        // was admitted before it ends: on a new replica held at a restart, recover() may have started applies.
        if (!durable) {
            auto const deadline = std::chrono::steady_clock::now() + timeout;
            while (!snapshot_drained()) {
                if (std::chrono::steady_clock::now() >= deadline) {
                    LOGW("snapshot install: the partition didn't drain within {}ms; barrier kept, not yet saved",
                         timeout.count());
                    return std::unexpected(make_error_condition(std::errc::timed_out));
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            {
                std::lock_guard lk{state_mu_};
                if (durable_.read_gate != k_install_in_progress) {
                    // A new replica's: nothing above its commit to void, and P is its tail now.
                    durable_.read_gate = k_install_in_progress;
                    durable_.install_p = p = state_.last_append_lsn;
                }
            }
            if (auto r = detail::sync_get(persist_state()); !r) {
                LOGE("snapshot install: persisting the barrier failed again: {}", r.error().message());
                return std::unexpected(r.error());
            }
            std::lock_guard lk{state_mu_};
            install_barrier_durable_ = true;
        } else if (renamed) {
            if (auto r = detail::sync_get(persist_state()); !r) {
                LOGE("snapshot install: persisting the barrier for the snapshot at raft lsn {} failed: {}",
                     snapshot_idx, r.error().message());
                // Named again, so the transfer's retry saves the name again rather than find it already set.
                std::lock_guard lk{state_mu_};
                if (durable_.install_raft_idx == snapshot_idx) durable_.install_raft_idx = named;
                return std::unexpected(r.error());
            }
        }
        return p;
    }
    {
        std::lock_guard lk{apply_mu_};
        apply_paused_ = true; // nuraft delivers nothing during an install; what is queued waits
        holding_for_install_ = true;
    }
    {
        // The catch-up runner fills slots off the apply queue (request_catch_up()), so pausing the queue doesn't stop
        // it: held, it starts no pass and installs no fetched slot into a journal the install is replacing.
        std::lock_guard lk{state_mu_};
        catch_up_held_ = true;
    }
    // Wait out what was admitted before the barrier: client and peer ops, the commit runner, the entry being applied
    // (its catch-up included), a reclaim round and checkpoint rounds.
    auto const deadline = std::chrono::steady_clock::now() + timeout;
    auto const lower = [this](std::error_condition e) -> result< int64_t > {
        {
            std::lock_guard lk{apply_mu_};
            apply_paused_ = false;
        }
        note_install_progress(0, 0);
        installing_.store(false);
        release_install_held_commits(); // decided on the state the barrier kept
        resume_apply_if_queued();
        release_catch_up_hold(false);
        return std::unexpected(e);
    };
    while (!snapshot_drained()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            LOGW("snapshot install: the partition didn't drain within {}ms; barrier lowered", timeout.count());
            return lower(make_error_condition(std::errc::timed_out));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    // This member's own commits up to commit_lsn may be newer than its last checkpoint. Checkpointed now, the durable
    // commit frontier moves to commit_lsn, so a restart from here on reads no journal record at or below it: the
    // install may free the blocks of the index entries it replaces, which those records reference too.
    if (auto r = checkpoint_for_install(); !r) {
        LOGW("snapshot install: the checkpoint before the barrier failed; barrier lowered");
        return lower(r.error());
    }
    int64_t p, own_commit;
    {
        std::lock_guard lk{state_mu_};
        p = state_.last_append_lsn;
        own_commit = state_.commit_lsn;
        durable_.read_gate = k_install_in_progress;
        durable_.install_p = p;
        durable_.install_raft_idx = snapshot_idx;
        // A gate an earlier install left unreached stays: its regions may hold data up to it (read_gate_ holds the
        // gate in force until this install completes; a restart reads the floor saved here).
        if (read_gate_ >= 0 && read_gate_ != k_install_in_progress) {
            durable_.install_gate_floor = std::max(durable_.install_gate_floor, read_gate_);
        }
        durable_.durable_commit_lsn = std::max(durable_.durable_commit_lsn, own_commit);
        // Every record above it is dropped by the install (its blocks freed by truncate()), and a restart must not
        // read one as live: voided before anything is freed. A missing slot has no record of its own here (one a
        // login dropped is the login history's), so it is left out.
        for (int64_t l = own_commit + 1; l <= p; ++l)
            if (!missing_lsns_.contains(l)) durable_.install_voided.insert(l);
    }
    // Durable before any range is replaced or block freed: a restart from here on comes back behind the barrier.
    if (auto r = detail::sync_get(persist_state()); !r) {
        LOGE("snapshot install: persisting the barrier failed: {}", r.error().message());
        return std::unexpected(r.error());
    }
    {
        std::lock_guard lk{state_mu_};
        install_barrier_durable_ = true;
        persisted_durable_commit_ = std::max(persisted_durable_commit_, own_commit);
        prune_undurable_owners_locked();
        last_checkpoint_lsn_ = std::max(last_checkpoint_lsn_, own_commit);
    }
    LOGI("snapshot install: barrier up, P={}", p);
    return p;
}

status CraftReplDev::install_snapshot_batch(craft_snapshot::region_batch const& b) {
    if (!indx_tbl_) return std::unexpected(make_error_condition(std::errc::not_supported));
    if (!installing_.load()) return std::unexpected(make_error_condition(std::errc::operation_not_permitted));
    if (b.lba_size != lba_size_ || b.data.size() != b.lbas.size() * lba_size_) {
        return std::unexpected(make_error_condition(std::errc::invalid_argument));
    }
    for (size_t i = 0; i < b.lbas.size(); ++i) {
        if (crc16_t10dif(k_craft_crc16_seed, b.data.data() + i * lba_size_, lba_size_) != b.lbas[i].csum) {
            LOGW("snapshot install: lba {} of region {} batch {} fails its checksum", b.lbas[i].lba, b.region, b.batch);
            return std::unexpected(make_error_condition(volume_error::CRC_MISMATCH));
        }
    }
    // The range becomes exactly the batch: its old mappings go first (a resend, a resume or a new leader replaces
    // whatever an earlier attempt installed).
    std::vector< homestore::blk_id > replaced;
    if (b.end > b.start) {
        if (auto r = indx_tbl_->delete_lba_range(b.start, b.end - 1, replaced); !r) {
            return std::unexpected(make_error_condition(volume_error::INDEX_ERROR));
        }
    }
    {
        std::lock_guard lk{state_mu_};
        snapshot_frees_.insert(snapshot_frees_.end(), replaced.begin(), replaced.end());
    }
    for (size_t i = 0; i < b.lbas.size();) {
        size_t j = i + 1;
        while (j < b.lbas.size() && b.lbas[j].lba == b.lbas[j - 1].lba + 1)
            ++j;
        auto const n = static_cast< uint32_t >(j - i);
        sisl::io_blob_safe buf{n * lba_size_, 512}; // HomeStore writes from an aligned buffer only
        std::memcpy(buf.bytes(), b.data.data() + i * lba_size_, static_cast< size_t >(n) * lba_size_);
        sisl::sg_list sg{.size = static_cast< uint64_t >(n) * lba_size_, .iovs = {iovec{buf.bytes(), buf.size()}}};
        auto const alloc = [&]() -> result< homestore::multi_blk_id > {
            if (install_alloc_failures_.load() > 0 && install_alloc_failures_.fetch_sub(1) > 0)
                return std::unexpected(make_error_condition(std::errc::no_space_on_device));
            return detail::sync_get(journal_->alloc_write_data(sg, static_cast< lba_count_t >(n)));
        };
        auto bid = alloc();
        // The blocks this region's batches replaced are freed only after the region's checkpoint, so a region larger
        // than the volume's free space can't get there. Freed now instead, then the write tried again: the index made
        // durable first, as at the region's end, so a restart never finds the old index pointing at a reused block;
        // and a second checkpoint, after which the allocator has them back. The resume cursor stays at the region's
        // start, so a restart from here installs the whole region again.
        if (!bid && has_snapshot_frees()) {
            LOGI("snapshot install: writing lbas [{}, {}) failed ({}); freeing the blocks region {} replaced so far",
                 b.lbas[i].lba, b.lbas[i].lba + n, bid.error().message(), b.region);
            if (checkpoint_for_install()) {
                release_snapshot_frees();
                if (checkpoint_for_install()) bid = alloc();
            }
        }
        if (!bid) {
            LOGW("snapshot install: writing lbas [{}, {}) failed: {}", b.lbas[i].lba, b.lbas[i].lba + n,
                 bid.error().message());
            return std::unexpected(bid.error());
        }
        if (auto r = journal_->commit_data(*bid, false); !r) return std::unexpected(r.error());
        std::unordered_map< lba_t, BlockInfo > blocks;
        lba_t lba = b.lbas[i].lba;
        size_t k = i;
        auto pieces = bid->iterate();
        while (auto piece = pieces.next()) {
            for (homestore::blk_count_t c = 0; c < piece->blk_count(); ++c, ++lba, ++k) {
                homestore::blk_id const one{static_cast< homestore::blk_num_t >(piece->blk_num() + c), 1,
                                            piece->chunk_num()};
                blocks.emplace(lba, BlockInfo{one, homestore::blk_id{}, b.lbas[k].csum});
            }
        }
        if (auto r = indx_tbl_->write_to_index(b.lbas[i].lba, b.lbas[i].lba + n - 1, blocks); !r) {
            return std::unexpected(make_error_condition(volume_error::INDEX_ERROR));
        }
        i = j;
    }
    return ok();
}

void CraftReplDev::release_snapshot_frees() {
    std::vector< homestore::blk_id > frees;
    std::vector< HeldBlock > taken; // the held list's, freed here instead
    bool unsaved = false;
    {
        std::lock_guard lk{state_mu_};
        std::vector< homestore::blk_id > replaced;
        replaced.swap(snapshot_frees_);
        // A block the held list has is taken off it and freed here: one restored from an image saved ahead of the
        // index can still be mapped when the install replaces that mapping. Freed by both, it would be freed twice;
        // left to the held list, it would wait for a frontier the install doesn't move, and a full volume's install,
        // which needs the space, could never finish. The install checkpointed the new index first and drops the
        // journal, so nothing maps or names it any more.
        std::set< std::pair< homestore::chunk_num_t, homestore::blk_num_t > > held;
        for (auto const& blk : replaced) {
            for (homestore::blk_count_t i = 0; i < blk.blk_count(); ++i) {
                auto const n = static_cast< homestore::blk_num_t >(blk.blk_num() + i);
                if (held_keys_.erase(std::pair{blk.chunk_num(), n}) > 0) held.insert({blk.chunk_num(), n});
                frees.emplace_back(n, 1, blk.chunk_num());
            }
        }
        if (!held.empty()) {
            auto const keep =
                std::stable_partition(deferred_frees_.begin(), deferred_frees_.end(), [&held](auto const& e) {
                    return !held.contains(std::pair{e.block.chunk_num(), e.block.blk_num()});
                });
            taken.assign(keep, deferred_frees_.end());
            deferred_frees_.erase(keep, deferred_frees_.end());
        }
        // And those an earlier call took over but couldn't free: their mappings are gone, so only this finds them.
        for (auto& e : std::exchange(install_delists_, {})) {
            frees.push_back(e.block);
            held.insert({e.block.chunk_num(), e.block.blk_num()});
            taken.push_back(std::move(e));
        }
        if (!held.empty()) {
            auto const n = std::erase_if(durable_.held_blocks, [&held](CraftHeldBlock const& h) {
                return held.contains(std::pair{h.chunk, h.blk});
            });
            unsaved = n > 0;
        }
    }
    // Out of the image before they are freed, as in release_held_blocks(). If that can't be saved, they stay listed and
    // the install keeps them, to free with its next call (the held release doesn't run while it installs).
    if (unsaved) {
        if (auto r = detail::sync_get(persist_state()); !r) {
            LOGW("snapshot install: saving the image without {} held blocks failed: {} -- freed by a later attempt",
                 taken.size(), r.error().message());
            std::lock_guard lk{state_mu_};
            std::set< std::pair< homestore::chunk_num_t, homestore::blk_num_t > > kept;
            for (auto const& e : taken) {
                if (e.listed)
                    durable_.held_blocks.push_back(CraftHeldBlock{.replacing = e.replacing,
                                                                  .owner = e.owner,
                                                                  .chunk = e.block.chunk_num(),
                                                                  .blk = e.block.blk_num()});
                kept.insert({e.block.chunk_num(), e.block.blk_num()});
            }
            install_delists_ = std::move(taken);
            std::erase_if(frees, [&kept](homestore::blk_id const& b) {
                return kept.contains(std::pair{b.chunk_num(), b.blk_num()});
            });
        }
    }
    for (auto const& blk : frees) {
        homestore::multi_blk_id const m{blk.blk_num(), blk.blk_count(), blk.chunk_num()};
        if (auto r = detail::sync_get(journal_->free_data(m)); !r)
            LOGW("snapshot install: freeing replaced block {} failed (leaked): {}", blk.to_string(),
                 r.error().message());
    }
}

status CraftReplDev::complete_snapshot_install(craft_snapshot::snapshot_meta const& meta, int64_t w_hi, int64_t p,
                                               bool control_only) {
    if (!installing_.load()) return std::unexpected(make_error_condition(std::errc::operation_not_permitted));
    auto const& t = meta.tuple;
    // This member's own commit_lsn as the barrier saved it (begin_snapshot_install()), not as memory has it: a
    // completion whose save failed left the snapshot's W in memory and restored the barrier's image, and its retry must
    // truncate and reclaim to the commit the barrier voided the tail above, as the first attempt did. Nothing moves the
    // image's frontier while the barrier is up (advance_durable_commit()).
    int64_t own_commit;
    std::set< int64_t > own_empty_lsns;
    {
        std::lock_guard lk{state_mu_};
        own_commit = durable_.durable_commit_lsn;
        own_empty_lsns = empty_lsns_;
    }
    // The regions' index entries durable before the state says the volume is the snapshot's. This member's own
    // commits were checkpointed when the barrier went up (begin_snapshot_install()), and nothing has changed since in a
    // control-only install.
    if (!control_only) {
        if (auto r = checkpoint_for_install(); !r) {
            LOGE("snapshot install: the checkpoint before completion failed");
            return std::unexpected(r.error());
        }
    }
    // Drop the whole journal. Above this member's own commit_lsn: truncate() frees those slots' blocks (nothing indexed
    // them); their records were voided when the barrier went up. At or below: reclaimed after the state is durable,
    // the blocks staying with whatever the index still maps.
    TailTruncation dropped;
    {
        std::lock_guard lk{state_mu_};
        auto r = truncate_tail_locked(own_commit, true);
        if (!r) return std::unexpected(r.error());
        dropped = std::move(*r);
        empty_lsns_.insert(own_empty_lsns.begin(), own_empty_lsns.end());
        durable_.empty_lsns.insert(own_empty_lsns.begin(), own_empty_lsns.end());
    }
    if (auto r = detail::sync_get(finish_tail_truncation(dropped.slots, "truncate")); !r)
        return std::unexpected(r.error());
    if (!control_only) release_snapshot_frees();
    {
        // Held blocks the install took over and still couldn't free: back on the held list, released (out of the image
        // first) as the frontier, now moving again, allows.
        std::lock_guard lk{state_mu_};
        for (auto const& e : std::exchange(install_delists_, {})) {
            if (held_keys_.insert({e.block.chunk_num(), e.block.blk_num()}).second) deferred_frees_.push_back(e);
        }
    }
    int64_t commit, last_append, gate;
    uint64_t term;
    std::vector< intrusive< homestore::repl_req_ctx > > covered; // proposals of the queued entries the snapshot covers
    // The image as the barrier saved it, restored if the completed one fails to save (below).
    CraftDurableState barrier_image;
    {
        std::lock_guard al{apply_mu_};
        std::lock_guard sl{state_mu_};
        barrier_image = durable_;
        commit = control_only ? own_commit : t.data_watermark;
        // Never below a gate already in force: one an earlier install left unreached (the floor, saved with the
        // barrier), or this one's own from a completion whose save failed and is being retried.
        gate = std::max({control_only ? p : std::max(w_hi, p), durable_.install_gate_floor,
                         read_gate_ != k_install_in_progress ? read_gate_ : int64_t{-1}});
        // A full install's tail stops at S, not at the read gate: catch-up fetches a slot only below a committed Sync's
        // watermark, because a login can't drop one there (the runner relies on it). (S, W_hi] isn't certified anywhere
        // yet; the Sync or login that certifies it marks it missing then, and reads here stay refused until commit_lsn
        // reaches the gate. A control-only install's too: its own slots above S (up to P) were acked here but aren't
        // certified, so they stay out of catch-up, and P stays the read gate.
        // This member's own committed Sync watermark counts too, whether or not its Sync is still queued: a Sync that
        // applied here certified its range, and catch-up may only fetch below a committed watermark.
        last_append = std::max({commit, t.sync_watermark, applied_sync_lsn_});
        // The Empty verdicts: all of this member's, and the shipped ones (the donor's up to its S). Committed verdicts
        // are final on every member, so the union is right, and one of this member's above the new commit_lsn is kept
        // whether its Sync is queued or has applied: dropped, a late write to that slot would be taken.
        empty_lsns_.insert(t.empty_lsns.begin(), t.empty_lsns.end());
        state_.commit_lsn = commit;
        indexing_lsn_ = commit;
        state_.last_append_lsn = last_append;
        missing_lsns_.clear();
        for (int64_t l = commit + 1; l <= last_append; ++l)
            if (!empty_lsns_.contains(l)) missing_lsns_.insert(l);
        applied_sync_lsn_ = std::max(applied_sync_lsn_, t.sync_watermark);
        // Control state: merged, not adopted.
        if (t.session_term > state_.term) {
            state_.term = t.session_term;
            state_.client_token = t.client_token;
        }
        // The logins and aborts the snapshot covers are ones this member never committed: their commit-time effects
        // are taken from the tuple. Committed logins agree across members, so the union keeps login_rs_ ascending.
        for (auto const& [login_term, watermark] : t.logins) {
            login_rs_.emplace(login_term, watermark);
            durable_.logins.emplace(login_term, watermark);
        }
        login_fence_term_ =
            std::max({login_fence_term_, state_.term, login_rs_.empty() ? uint64_t{0} : login_rs_.rbegin()->first});
        aborted_upto_ = std::max(aborted_upto_, t.aborted_upto);
        // A logout the snapshot covers: without it this member would admit the logged-out client again.
        logged_out_term_ = std::max(logged_out_term_, t.logged_out_term);
        // The donor's fence is for a login whose outcome follows L in the log, which this member applies; its own is
        // kept, because a login that polled it may not have ended yet, and only a committed outcome lifts a fence.
        fence_term_ = std::max({fence_term_, t.fence_term, state_.term});
        durable_.fence_term = fence_term_;
        durable_.aborted_upto = aborted_upto_;
        durable_.logged_out_term = logged_out_term_;
        reclaimed_upto_ = std::max(reclaimed_upto_, commit); // a fetch at or below gets reclaimed_below
        // The Syncs this member committed at or below the snapshot: its log now starts after them. One above it,
        // committed behind the barrier, stays in the log and keeps its effects (above), so it is kept too.
        while (!sync_marks_.empty() && sync_marks_.front().raft_idx <= meta.raft_idx)
            sync_marks_.pop_front();
        // Its log is NuRaft's to compact once the install returns: a round's compaction runs here as on any member
        // (claim_round_compaction_locked()), and confirms it.
        installed_through_ = std::max(installed_through_, meta.raft_idx);
        // The snapshot may cover a LogCompacted or RetainOwner that cleared a member the last completed round named
        // behind, which this member then never applies: it forgets them all. A member it can't place holds its plans.
        completed_behind_.reset();
        // So too a round the snapshot covers: the acks and pins for it it covers aren't applied here, and the cut
        // after it would record members behind on them. A later round is applied in full.
        if (retention_round_ && retention_round_->entry <= meta.raft_idx) retention_round_.reset();
        // This member keeps its own committed owner pins. A ReleaseOwner it missed (it was behind the log) leaves a
        // pin that holds the journal at most up to craft_retain_max_slots (prune_owner_pins_locked()); a RetainOwner
        // it missed leaves this member's journal unpinned for that owner, and the install drops it below L anyway. A
        // RetainOwner appended at or below L is the snapshot's: it neither commits nor rolls back here any more.
        for (auto& [_, pin] : owner_pins_)
            pin.appended.erase(pin.appended.begin(), pin.appended.upper_bound(meta.raft_idx));
        std::erase_if(owner_pins_, [](auto const& e) { return e.second.empty(); });
        sync_durable_owner_pins_locked();
        read_gate_ = gate;
        last_periodic_sync_lsn_ = std::min(last_periodic_sync_lsn_, last_append);
        last_checkpoint_lsn_ = commit;
        persisted_durable_commit_ = commit;
        prune_undurable_owners_locked();
        replay_upto_ = std::max(replay_upto_, commit);
        durable_.term = state_.term;
        durable_.client_token = state_.client_token;
        durable_.durable_commit_lsn = commit;
        durable_.sync_watermark = std::max(durable_.sync_watermark, t.sync_watermark);
        durable_.empty_lsns = empty_lsns_;
        durable_.last_applied_raft_idx = std::max(durable_.last_applied_raft_idx, meta.raft_idx);
        durable_.journal_floor = commit;
        durable_.read_gate = gate;
        durable_.install_p = -1;
        durable_.install_gate_floor = -1;
        // The voided records at or below the new commit_lsn are ones recovery no longer reads; those above stay voided
        // until a write or fill replaces them.
        durable_.install_voided.erase(durable_.install_voided.begin(), durable_.install_voided.upper_bound(commit));
        // The RAFT entries at or below L are the snapshot's: applying a queued one again would replay it twice.
        restored_raft_idx_ = std::max(restored_raft_idx_, meta.raft_idx);
        // Their effects are the snapshot's, so their proposals are done. The slots they free (a Sync's voided ones, a
        // login's dropped ones, chosen at their commit) are freed below, once the image no longer holds the entries:
        // truncate() skipped them, since they are Empty or above the truncated tail already. Kept on the device until
        // then, because a completion whose save fails is retried and finds the queue without them.
        std::erase_if(apply_queue_, [this, &meta, &covered](PendingApply& e) {
            if (e.lsn > meta.raft_idx) return false;
            install_covered_frees_.insert(install_covered_frees_.end(), e.to_free.begin(), e.to_free.end());
            covered.push_back(std::move(e.ctx));
            return true;
        });
        // The queued entries left are above L, committed since the barrier went up or the restart that found it. A
        // Sync's commit-time effects (its verdicts, the slots it spans marked missing, the tail it raises) were made
        // on the state replaced above, so they are made again on the snapshot's, in log order, as its commit made
        // them: else its apply would advance commit_lsn over slots nothing marks missing, and a late write to a slot
        // it voided would be taken. Its frees stay its apply's. A login's (its truncation, its fence and history)
        // survive: the history is merged, and its watermark is at or above S.
        for (auto const& e : apply_queue_) {
            if (e.type != CraftEntryType::SyncRSCommitLSN) continue;
            for (int64_t l : e.empty_slots)
                missing_lsns_.erase(l);
            empty_lsns_.insert(e.empty_slots.begin(), e.empty_slots.end());
            durable_.empty_lsns.insert(e.empty_slots.begin(), e.empty_slots.end());
            for (int64_t l = last_append + 1; l <= e.rs_commit_lsn; ++l)
                if (!empty_lsns_.contains(l)) missing_lsns_.insert(l);
            last_append = std::max(last_append, e.rs_commit_lsn);
            applied_sync_lsn_ = std::max(applied_sync_lsn_, e.rs_commit_lsn);
            durable_.sync_watermark = std::max(durable_.sync_watermark, e.rs_commit_lsn);
        }
        state_.last_append_lsn = last_append;
        term = state_.term;
    }
    for (auto const& ctx : covered)
        complete_proposal(ctx, ok());
    // A login() waiting for its term to apply may find the snapshot installed it.
    wake_login_waiters();
    {
        std::lock_guard lk{overlay_mu_};
        overlay_.clear();
        overlay_extent_.clear();
    }
    if (auto r = detail::sync_get(persist_state()); !r) {
        // The barrier stays up, and so does its image: the install sentinel, P and the voided records, with this
        // attempt's gate as the floor. Left completed in memory, any later save (a region's checkpoint in a
        // replacement transfer) would write a finite gate and no P under a partly replaced index, and a crash would
        // restore it without the barrier. Saved again before a replacement transfer replaces or frees anything
        // (begin_snapshot_install()), and a retried completion recomputes the rest.
        {
            std::lock_guard lk{state_mu_};
            auto const floor = std::max(barrier_image.install_gate_floor, gate);
            // The held blocks are the ones now, not the barrier's: some may have been freed since, and an image listing
            // one again would free it twice after a restart.
            auto held = std::move(durable_.held_blocks);
            durable_ = std::move(barrier_image);
            durable_.held_blocks = std::move(held);
            durable_.install_gate_floor = floor;
            durable_.raft_term = std::max(durable_.raft_term, raft_term_.load(std::memory_order_acquire)); // only rises
            // The owner pins as they are now, not the barrier's: an owner entry may have committed while this save ran.
            sync_durable_owner_pins_locked();
            install_barrier_durable_ = false;
        }
        LOGE("snapshot install: persisting the completed state failed: {}; the barrier stays", r.error().message());
        return std::unexpected(r.error());
    }
    {
        std::lock_guard lk{state_mu_};
        persisted_reclaim_floor_ = std::max(persisted_reclaim_floor_, durable_.journal_floor);
        forget_journal_blocks_upto_locked(persisted_reclaim_floor_);
    }
    std::vector< int64_t > covered_frees;
    {
        std::lock_guard lk{state_mu_};
        covered_frees.swap(install_covered_frees_);
    }
    // After the persist, as finish_sync_rs_commit_lsn() frees after its verdicts are durable: the image no longer
    // holds the covered entries, so a restart can't apply one again and free the same blocks twice. A crash before
    // these frees leaks them.
    {
        std::lock_guard lk{state_mu_};
        for (int64_t lsn : covered_frees)
            forget_journal_blocks_locked(lsn);
    }
    for (int64_t lsn : covered_frees) {
        if (auto r = detail::sync_get(journal_->free_slot(lsn)); !r)
            LOGE("snapshot install: free_slot failed lsn={}: {} -- blocks may leak", lsn, r.error().message());
    }
    {
        std::lock_guard lk{state_mu_};
        for (int64_t lsn : covered_frees)
            if (auto it = awaiting_free_.find(lsn); it != awaiting_free_.end()) awaiting_free_.erase(it);
    }
    // The journal prefix up to this member's own commit, after the frees above read their records. The image's floor
    // already says it is gone: a failure only leaves records nothing reads, until the next reclaim passes them.
    if (auto r = detail::sync_get(journal_->reclaim_upto(own_commit));
        !r && r.error() != std::errc::operation_not_supported) {
        LOGW("snapshot install: reclaiming the journal to {} failed: {}", own_commit, r.error().message());
    }
    // The superseded blocks the new floor passes: no record names them any more.
    (void)detail::sync_get(release_held_blocks());
    // The entries committed during the install, decided now on the snapshot's control state, in log order, ahead of
    // any that commits from here on. Queued, not yet applied: the pause holds until below.
    release_install_held_commits();
    {
        std::lock_guard lk{apply_mu_};
        apply_paused_ = false;
    }
    {
        std::lock_guard lk{state_mu_};
        install_barrier_durable_ = false;
    }
    note_install_progress(0, 0);
    installing_.store(false);
    resume_apply_if_queued();
    release_catch_up_hold(true);
    LOGI("snapshot install complete at raft lsn {}: {} commit_lsn={} last_append_lsn={} read gate={} term={}",
         meta.raft_idx, control_only ? "control only," : "data and control,", commit, last_append, gate, term);
    return ok();
}

void CraftReplDev::release_install_held_commits() {
    for (;;) {
        InstallHeldCommit h;
        {
            std::lock_guard lk{apply_mu_};
            if (install_held_.empty()) {
                holding_for_install_ = false;
                return;
            }
            h = install_held_.front(); // a copy: it stays on the list until enqueue_apply() decides it
        }
        // Outside the lock, as nuraft delivers them; one that commits meanwhile is held behind it, in log order.
        enqueue_apply(std::move(h.entry), h.empty_slots, true /* replay */);
    }
}

void CraftReplDev::release_catch_up_hold(bool installed) {
    int64_t target;
    bool retry_due;
    {
        std::lock_guard lk{state_mu_};
        catch_up_held_ = false;
        if (installed) {
            // The journal and commit_lsn are the snapshot's: a budget spent, or an index failure, on the old ones no
            // longer applies. Slots above the snapshot's data watermark up to its sync watermark are missing now, and
            // reads wait for commit_lsn to reach the read gate, so catch-up starts now rather than at the next Sync.
            catch_up_index_pending_ = false;
            catch_up_failed_passes_ = 0;
            catch_up_backoff_ = k_catch_up_min_backoff;
            catch_up_reclaimed_below_ = -1;
            catch_up_target_ = std::max(catch_up_target_, state_.last_append_lsn);
        }
        target = catch_up_target_;
        retry_due = catch_up_retry_at_.has_value(); // the sweep starts it (retry_catch_up())
    }
    if (!retry_due) request_catch_up(target);
}

status CraftReplDev::checkpoint_for_install() {
    if (checkpoint_trigger_) {
        auto const cp = detail::sync_get(checkpoint_trigger_(true /* force */));
        if (!cp || !*cp) return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        return ok();
    }
    if (!indx_tbl_) return ok(); // no index: nothing to make durable (a test backend)
    if (!detail::sync_get(homestore::cp_mgr().trigger_cp_flush(true)))
        return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
    return ok();
}

void CraftReplDev::resume_apply_if_queued() {
    bool start;
    {
        std::lock_guard lk{apply_mu_};
        start = !apply_queue_.empty() && !apply_paused_ && !apply_stopped_ && !std::exchange(apply_running_, true);
    }
    if (start) detail::detach(drain_apply());
}

// ─── RetainFrom (resync.md 4.8) ──────────────────────────────────────────────

void CraftReplDev::sync_durable_pins_locked() {
    durable_.retain_pins.clear();
    for (auto const& [key, pin] : retain_pins_)
        durable_.retain_pins.push_back(
            CraftRetainPin{.raft_idx = key.first, .digest = key.second, .w = pin.w, .entry = pin.entry});
}

void CraftReplDev::pin_retain(int64_t raft_idx, uint32_t digest, int64_t w, int64_t entry) {
    std::lock_guard lk{state_mu_};
    auto const now = std::chrono::steady_clock::now();
    auto const [it, added] =
        retain_pins_.try_emplace({raft_idx, digest}, RetainPinState{.w = w, .since = now, .entry = entry});
    if (!added) {
        // A newer round's pin of the same snapshot: it takes the pin over, and its age starts again.
        if (entry <= it->second.entry) return;
        it->second.entry = entry;
        it->second.since = now;
        sync_durable_pins_locked();
        return;
    }
    sync_durable_pins_locked();
    LOGI("retain: pinned W={} for the snapshot at raft lsn {} (journal reclaimed up to {})", w, raft_idx,
         reclaimed_upto_);
}

void CraftReplDev::unpin_retain(int64_t raft_idx, uint32_t digest, int64_t entry) {
    {
        std::lock_guard lk{state_mu_};
        auto const it = retain_pins_.find({raft_idx, digest});
        if (it == retain_pins_.end() || (entry >= 0 && it->second.entry != entry)) return; // another round's
        retain_pins_.erase(it);
        sync_durable_pins_locked();
    }
    LOGI("retain: dropped the pin of the snapshot at raft lsn {} (its RetainFrom rolled back)", raft_idx);
    // Saved now, not with the next image: a checkpoint may have saved the pin, taken at pre-commit, and a restart
    // before the next save would restore it with its entry gone from the log, so nothing would ever release it (with
    // no retention limits set, it would hold the journal forever). A save that fails is logged; the next one writes it.
    detail::detach([](shared< CraftReplDev > self, int64_t raft_idx) -> async_status {
        if (auto r = co_await self->persist_state(); !r)
            LOGW("retain: saving the rolled-back pin's removal (snapshot at raft lsn {}) failed: {}", raft_idx,
                 r.error().message());
        co_return ok();
    }(shared_from_this(), raft_idx));
}

void CraftReplDev::release_retain(int64_t raft_idx, uint32_t digest, int64_t at) {
    std::lock_guard lk{state_mu_};
    auto const it = retain_pins_.find({raft_idx, digest});
    // A pin taken by a RetainFrom after this release in the log is a newer round's, which reached this member first.
    if (it == retain_pins_.end() || it->second.entry > at) return;
    retain_pins_.erase(it);
    sync_durable_pins_locked();
    LOGI("retain: released the pin of the snapshot at raft lsn {}", raft_idx);
}

bool CraftReplDev::holds_retain_pin(int64_t raft_idx, uint32_t digest) {
    std::lock_guard lk{state_mu_};
    prune_retain_pins_locked();
    return retain_pins_.contains({raft_idx, digest});
}

std::vector< CraftRetainPin > CraftReplDev::retain_pins() const {
    std::lock_guard lk{state_mu_};
    std::vector< CraftRetainPin > out;
    for (auto const& [key, pin] : retain_pins_)
        out.push_back(CraftRetainPin{.raft_idx = key.first, .digest = key.second, .w = pin.w, .entry = pin.entry});
    return out;
}

// ── owner pins ──

void CraftReplDev::sync_durable_owner_pins_locked() {
    durable_.owner_pins.clear();
    for (auto const& [owner, pin] : owner_pins_)
        if (pin.committed)
            durable_.owner_pins.push_back(
                CraftOwnerPin{.owner = owner, .w = pin.committed->first, .entry = pin.committed->second});
}

// A pin's change saved now, not with the next image: the entries or membership changes that made it may be covered by a
// checkpoint, so a restart wouldn't apply them again. Detached, and always started outside state_mu_, which
// persist_state() takes as it starts. A save that fails is logged; the next one writes it.
void CraftReplDev::save_state_detached(char const* what) {
    detail::detach([](shared< CraftReplDev > self, std::string what) -> async_status {
        if (auto r = co_await self->persist_state(); !r) LOGW("saving {} failed: {}", what, r.error().message());
        co_return ok();
    }(shared_from_this(), std::string{what}));
}

void CraftReplDev::pin_owner(boost::uuids::uuid const& owner, int64_t w, int64_t entry) {
    std::lock_guard lk{state_mu_};
    auto& pin = owner_pins_[owner];
    if (pin.committed && pin.committed->second >= entry) return; // a replay: its commit is in the pin already
    pin.appended.emplace(entry, w);
}

// Decided at commit, in log order, so every member holds the same entry, which the owner's release names: the latest
// committed RetainOwner's. An owner proposes one only while it holds no pin (tend_own_pin()), so a later one replaces a
// pin only where it was pruned (prune_owner_pins_locked()) or repeats it. One replayed below the pin (the log replay
// after a restart starts at HomeStore's checkpoint) changes nothing.
void CraftReplDev::commit_owner_pin(boost::uuids::uuid const& owner, int64_t w, int64_t entry) {
    {
        std::lock_guard lk{state_mu_};
        // It pins a snapshot it took after the last completed round's cut: it is back, wherever its W.
        if (completed_behind_ && entry > completed_behind_->entry && completed_behind_->members.erase(owner))
            LOGI("retention: member {} pinned W={} since the last completed round: no longer known behind",
                 boost::uuids::to_string(owner), w);
        // For the round under way, its highest W, kept with the round: a release before the cut doesn't undo it.
        if (retention_round_ && !retention_round_->cut_applied && retention_round_->behind.contains(owner)) {
            auto const [it, added] = retention_round_->returned.try_emplace(owner, w);
            if (!added) it->second = std::max(it->second, w);
        }
        auto& pin = owner_pins_[owner];
        pin.appended.erase(entry);
        if (pin.committed && pin.committed->second >= entry) return;
        pin.committed = std::pair{w, entry};
        sync_durable_owner_pins_locked();
        LOGI("owner pin: member {} pins W={} at {}", boost::uuids::to_string(owner), w, entry);
    }
    // Saved now: the entry goes through no apply, so nothing else writes the image before a RAFT checkpoint may cover
    // it, after which the log replay wouldn't apply it again.
    save_state_detached("an owner pin's RetainOwner");
}

void CraftReplDev::unpin_owner(boost::uuids::uuid const& owner, int64_t entry) {
    std::lock_guard lk{state_mu_};
    auto const it = owner_pins_.find(owner);
    if (it == owner_pins_.end() || it->second.appended.erase(entry) == 0) return;
    if (it->second.empty()) owner_pins_.erase(it);
    LOGI("owner pin: member {}'s RetainOwner at {} rolled back", boost::uuids::to_string(owner), entry);
}

void CraftReplDev::release_owner(boost::uuids::uuid const& owner, int64_t entry, int64_t at) {
    {
        std::lock_guard lk{state_mu_};
        auto const it = owner_pins_.find(owner);
        // No pin to release: pruned, or released in an image saved after this entry, which a restart replays the log
        // under. Its W is unknown then: a round under way naming the owner behind doesn't record it behind.
        if (it == owner_pins_.end() || !it->second.committed) {
            if (retention_round_ && !retention_round_->cut_applied && retention_round_->behind.contains(owner))
                retention_round_->returned[owner] = std::numeric_limits< int64_t >::max();
            if (completed_behind_) completed_behind_->members.erase(owner);
        }
        // A pin a later RetainOwner took isn't this release's: its owner releases that one in turn.
        if (it == owner_pins_.end() || !it->second.committed || it->second.committed->second > entry) return;
        it->second.committed.reset();
        if (it->second.empty()) owner_pins_.erase(it);
        sync_durable_owner_pins_locked();
    }
    LOGI("owner pin: member {} released its pin (at {})", boost::uuids::to_string(owner), at);
    // Saved now, as a RetainOwner is (commit_owner_pin()).
    save_state_detached("an owner pin's release");
}

// Dropped only while this member's configuration doesn't list the owner: a removal HomeStore's recovery replays may be
// followed by the owner's rejoin, whose pin the restored state holds. Unknown (no proposer yet, or the group going
// away): kept. A pin left behind, by this or a RetainOwner ordered after its owner's removal, holds the journal at most
// up to craft_retain_max_slots (prune_owner_pins_locked()).
void CraftReplDev::drop_owner_pin(boost::uuids::uuid const& owner) {
    if (!raft_proposer_) return;
    auto const members = raft_proposer_->config_members();
    if (members.empty() || std::ranges::find(members, owner) != members.end()) return;
    {
        std::lock_guard lk{state_mu_};
        auto const it = owner_pins_.find(owner);
        if (it == owner_pins_.end() || !it->second.committed) return;
        // Its pin goes. Appended RetainOwners are ordered after the removal: each pins at its commit; its W holds
        // meanwhile.
        it->second.committed.reset();
        if (it->second.empty()) owner_pins_.erase(it);
        sync_durable_owner_pins_locked();
    }
    LOGI("owner pin: member {} left the group: its pin goes", boost::uuids::to_string(owner));
    save_state_detached("a departed member's pin removal");
}

std::vector< CraftOwnerPin > CraftReplDev::owner_pins() const {
    std::lock_guard lk{state_mu_};
    std::vector< CraftOwnerPin > out;
    for (auto const& [owner, pin] : owner_pins_)
        if (auto const v = pin.view()) out.push_back(CraftOwnerPin{.owner = owner, .w = v->first, .entry = v->second});
    return out;
}

std::optional< CraftOwnerPin > CraftReplDev::committed_owner_pin(boost::uuids::uuid const& owner) const {
    std::lock_guard lk{state_mu_};
    auto const it = owner_pins_.find(owner);
    if (it == owner_pins_.end() || !it->second.committed) return std::nullopt;
    return CraftOwnerPin{.owner = owner, .w = it->second.committed->first, .entry = it->second.committed->second};
}

std::optional< CraftOwnerPin > CraftReplDev::owner_pin(boost::uuids::uuid const& owner) const {
    std::lock_guard lk{state_mu_};
    auto const it = owner_pins_.find(owner);
    if (it == owner_pins_.end()) return std::nullopt;
    auto const v = it->second.view();
    if (!v) return std::nullopt;
    return CraftOwnerPin{.owner = owner, .w = v->first, .entry = v->second};
}

// As a transfer's pin past its slot cap (prune_retain_pins_locked()), but never for its age: a receiver that catches up
// slowly keeps its pin while it costs no more journal than the cap. Past it, the journal wins: the owner may then lack
// slots this member reclaims (catch-up reports them, craft_catch_up_reclaimed_below), which only a snapshot or a
// partition move brings back. Saved with the next image, as a transfer pin's drop is: a restart that brings it back
// drops it again.
void CraftReplDev::prune_owner_pins_locked() {
    auto const max_slots = static_cast< int64_t >(HB_DYNAMIC_CONFIG(craft_retain_max_slots));
    if (max_slots <= 0 || owner_pins_.empty()) return;
    auto const past_cap = [this, max_slots](int64_t w) { return state_.last_append_lsn - w > max_slots; };
    bool changed = false;
    for (auto it = owner_pins_.begin(); it != owner_pins_.end();) {
        auto& pin = it->second;
        int64_t dropped = -1; // the highest W dropped for this owner
        bool any = false;
        if (pin.committed && past_cap(pin.committed->first)) {
            dropped = pin.committed->first;
            any = true;
            pin.committed.reset();
            changed = true; // in the image
        }
        // An appended RetainOwner holds its W on the floor too (reclaim_floor_locked()) until it commits or rolls back,
        // which a stalled log may not do soon: capped alike. Should it commit later, the pin it takes is past the cap
        // and goes at the next prune; its rollback finds nothing to remove.
        for (auto a = pin.appended.begin(); a != pin.appended.end();) {
            if (!past_cap(a->second)) {
                ++a;
                continue;
            }
            dropped = std::max(dropped, a->second);
            any = true;
            a = pin.appended.erase(a);
        }
        if (!any) {
            ++it;
            continue;
        }
        LOGE(
            "owner pin: dropped member {}'s pin W={}: it holds more than craft_retain_max_slots={} journal slots; that "
            "member may now miss slots this one reclaims, and need a snapshot or a partition move",
            boost::uuids::to_string(it->first), dropped, max_slots);
        if (auto const [at, added] = owner_pins_pruned_at_.try_emplace(it->first, dropped); !added)
            at->second = std::max(at->second, dropped);
        ++owner_pins_pruned_;
        if (pin.empty()) {
            it = owner_pins_.erase(it);
        } else {
            ++it;
        }
    }
    if (changed) sync_durable_owner_pins_locked();
}

bool CraftReplDev::snapshot_receiving() {
    std::lock_guard lk{state_mu_};
    return snapshot_receiving_locked();
}

// An install's read gate is at least its transfer's W_hi (complete_snapshot_install()), persisted, so the member
// reports itself until its commit_lsn passes it.
bool CraftReplDev::snapshot_receiving_locked() {
    (void)pending_joiner_locked(); // records a joiner that reached the swap point, clearing the flag
    if (installing_.load(std::memory_order_acquire) || durable_.joiner != 0) return true;
    return read_gate_ >= 0 && read_gate_ != k_install_in_progress && state_.commit_lsn < read_gate_;
}

void CraftReplDev::tend_own_pin() {
    if (!raft_proposer_ || faulted_.load(std::memory_order_acquire) || installing_.load(std::memory_order_acquire))
        return;
    if (own_pin_in_flight_.exchange(true)) return;
    auto const me = raft_proposer_->my_id();
    CraftEntryHeader hdr{CraftEntryType::RetainOwner};
    std::vector< uint8_t > key;
    {
        std::lock_guard lk{state_mu_};
        bool const receiving = snapshot_receiving_locked();
        auto const it = owner_pins_.find(me);
        bool const any = it != owner_pins_.end() && !it->second.empty();
        // Not again at a W this member's own pin was pruned at: a member stuck there would only pin and lose it again.
        auto const pruned = owner_pins_pruned_at_.find(me);
        bool const progressed = pruned == owner_pins_pruned_at_.end() || state_.commit_lsn > pruned->second;
        if (receiving && !any && progressed) {
            key = serialize_retain_owner(me, state_.commit_lsn); // everything above what it holds
        } else if (!receiving && any && it->second.committed) {
            // Released by the entry that took it, once committed: one still only appended commits first (then this
            // runs again), or rolls back.
            hdr.type = CraftEntryType::ReleaseOwner;
            key = serialize_release_owner(me, it->second.committed->second);
        }
    }
    if (key.empty()) {
        own_pin_in_flight_.store(false);
        return;
    }
    detail::detach([](shared< CraftReplDev > self, CraftEntryHeader hdr, std::vector< uint8_t > key) -> async_status {
        // Cleared however the proposal ends, a throw included (detach() swallows it): the next sweep tries again.
        struct clear_in_flight {
            CraftReplDev* dev;
            ~clear_in_flight() { dev->own_pin_in_flight_.store(false); }
        } const guard{self.get()};
        auto const r =
            co_await self->raft_proposer_->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)},
                                                   sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
        if (!r) {
            LOGW("owner pin: proposing this member's {} failed: {}; tried again",
                 hdr.type == CraftEntryType::RetainOwner ? "pin" : "release", r.error().message());
        }
        co_return ok();
    }(shared_from_this(), hdr, std::move(key)));
}

void CraftReplDev::prune_retain_pins_locked() {
    if (retain_pins_.empty()) return;
    auto const timeout = std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_retain_timeout_s)};
    auto const max_slots = static_cast< int64_t >(HB_DYNAMIC_CONFIG(craft_retain_max_slots));
    auto const now = std::chrono::steady_clock::now();
    bool changed = false;
    for (auto it = retain_pins_.begin(); it != retain_pins_.end();) {
        auto const& pin = it->second;
        char const* why = nullptr;
        if (timeout.count() > 0 && now - pin.since > timeout) {
            why = "it is older than craft_retain_timeout_s";
        } else if (max_slots > 0 && state_.last_append_lsn - pin.w > max_slots) {
            why = "it holds more than craft_retain_max_slots journal slots";
        }
        if (!why) {
            ++it;
            continue;
        }
        LOGW("retain: dropped the pin W={} of the snapshot at raft lsn {}: {}; that transfer may not complete", pin.w,
             it->first.first, why);
        it = retain_pins_.erase(it);
        changed = true;
    }
    if (changed) sync_durable_pins_locked();
}

async_status CraftReplDev::propose_retain(int64_t raft_idx, uint32_t digest, int64_t w) {
    if (!raft_proposer_) co_return std::unexpected(make_error_condition(std::errc::not_supported));
    CraftEntryHeader hdr{CraftEntryType::RetainFrom};
    auto key = serialize_retain_from(raft_idx, digest, w);
    co_return co_await raft_proposer_->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)},
                                               sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
}

async_status CraftReplDev::propose_release_retain(int64_t raft_idx, uint32_t digest) {
    if (!raft_proposer_) co_return std::unexpected(make_error_condition(std::errc::not_supported));
    CraftEntryHeader hdr{CraftEntryType::ReleaseRetain};
    auto key = serialize_release_retain(raft_idx, digest);
    co_return co_await raft_proposer_->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)},
                                               sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
}

async_result< std::vector< QuorumLsnResponse > > CraftReplDev::poll_members(uint32_t timeout_ms) {
    if (!peer_fetcher_) co_return std::vector< QuorumLsnResponse >{};
    uint64_t term;
    {
        std::lock_guard lk{state_mu_};
        term = state_.term;
    }
    // Every member's reply, not the first majority's: the pin round needs each receiver's progress.
    co_return co_await peer_fetcher_->poll_every_member_lsns(term, timeout_ms);
}

async_result< bool > CraftReplDev::sources_hold_above(int64_t w, std::vector< craft::peer_id_t > const& sources,
                                                      uint32_t timeout_ms) {
    {
        std::lock_guard lk{state_mu_};
        // The running reclaim's floor counts: the pin taken since doesn't stop it.
        if (std::max(reclaimed_upto_, reclaim_target_) > w) co_return false;
    }
    // Not failed closed without slot fetching (no fetcher, or one that only polls, as the production one does until
    // S9), because the receiver then fetches nothing above W from any source either: what a source reclaimed can't be
    // missed, and the receiver's read gate stays shut until its commit reaches W_hi. Refusing would instead leave a
    // member behind the RAFT compaction with no way to catch up its log. The sources are checked once slots can be
    // fetched, before the receiver can fetch from them.
    auto const unchecked = [&] {
        LOGW("retain: no slot fetching here: {} journal source(s) not checked against W={}; the receiver fetches "
             "nothing above it until it is wired",
             sources.size(), w);
        return true;
    };
    if (!peer_fetcher_) co_return unchecked();
    // Each source must answer a fetch of w + 1: fetch_data refuses a slot reclaimed, or being reclaimed, outright, an
    // Empty one too, so any answer shows the source's journal floor is at or below w and no reclaim past w runs there.
    // A fetch may return without a slow member: asked again, up to three times, before its silence fails the check.
    std::set< craft::peer_id_t > missing{sources.begin(), sources.end()};
    for (int attempt = 0; attempt < 3 && !missing.empty(); ++attempt) {
        auto fetched = co_await peer_fetcher_->fetch_from_quorum({w + 1}, timeout_ms);
        if (!fetched && fetched.error() == std::errc::not_supported) co_return unchecked();
        if (!fetched) co_return std::unexpected(fetched.error());
        for (auto const& f : *fetched)
            missing.erase(f.member);
    }
    for (auto const& m : missing)
        LOGW("retain: source {} shows no slot {}: it reclaimed past W, or didn't answer", boost::uuids::to_string(m),
             w + 1);
    co_return missing.empty();
}

} // namespace homeblocks
