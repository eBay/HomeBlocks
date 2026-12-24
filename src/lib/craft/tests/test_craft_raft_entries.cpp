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

// Unit tests for CraftReplDev's two RAFT entry applies -- SyncRSCommitLSN (S5 / SDSTOR-22886) and
// InternalLogin (S5 / SDSTOR-22887) -- and their on_commit dispatch.
//
// SyncRSCommitLSN tests verify:
//   - client_token is carried on the entry for observability only -- it is NOT gated against local state,
//     regardless of what InternalLogin has (or hasn't) established, since SyncRSCommitLSN applies before
//     the InternalLogin that would set it (see the inline comment at the call site for why)
//   - empty_slots are range-validated against rs_commit_lsn and reconciled into empty_lsns_/missing_lsns_
//   - commit_lsn/last_append_lsn advance directly when there's no gap to catch up on
//   - fetch_data is invoked with exactly the missing LSNs when behind, and its response is persisted
//   - a peer response naming an unrequested or duplicate LSN is rejected as a whole batch
//   - catch-up is best-effort: a failed fetch, a failed write_slot, or no peer_fetcher_ at all leaves the
//     affected LSN(s) missing; commit_lsn stalls just below the first unresolved Missing slot (Empty
//     slots are skipped over), never advancing past it regardless of rs_commit_lsn
//   - commit_lsn never decrements
//   - on_commit parses a real serialized SyncRSCommitLSN entry and dispatches correctly (and rejects
//     malformed header/key blobs without touching state)
//   - a checkpoint trigger (SDSTOR-22888) fires once commit_lsn has advanced by at least
//     checkpoint_lsn_interval_ since the last trigger (accumulating across calls, not just within
//     one), is a no-op when unwired, and a trigger failure is logged but never fails the apply
//
// InternalLogin tests verify:
//   - on_commit dispatches to apply_internal_login, which sets client_token/term
//   - a wrong-size key or one of another version is rejected, state untouched
//   - a newer InternalLogin replaces the session; one whose term isn't newer is ignored outright, and its
//     proposal fails STALE_TERM
//   - one whose watermark is below a Sync committed ahead of it is rejected at commit, without fencing
//   - once applied, write()'s term-fence check reflects the new term end-to-end
//   - InternalLogin establishing a new client_token has no bearing on SyncRSCommitLSN applies -- old or
//     new token, the apply proceeds the same either way
//
// CreateVolume (SDSTOR-22894) codec tests verify a serialized entry round-trips, and a key whose size
// disagrees with its declared member/name counts is rejected.
//
// This TU defines SISL_LOGGING_DEF for the homeblocks module because it compiles craft_repl_dev.cpp
// directly (same pattern as test_craft_truncate.cpp).

#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/string_generator.hpp>
#include <gtest/gtest.h>
#include <homestore/crc.hpp>
#include <algorithm>
#include <cstring>
#include <deque>
#include <future>
#include <map>
#include <optional>
#include <set>
#include <thread>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include "craft/craft_repl_dev.hpp"
#include "coro_helpers.hpp"
#include "home_blks_config.hpp"
#include "craft/craft_snapshot.hpp"
#include "mock_journal_backend.hpp"

SISL_LOGGING_DEF(HOMEBLOCKS_LOG_MODS)
SISL_OPTIONS_ENABLE(logging)
SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)

namespace homeblocks {
namespace {

static constexpr uint32_t k_page_size = 4096;

// ── journal mock ──────────────────────────────────────────────────────────────
//
// Backed by a std::map so tests can inspect exactly which LSNs got persisted during catch-up.
// fail_on_write optionally injects an I/O error for a specific LSN.

class MockCraftJournalBackend : public CraftJournalBackend {
public:
    std::map< int64_t, JournalSlot > slots;
    std::optional< int64_t > fail_on_write;
    std::errc write_error{std::errc::io_error}; // what fail_on_write fails with
    int free_data_calls{0};
    std::function< void(int64_t) > on_write; // runs inside write_slot, to apply an Empty verdict mid-write
    std::function< void() > on_free;         // runs inside free_data, to look at the durable image at that moment
    bool fail_tail{false};
    std::optional< int64_t > fail_read;           // read_slot of this lsn fails with read_error
    std::errc read_error{std::errc::io_error};    // what fail_read fails with
    std::vector< std::vector< uint8_t > > stored; // the payload of every alloc_write_data(), in order

    int refused_spawns{0}; // spawn() declines this many times, as a backend with no other reactor would
    bool spawn(std::function< void() > fn) override {
        if (refused_spawns > 0) {
            --refused_spawns;
            return false;
        }
        fn();
        return true;
    }

    std::function< void() > on_alloc; // runs inside alloc_write_data(), while the allocation is in flight
    async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const& data, lba_count_t) override {
        if (on_alloc) on_alloc();
        auto& bytes = stored.emplace_back();
        for (auto const& iov : data.iovs) {
            auto const* b = static_cast< uint8_t const* >(iov.iov_base);
            bytes.insert(bytes.end(), b, b + iov.iov_len);
        }
        co_return homestore::multi_blk_id{};
    }

    async_status write_slot(int64_t lsn, uint64_t term, lba_t lba, lba_count_t len, homestore::multi_blk_id /* blkid */,
                            bool all_zeros, std::vector< homestore::csum_t > const& csums) override {
        if (on_write) on_write(lsn);
        if (fail_on_write && *fail_on_write == lsn) co_return std::unexpected(std::make_error_condition(write_error));
        slots[lsn] = JournalSlot{
            .lsn = lsn, .term = term, .all_zeros = all_zeros, .lba_off_bytes = lba, .len_bytes = len, .csums = csums};
        co_return ok();
    }

    bool hold_read{false}; // the next read_slot() waits at read_gate
    sisl::async::value_awaitable< bool > read_gate;
    async_result< JournalSlot > read_slot(int64_t lsn) override {
        if (std::exchange(hold_read, false)) {
            return [](MockCraftJournalBackend& self, int64_t lsn) -> async_result< JournalSlot > {
                co_await self.read_gate;
                co_return co_await mock_read_slot(self, lsn);
            }(*this, lsn);
        }
        if (fail_read && *fail_read == lsn) {
            return [](std::errc e) -> async_result< JournalSlot > {
                co_return std::unexpected(std::make_error_condition(e));
            }(read_error);
        }
        return mock_read_slot(*this, lsn);
    }

    std::vector< homestore::blk_num_t > freed; // the first block of every free_data() of a valid blkid
    async_status free_data(homestore::multi_blk_id blkid) override {
        ++free_data_calls;
        if (blkid.is_valid()) freed.push_back(blkid.to_single_blkid().blk_num());
        if (on_free) on_free();
        co_return ok();
    }

    async_status free_slot(int64_t lsn) override { return mock_free_slot(*this, lsn); }

    // Every byte a read returns, if set; reads aren't supported otherwise. on_read runs once a read has filled its
    // buffer, before it returns (a free that lands during the read).
    std::optional< uint8_t > read_fill;
    std::function< void() > on_read;
    async_status read_data(homestore::multi_blk_id, sisl::sg_list& sg) override {
        if (!read_fill) co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
        for (auto const& v : sg.iovs)
            std::memset(v.iov_base, *read_fill, v.iov_len);
        if (on_read) std::exchange(on_read, nullptr)();
        co_return ok();
    }

    // The blocks committed, as {first block, recovering}.
    std::vector< std::pair< homestore::blk_num_t, bool > > commits;
    bool fail_commit{false};
    status commit_data(homestore::multi_blk_id const& blkid, bool recovering) override {
        if (fail_commit) return std::unexpected(std::make_error_condition(std::errc::io_error));
        if (!blkid.is_valid()) return ok(); // as the HomeStore backend: nothing allocated
        commits.emplace_back(blkid.to_single_blkid().blk_num(), recovering);
        return ok();
    }

    async_result< int64_t > tail_lsn() override {
        if (fail_tail) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        co_return slots.empty() ? -1 : slots.rbegin()->first;
    }

    // Journal reclaim: drops the slots <= upto.
    int64_t reclaimed{-1};
    int reclaim_calls{0};
    bool reclaim_unsupported{false};
    bool fail_reclaim{false};
    bool hold_reclaim{false}; // the next reclaim waits at reclaim_gate
    sisl::async::value_awaitable< bool > reclaim_gate;
    async_status reclaim_upto(int64_t upto) override {
        ++reclaim_calls;
        if (std::exchange(hold_reclaim, false)) co_await reclaim_gate;
        if (reclaim_unsupported)
            co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
        if (fail_reclaim) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        slots.erase(slots.begin(), slots.upper_bound(upto));
        reclaimed = std::max(reclaimed, upto);
        co_return ok();
    }
    int64_t reclaimed_upto() const override { return reclaimed; }

    bool has_slot(int64_t lsn) const { return slots.count(lsn) > 0; }
};

// A peer serves a data slot's bytes with it (catch-up and pre-resolution refuse a data slot without them): a slot a
// test built without any gets a zero-filled buffer of its length. Shared and never written, so slots can be copied.
// Its checksums are made to match, as a requester checks them (one per page), with the seed craft_repl_dev.cpp sums
// with.
static constexpr homestore::csum_t k_test_crc16_seed = 0x8005;
inline void seal_payload(JournalSlot& slot) {
    auto const* bytes = static_cast< uint8_t const* >(slot.data.iovs.at(0).iov_base);
    slot.csums.clear();
    for (uint32_t off = 0; off < slot.len_bytes; off += k_page_size)
        slot.csums.push_back(crc16_t10dif(k_test_crc16_seed, bytes + off, k_page_size));
}
inline void attach_payload(JournalSlot& slot) {
    if (slot.is_empty || slot.all_zeros || slot.len_bytes == 0 || slot.data.size != 0) return;
    static std::vector< uint8_t > zeros(1 << 20, 0);
    slot.data = sisl::sg_list{.size = slot.len_bytes, .iovs = {iovec{zeros.data(), slot.len_bytes}}};
    seal_payload(slot);
}

// ── peer fetcher mock ─────────────────────────────────────────────────────────
//
// Records the LSN list it was last called with; returns a programmable response or an injected error.

class MockCraftPeerFetcher : public CraftPeerFetcher {
public:
    std::vector< int64_t > last_requested;
    uint32_t last_timeout_ms{0};
    std::vector< JournalSlot > response;
    bool should_fail{false};
    // When set, the next fetch_data() waits for fetch_gate before replying: a catch-up runner suspended mid-fetch.
    bool hold_fetch{false};
    sisl::async::value_awaitable< bool > fetch_gate;
    bool should_throw{false}; // fetch_data() throws, as a transport bug might

    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t /* term */, bool /* is_login */) override {
        co_return RsCommitLsnReply{};
    }

    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >& lsns,
                                                          uint32_t timeout_ms) override {
        last_requested = lsns;
        last_timeout_ms = timeout_ms;
        if (std::exchange(hold_fetch, false)) co_await fetch_gate;
        if (should_throw) throw std::runtime_error("fetch_data threw");
        if (should_fail) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        auto out = response;
        if (send_payload)
            for (auto& slot : out)
                attach_payload(slot);
        co_return out;
    }

    bool send_payload{true}; // data slots in responses carry their bytes (attach_payload())
    // fetch_range: a scripted response queue when non-empty; otherwise the default (delegates to fetch_data). Every
    // request's ranges are recorded. When hold_range is set, the next one waits for range_gate first.
    std::deque< result< FetchRangeResult > > range_script;
    std::vector< std::vector< LsnRange > > range_requests;
    bool hold_range{false};
    sisl::async::value_awaitable< bool > range_gate;
    std::function< void() > on_range; // runs inside fetch_range, while the request is out
    async_result< FetchRangeResult > fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                 uint32_t timeout_ms) override {
        range_requests.push_back(ranges);
        if (auto hook = std::exchange(on_range, nullptr)) hook();
        if (std::exchange(hold_range, false)) co_await range_gate;
        if (!range_script.empty()) {
            auto r = std::move(range_script.front());
            range_script.pop_front();
            if (r && send_payload)
                for (auto& slot : r->slots)
                    attach_payload(slot);
            co_return r;
        }
        co_return co_await CraftPeerFetcher::fetch_range(std::move(ranges), max_bytes, timeout_ms);
    }

    // Not exercised by this file -- pre_resolve_slots's quorum broadcast is covered by
    // test_craft_pre_resolution.cpp's own mock.
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t >, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }

    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t, bool, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
};

// ── checkpoint trigger mock ───────────────────────────────────────────────────
//
// Records call count / last `force` value; fail_next injects a one-shot error.

struct MockCraftCheckpointTrigger {
    int call_count{0};
    bool last_force{false};
    bool fail_next{false};
    bool flushed{true}; // false: the request coalesced with a flush already running
    bool hold{false};   // the next trigger waits at gate
    sisl::async::value_awaitable< bool > gate;

    async_result< bool > operator()(bool force) {
        ++call_count;
        last_force = force;
        if (std::exchange(hold, false)) co_await gate;
        if (fail_next) {
            fail_next = false;
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
        co_return flushed;
    }
};

// ── wire-format helpers for the on_commit dispatch tests ─────────────────────

sisl::blob as_blob(std::vector< uint8_t >& buf) { return sisl::blob{buf.data(), static_cast< uint32_t >(buf.size())}; }

std::vector< uint8_t > make_header(CraftEntryType type) {
    std::vector< uint8_t > buf(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(buf.data())->type = type;
    return buf;
}

// term is the session the Sync was proposed in: the initial session unless a test logs in ahead of it.
std::vector< uint8_t > make_sync_rs_commit_lsn_key(int64_t rs_commit_lsn, uint64_t client_token,
                                                   const std::vector< int64_t >& empty_slots, uint64_t term = 0,
                                                   uint64_t login_term = 0) {
    std::vector< uint8_t > buf(sync_rs_commit_lsn_key_size(empty_slots.size(), login_term != 0));
    serialize_sync_rs_commit_lsn(buf.data(), rs_commit_lsn, client_token, term, empty_slots, login_term);
    return buf;
}

std::vector< uint8_t > make_internal_login_key(uint64_t client_token, uint64_t term, int64_t rs_commit_lsn = -1) {
    std::vector< uint8_t > buf(sizeof(InternalLoginPayload));
    serialize_internal_login(buf.data(), client_token, term, rs_commit_lsn);
    return buf;
}

} // namespace

// craft_repl_dev.hpp friends this exact type (homeblocks::CraftRaftEntriesTest) so it can call the
// private apply_sync_rs_commit_lsn directly -- it must NOT sit in the anonymous namespace above, or it
// would be a distinct, unrelated type from the friend's perspective.

// ── test fixture ─────────────────────────────────────────────────────────────

class CraftRaftEntriesTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr);
    }
    void TearDown() override { EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{}); }

    auto do_apply(int64_t rs_commit_lsn, uint64_t client_token, std::vector< int64_t > empty_slots = {}) {
        return homeblocks::detail::sync_get(
            dev_->apply_sync_rs_commit_lsn(rs_commit_lsn, client_token, std::move(empty_slots)));
    }
    // Commits an InternalLogin at `term` with watermark rs_commit_lsn, as RAFT would; it applies at once.
    void commit_login(uint64_t term, int64_t rs_commit_lsn) {
        auto header = make_header(CraftEntryType::InternalLogin);
        auto key = make_internal_login_key(/*client_token=*/1, term, rs_commit_lsn);
        dev_->raft_listener().on_commit(1, as_blob(header), as_blob(key), {}, {});
    }

    // ── durable state (S8) ──
    // A device with a state store, over a fresh journal mock: replaces dev_ and journal_.
    MockCraftStateStore* with_store() {
        auto store = std::make_unique< MockCraftStateStore >();
        auto* raw = store.get();
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr, std::move(store));
        return raw;
    }

    // A restart: a device over this journal content and this image (nullopt: none ever persisted), recovered through
    // the production restart path. Replaces dev_ and journal_; every mock completes inline, so recovery has finished
    // on return.
    MockCraftStateStore* restart(std::optional< CraftDurableState > image, std::map< int64_t, JournalSlot > slots) {
        auto* store = with_store();
        store->saved = std::move(image);
        journal_->slots = std::move(slots);
        dev_->trigger_on_restart();
        return store;
    }

    // Commits one RAFT entry at raft_lsn through the listener, as HomeStore does.
    void commit(int64_t raft_lsn, std::vector< uint8_t > header, std::vector< uint8_t > key) {
        cintrusive< homestore::repl_req_ctx > ctx{};
        dev_->raft_listener().on_commit(raft_lsn, as_blob(header), as_blob(key), {}, ctx);
    }

    void fault() { dev_->fault(); }

    // A SyncRSCommitLSN of the initial session at raft_lsn, committed through the listener.
    void commit_sync(int64_t raft_lsn, int64_t rs_commit_lsn) {
        commit(raft_lsn, make_header(CraftEntryType::SyncRSCommitLSN),
               make_sync_rs_commit_lsn_key(rs_commit_lsn, /*client_token=*/0, /*empty_slots=*/{}));
    }
    // Records a committed Sync for the log compaction, as its commit does.
    void note_sync_mark(int64_t watermark, int64_t raft_idx) {
        std::lock_guard lk{dev_->state_mu_};
        dev_->note_sync_mark_locked(watermark, raft_idx);
    }

    // Holds every commit advance until the lock is released: a Sync's apply waits in its own
    // (advance_commit_for_sync()), so the entries committed behind it stay queued. Catch-up runs off the queue, so a
    // held fetch no longer holds it.
    AsyncMutex::Lock hold_commits() {
        auto lock = dev_->commit_mutex().try_lock();
        EXPECT_TRUE(lock.has_value());
        return std::move(*lock);
    }

    // The catch-up runner's private steps (friendship doesn't reach the TEST_F bodies).
    auto install(JournalSlot slot) { return homeblocks::detail::sync_get(dev_->install_fetched_slot(slot)); }
    // HomeBlocks' timer sweeping the catch-up backoff at `now` (expire_overdue() uses the real clock).
    void retry_catch_up_at(std::chrono::steady_clock::time_point now) { dev_->retry_catch_up(now); }
    int failed_catch_up_passes() {
        std::lock_guard lk{dev_->state_mu_};
        return dev_->catch_up_failed_passes_;
    }
    // The backoff the next pass without progress waits.
    std::chrono::milliseconds next_catch_up_backoff() {
        std::lock_guard lk{dev_->state_mu_};
        return dev_->catch_up_backoff_;
    }

public:
    // Public: a detached coroutine in a test body reaches it through a pointer to this fixture.
    async_status persist() { return dev_->persist_state(); }

protected:
    MockCraftJournalBackend* journal_{nullptr};
    MockCraftPeerFetcher fetcher_;
    MockCraftCheckpointTrigger trigger_;
    std::shared_ptr< CraftReplDev > dev_;
};

namespace {

// ── client_token is not gated ─────────────────────────────────────────────────

// client_token is carried for observability only -- a mismatch must NOT block the apply. See the inline
// comment in apply_sync_rs_commit_lsn (under state_mu_) for why: SyncRSCommitLSN applies before the
// InternalLogin that would establish state_.client_token, so an equality-fence here would make login
// itself unreachable.
TEST_F(CraftRaftEntriesTest, ClientTokenMismatchDoesNotBlockApply) {
    dev_->seed_lsns(5, {3});
    auto r = do_apply(/*rs_commit_lsn=*/100, /*client_token=*/999);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->last_append_lsn(), 100);
    EXPECT_EQ(dev_->commit_lsn(), 2); // stalls at lsn=3, still missing -- no peer_fetcher_ wired
}

// ── empty_slots range validation ──────────────────────────────────────────────

// A negative LSN in empty_slots is nonsensical for a SyncRSCommitLSN verdict -- reject the whole apply,
// the same all-or-nothing gate as a token mismatch, before any state is touched.
TEST_F(CraftRaftEntriesTest, RejectsEmptySlotWithNegativeLSN) {
    dev_->seed_lsns(5, {3});
    auto r = do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0, /*empty_slots=*/{-1});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INVALID_ENTRY));
    EXPECT_EQ(dev_->commit_lsn(), -1);
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_EQ(dev_->missing_count(), 1u);
}

// An empty_slots entry above rs_commit_lsn names a slot the leader never pre-resolved (S5 only resolves
// up to the LSN it proposes) -- reject the whole apply rather than let it poison empty_lsns_ for a slot
// that hasn't even been reached yet.
TEST_F(CraftRaftEntriesTest, RejectsEmptySlotAboveRSCommitLSN) {
    dev_->seed_lsns(5, {3});
    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{6});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INVALID_ENTRY));
    EXPECT_EQ(dev_->commit_lsn(), -1);
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_EQ(dev_->missing_count(), 1u);
}

// ── empty_slots reconciliation ────────────────────────────────────────────────

TEST_F(CraftRaftEntriesTest, EmptySlotsReconciled) {
    dev_->seed_lsns(5, {3});
    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(dev_->is_empty_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_EQ(dev_->commit_lsn(), 5);
    // lsn=3 was missing -- never had local data, so verdicting it Empty must not free anything.
    EXPECT_EQ(journal_->free_data_calls, 0);
}

TEST_F(CraftRaftEntriesTest, EmptySlotOverLocalDataFreesBlock) {
    dev_->seed_lsns(5, {});
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(dev_->is_empty_slot(3));
    EXPECT_EQ(journal_->free_data_calls, 1);
}

// A verdict for a slot this replica already applied (<= commit_lsn) must not free its blocks: the index still
// points at them. Apply refuses and faults the partition instead (C3).
TEST_F(CraftRaftEntriesTest, EmptySlotAtOrBelowCommitLsnFaultsInsteadOfFreeing) {
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_FALSE(dev_->is_empty_slot(3));
    EXPECT_TRUE(dev_->is_faulted());
}

// The fault's mark is a synchronous meta-blk write: a Sync that faults at commit makes it once its locks are released,
// so that ops waiting for them don't wait for the write too.
TEST_F(CraftRaftEntriesTest, ASyncThatFaultsAtCommitMarksTheRecordOutsideItsLocks) {
    auto* store = with_store();
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};
    std::future< int64_t > other;   // an op from another thread, kept until the device's locks are released
    std::optional< bool > unlocked; // false once any mark the store is asked for finds the lock held
    store->on_mark = [&] {
        other = std::async(std::launch::async, [this] { return dev_->all_committed_lsn(); });
        unlocked = unlocked.value_or(true) && other.wait_for(std::chrono::seconds{1}) == std::future_status::ready;
    };
    auto hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});

    dev_->raft_listener().on_commit(1, as_blob(hdr), as_blob(key), {}, {});

    other.wait();
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted) << "the state record carries the fault";
    ASSERT_TRUE(unlocked);
    EXPECT_TRUE(*unlocked) << "marked while holding the device's state lock";

    // An entry refused later, the partition being faulted, doesn't ask for the mark again.
    dev_->raft_listener().on_commit(2, as_blob(hdr), as_blob(key), {}, {});
    EXPECT_EQ(store->mark_calls, 1);
}

// A slot commit_impl() has started indexing is covered too, though commit_lsn only moves when the run ends: a
// verdict landing mid-run must fault, not free blocks the index references (F).
TEST_F(CraftRaftEntriesTest, EmptySlotBeingIndexedFaultsInsteadOfFreeing) {
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(2);
    journal_->slots[3] = JournalSlot{.lsn = 3,
                                     .lba_off_bytes = 0,
                                     .len_bytes = k_page_size,
                                     .blkid = homestore::multi_blk_id{500, 1, 1},
                                     .csums = {7}};

    std::optional< status > apply_r;
    auto c = homeblocks::detail::sync_get(dev_->commit_with(
        3,
        [&](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) -> status {
            // lsn 3 is being indexed; commit_lsn is still 2.
            apply_r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});
            return ok();
        },
        [](lba_t, lba_t, std::vector< homestore::blk_id >&) -> status { return ok(); }));

    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(*c, 3);
    ASSERT_TRUE(apply_r.has_value());
    ASSERT_FALSE(apply_r->has_value());
    EXPECT_EQ(apply_r->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_FALSE(dev_->is_empty_slot(3));
    EXPECT_TRUE(dev_->is_faulted());
}

// Once faulted, the partition stops answering peers and stops proposing: its slots and watermarks no longer
// match the replica set's.
TEST_F(CraftRaftEntriesTest, FaultedPartitionStopsAnsweringPeersAndProposing) {
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};
    ASSERT_FALSE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    ASSERT_TRUE(dev_->is_faulted());

    auto const faulted = make_error_condition(volume_error::INTERNAL_ERROR);
    auto fetched = homeblocks::detail::sync_get(dev_->fetch_data({3}));
    ASSERT_FALSE(fetched.has_value());
    EXPECT_EQ(fetched.error(), faulted);
    auto polled = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/0, /*is_login=*/false));
    ASSERT_FALSE(polled.has_value());
    EXPECT_EQ(polled.error(), faulted);
    auto appended = homeblocks::detail::sync_get(dev_->append(/*sync_to=*/5, /*client_token=*/0, dev_->term()));
    ASSERT_FALSE(appended.has_value());
    EXPECT_EQ(appended.error(), faulted);
}

// Freeing an Empty slot's blocks also retires its overlay entry: apply moves commit_lsn past the slot directly,
// so commit never visits it to retire the entry, and reads would keep serving the slot (C3).
TEST_F(CraftRaftEntriesTest, EmptySlotOverLocalDataRetiresOverlay) {
    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/0,
                    /*addr=*/5 * k_page_size, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write
    ASSERT_TRUE(w.has_value());
    ASSERT_EQ(dev_->overlay_lsn_for(5), 0);

    auto r = do_apply(/*rs_commit_lsn=*/0, /*client_token=*/0, /*empty_slots=*/{0});

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(dev_->is_empty_slot(0));
    EXPECT_EQ(dev_->overlay_lsn_for(5), -1);
}

// Double-free guard: an lsn already verdicted Empty by a prior apply must not be re-freed if it
// appears again in a later (redundant/overlapping) SyncRSCommitLSN's empty_slots -- nothing in the
// protocol strictly forbids this, and re-adding it here would double-free the same blkid.
TEST_F(CraftRaftEntriesTest, EmptySlotAlreadyVerdictedNotFreedAgain) {
    dev_->seed_lsns(5, {});
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};

    auto first = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(journal_->free_data_calls, 1);

    auto second = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(journal_->free_data_calls, 1); // unchanged -- not freed a second time
}

// Same double-free guard, but for a duplicate *within* one empty_slots list rather than across two
// calls
TEST_F(CraftRaftEntriesTest, EmptySlotDuplicatedWithinSameBatchFreedOnce) {
    dev_->seed_lsns(5, {});
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3, 3});

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(journal_->free_data_calls, 1);
}

// An empty_slots entry can also fall inside the range this same apply newly opens (rather than being
// an already-missing LSN from before) -- it must end up ONLY in empty_lsns_, not re-added to
// missing_lsns_ by the gap-marking step that runs right after reconciliation.
TEST_F(CraftRaftEntriesTest, EmptySlotWithinNewGapRangeNotDoubleTracked) {
    dev_->seed_lsns(0, {});
    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(dev_->is_empty_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
    // The rest of the newly-opened gap range (1, 2, 4, 5) is still missing -- no peer_fetcher_ wired.
    EXPECT_TRUE(dev_->is_missing(1));
    EXPECT_TRUE(dev_->is_missing(2));
    EXPECT_TRUE(dev_->is_missing(4));
    EXPECT_TRUE(dev_->is_missing(5));
    EXPECT_EQ(dev_->missing_count(), 4u);
    EXPECT_EQ(dev_->commit_lsn(), 0); // stalls at lsn=1, still missing -- no peer_fetcher_ wired
    // lsn=3 was beyond last_append_lsn (0) at apply time -- never locally appended, so nothing to free.
    EXPECT_EQ(journal_->free_data_calls, 0);
}

// ── watermark advance ──────────────────────────────────────────────────────────

// last_append_lsn already covers rs_commit_lsn: nothing to fetch, commit_lsn advances directly.
TEST_F(CraftRaftEntriesTest, NoGapAdvancesDirectly) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(10, {});

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 5);
    EXPECT_TRUE(fetcher_.last_requested.empty());
}

TEST_F(CraftRaftEntriesTest, CommitLsnNeverDecrements) {
    dev_->seed_lsns(10, {});
    dev_->seed_commit_lsn(8);

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 8);
    EXPECT_EQ(dev_->last_append_lsn(), 10);
}

// ── catch-up ───────────────────────────────────────────────────────────────────

// Behind rs_commit_lsn: fetch_data is called with exactly the missing LSNs, and its response
// (one present slot, one Empty slot) is persisted/marked correctly.
TEST_F(CraftRaftEntriesTest, BehindWithPeerFetcherAppliesFetchedSlots) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.response = {
        JournalSlot{.lsn = 1, .lba_off_bytes = 10, .len_bytes = k_page_size},
        JournalSlot{.lsn = 2, .is_empty = true},
    };

    auto r = do_apply(/*rs_commit_lsn=*/2, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{1, 2}));
    EXPECT_TRUE(journal_->has_slot(1));
    EXPECT_TRUE(dev_->is_empty_slot(2));
    EXPECT_FALSE(dev_->is_missing(1));
    EXPECT_FALSE(dev_->is_missing(2));
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_EQ(dev_->last_append_lsn(), 2);
}

// The slot a Sync's catch-up fills is indexed by the same apply's commit advance, which retires its overlay entry
// (SDSTOR-26759).
TEST_F(CraftRaftEntriesTest, CatchUpFilledSlotIsIndexedByTheSyncsAdvance) {
    std::vector< lba_t > unmapped;
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&unmapped](lba_t s, lba_t e, std::vector< homestore::blk_id >&) {
                             for (lba_t l = s; l <= e; ++l)
                                 unmapped.push_back(l);
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(1, {1});
    dev_->seed_commit_lsn(0);
    fetcher_.response = {
        JournalSlot{.lsn = 1, .all_zeros = true, .lba_off_bytes = 2 * k_page_size, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/1, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(journal_->has_slot(1));
    EXPECT_EQ(dev_->commit_lsn(), 1);
    EXPECT_EQ(unmapped, (std::vector< lba_t >{2})); // the filled all-zeros slot, applied to the index
    EXPECT_EQ(dev_->overlay_lsn_for(2), -1);
}

// Catch-up leaves a slot whose write() is still in flight to that write, rather than journaling a peer's copy
// alongside it (H1).
TEST_F(CraftRaftEntriesTest, CatchUpSkipsSlotWithWriteInFlight) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    dev_->seed_in_flight(3);
    fetcher_.response = {JournalSlot{.lsn = 3, .lba_off_bytes = 10, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(dev_->commit_lsn(), 2);
}

// A slot catch-up fills above one still missing gets an overlay entry: commit stops at the hole, so the overlay
// is the only place a read can find it (E/Q).
TEST_F(CraftRaftEntriesTest, CatchUpFilledSlotAboveHoleIsInOverlay) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3, 5});
    fetcher_.response = {
        JournalSlot{.lsn = 5, .all_zeros = true, .lba_off_bytes = 2 * k_page_size, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_EQ(dev_->overlay_lsn_for(2), 5);
}

// Same race in catch-up: an Empty verdict applied during the fill's journal write leaves the fill void.
TEST_F(CraftRaftEntriesTest, CatchUpFillVoidedByEmptyDuringWriteIsNotPublished) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {JournalSlot{.lsn = 3, .all_zeros = true, .lba_off_bytes = 0, .len_bytes = k_page_size},
                         JournalSlot{.lsn = 4, .lba_off_bytes = k_page_size, .len_bytes = k_page_size, .csums = {7}}};
    // Each slot is voted Empty while its own write is in flight.
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 3) dev_->seed_empty({3});
        if (lsn == 4) dev_->seed_empty({3, 4});
    };

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->overlay_lsn_for(0), -1); // slot 3 was never published
    EXPECT_EQ(journal_->free_data_calls, 1); // slot 4's blocks were freed
}

// set_peer_fetch_timeout_ms() threads the configured deadline through to fetch_data verbatim.
TEST_F(CraftRaftEntriesTest, BehindPassesConfiguredTimeoutToPeerFetcher) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_peer_fetch_timeout_ms(1234);
    dev_->seed_lsns(0, {});
    fetcher_.response = {JournalSlot{.lsn = 1, .lba_off_bytes = 10, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/1, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(fetcher_.last_timeout_ms, 1234u);
}

// fetch_data's contract is one entry per requested LSN. A response naming an LSN we never asked for (a
// buggy/misbehaving peer) can't be partially trusted -- since gap-marking already advanced by this point
// in the apply, this can't gate the whole apply the way the upfront empty_slots check does, but it CAN
// still refuse the batch: none of the response is applied (same outcome as a fetch failure), and commit_lsn
// stalls at the first still-missing lsn (best-effort forward progress, not a jump to rs_commit_lsn).
TEST_F(CraftRaftEntriesTest, BehindRejectsPeerResponseWithUnrequestedLSN) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.response = {
        JournalSlot{.lsn = 1, .lba_off_bytes = 10, .len_bytes = k_page_size}, JournalSlot{.lsn = 2, .is_empty = true},
        JournalSlot{.lsn = 99, .is_empty = true}, // never requested -- only 1 and 2 were
    };

    auto r = do_apply(/*rs_commit_lsn=*/2, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(journal_->has_slot(1));
    EXPECT_FALSE(dev_->is_empty_slot(2));
    EXPECT_FALSE(dev_->is_empty_slot(99));
    EXPECT_EQ(dev_->missing_count(), 2u); // 1 and 2 both remain missing
    EXPECT_EQ(dev_->commit_lsn(), 0);     // stalls at lsn=1, still missing
}

// A duplicate entry for an actually-requested LSN is just as much a contract violation as an
// unrequested one (validate_range_response catches both the same way) -- same whole-batch rejection.
TEST_F(CraftRaftEntriesTest, BehindRejectsPeerResponseWithDuplicateLSN) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.response = {
        JournalSlot{.lsn = 1, .lba_off_bytes = 10, .len_bytes = k_page_size},
        JournalSlot{.lsn = 1, .lba_off_bytes = 20, .len_bytes = k_page_size}, // duplicate
    };

    auto r = do_apply(/*rs_commit_lsn=*/1, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(journal_->has_slot(1));
    EXPECT_EQ(dev_->missing_count(), 1u);
    EXPECT_EQ(dev_->commit_lsn(), 0); // stalls at lsn=1, still missing
}

// fetch_data fails outright: commit_lsn stalls at the first missing lsn (best-effort, not a jump to
// rs_commit_lsn); every spanned LSN remains missing.
TEST_F(CraftRaftEntriesTest, BehindFetchFailsCommitLsnStallsAtFirstMissing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.should_fail = true;

    auto r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 0); // stalls at lsn=1, still missing
    EXPECT_EQ(dev_->last_append_lsn(), 3);
    EXPECT_EQ(dev_->missing_count(), 3u);
}

// No peer_fetcher_ wired at all (S9 not wired yet): same best-effort outcome as a fetch failure.
TEST_F(CraftRaftEntriesTest, BehindNoPeerFetcherCommitLsnStallsAtFirstMissing) {
    dev_->seed_lsns(0, {});

    auto r = do_apply(/*rs_commit_lsn=*/2, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 0); // stalls at lsn=1, still missing
    EXPECT_EQ(dev_->missing_count(), 2u);
}

// A fetched slot's write_slot fails: that LSN alone stays missing; the rest of catch-up still applies,
// and commit_lsn advances up to (but not past) it.
TEST_F(CraftRaftEntriesTest, WriteSlotFailureDuringCatchupLeavesLsnMissing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.response = {
        JournalSlot{.lsn = 1, .lba_off_bytes = 1, .len_bytes = k_page_size},
        JournalSlot{.lsn = 2, .lba_off_bytes = 2, .len_bytes = k_page_size},
    };
    journal_->fail_on_write = 2;

    auto r = do_apply(/*rs_commit_lsn=*/2, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(journal_->has_slot(1));
    EXPECT_FALSE(journal_->has_slot(2));
    EXPECT_FALSE(dev_->is_missing(1));
    EXPECT_TRUE(dev_->is_missing(2));
    EXPECT_EQ(dev_->commit_lsn(), 1); // lsn=1 resolved; stalls at lsn=2, still missing
}

// ── catch-up past a login's truncation (SDSTOR-26847) ─────────────────────────
//
// The peer that answers may have missed a login this member committed, and still hold a slot the login dropped.

// A term-0 slot above the term-1 login's watermark is one the login dropped: it isn't journaled and stays missing, for
// a later catch-up to fill from a member holding the live one.
TEST_F(CraftRaftEntriesTest, CatchUpLeavesASlotALoginDroppedMissing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/2);
    ASSERT_EQ(dev_->term(), 1u);
    fetcher_.response = {JournalSlot{.lsn = 3, .term = 0, .lba_off_bytes = 10, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

// Slots the login kept are journaled at the term they were written at: an old-session one at or below its watermark,
// and a current-session one above it.
TEST_F(CraftRaftEntriesTest, CatchUpFillsSlotsNoLoginDroppedAtTheirOwnTerms) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {1});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/2);
    fetcher_.response = {JournalSlot{.lsn = 1, .term = 0, .lba_off_bytes = 10, .len_bytes = k_page_size},
                         JournalSlot{.lsn = 3, .term = 1, .lba_off_bytes = 30, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    ASSERT_TRUE(journal_->has_slot(1));
    EXPECT_EQ(journal_->slots[1].term, 0u);
    ASSERT_TRUE(journal_->has_slot(3));
    EXPECT_EQ(journal_->slots[3].term, 1u);
    EXPECT_FALSE(dev_->is_missing(1));
    EXPECT_FALSE(dev_->is_missing(3));
}

// A login that isn't newer than the session is ignored, so it records nothing: the term-0 slot falls under the term-2
// login's watermark, not the lower one of the term-1 login committed after it.
TEST_F(CraftRaftEntriesTest, ALoginThatIsntNewerDropsNothingForCatchUp) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(1, {});
    commit_login(/*term=*/2, /*rs_commit_lsn=*/3);
    commit_login(/*term=*/1, /*rs_commit_lsn=*/1);
    ASSERT_EQ(dev_->term(), 2u);
    fetcher_.response = {JournalSlot{.lsn = 2, .term = 0, .lba_off_bytes = 20, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(journal_->has_slot(2));
    EXPECT_FALSE(dev_->is_missing(2));
}

// A login below a committed Sync's watermark is rejected at its commit, so it records nothing either.
TEST_F(CraftRaftEntriesTest, ARejectedLoginDropsNothingForCatchUp) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value()); // nothing to fetch: 3 and 4 missing
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    ASSERT_EQ(dev_->term(), 0u);
    fetcher_.response = {JournalSlot{.lsn = 4, .term = 0, .lba_off_bytes = 40, .len_bytes = k_page_size}};

    // The first Sync's pass found nothing and backs off: this one's watermark waits for that retry.
    auto r = do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0);
    dev_->end_catch_up_backoff();
    dev_->expire_overdue();

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(journal_->has_slot(4));
    EXPECT_FALSE(dev_->is_missing(4));
    EXPECT_TRUE(dev_->is_missing(3));
}

// Two logins, at terms 1 (watermark 3) and 2 (watermark 5): each fetched slot is judged by the first login after its
// own term. 4 at term 0 stays missing, though it's below the latest watermark, and 5 at term 1 is filled, though it's
// above the term-1 login's.
TEST_F(CraftRaftEntriesTest, CatchUpJudgesASlotByTheFirstLoginAfterItsTerm) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(3, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    commit_login(/*term=*/2, /*rs_commit_lsn=*/5);
    ASSERT_EQ(dev_->term(), 2u);
    fetcher_.response = {JournalSlot{.lsn = 4, .term = 0, .lba_off_bytes = 40, .len_bytes = k_page_size},
                         JournalSlot{.lsn = 5, .term = 1, .lba_off_bytes = 50, .len_bytes = k_page_size}};

    auto r = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    // The pass filled 5, so the runner went again at once for 4, which the same peer can't give it.
    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[0], (std::vector< LsnRange >{{4, 5}}));
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{4, 4}}));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_TRUE(dev_->is_missing(4));
    ASSERT_TRUE(journal_->has_slot(5));
    EXPECT_EQ(journal_->slots[5].term, 1u);
    EXPECT_FALSE(dev_->is_missing(5));
}

// ── checkpoint trigger (SDSTOR-22888) ─────────────────────────────────────────

TEST_F(CraftRaftEntriesTest, CheckpointTriggerFiresOnceIntervalCrossed) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(10, {});

    auto r = do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 10);
    EXPECT_EQ(trigger_.call_count, 1);
    EXPECT_FALSE(trigger_.last_force);
}

TEST_F(CraftRaftEntriesTest, CheckpointTriggerDoesNotFireBelowInterval) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(3, {});

    auto r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_EQ(trigger_.call_count, 0);
}

// Two applies whose individual advances each stay below the interval on their own, but whose
// combined progress since the last trigger crosses it on the second call -- the interval tracks
// cumulative distance from last_checkpoint_lsn_, not distance moved within a single apply.
TEST_F(CraftRaftEntriesTest, CheckpointTriggerAccumulatesAcrossCalls) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(10, {});

    auto r1 = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);
    ASSERT_TRUE(r1.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_EQ(trigger_.call_count, 0);

    auto r2 = do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0);
    ASSERT_TRUE(r2.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 4);
    EXPECT_EQ(trigger_.call_count, 1);
}

// Pins down the exact boundary (>=, not >): delta from last_checkpoint_lsn_ (-1) to commit_lsn (4)
// is exactly 5, equal to the interval, not one past it.
TEST_F(CraftRaftEntriesTest, CheckpointTriggerFiresExactlyAtIntervalBoundary) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(4, {});

    auto r = do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 4);
    EXPECT_EQ(trigger_.call_count, 1);
}

// A single call can advance commit_lsn by far more than one interval's width (e.g. a large
// catch-up). The claim must reset last_checkpoint_lsn_ to the ACTUAL commit_lsn reached (50), not
// to last_checkpoint_lsn_ + interval (-1 + 5 = 4) -- the two are indistinguishable in
// CheckpointTriggerAccumulatesAcrossCalls above (both land on 4 there), so this pins it down with a
// jump big enough to tell them apart: a second, small follow-up advance must NOT refire, which it
// would if the baseline had been left at 4 instead of 50.
TEST_F(CraftRaftEntriesTest, CheckpointTriggerBaselineTracksActualReachedValue) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(60, {});

    auto r1 = do_apply(/*rs_commit_lsn=*/50, /*client_token=*/0);
    ASSERT_TRUE(r1.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 50);
    EXPECT_EQ(trigger_.call_count, 1);

    auto r2 = do_apply(/*rs_commit_lsn=*/51, /*client_token=*/0);
    ASSERT_TRUE(r2.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 51);
    EXPECT_EQ(trigger_.call_count, 1); // delta since the real baseline (50) is only 1 -- must not refire
}

// No checkpoint_trigger_ wired (production not yet wired, same posture as peer_fetcher_): crossing
// the interval must not crash or fail the apply, just skip the trigger.
TEST_F(CraftRaftEntriesTest, CheckpointTriggerNoOpsWhenUnwired) {
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(10, {});

    auto r = do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 10);
}

// A checkpoint trigger failure is logged, not propagated -- best-effort, same posture as this
// function's catch-up/fetch failure handling.
TEST_F(CraftRaftEntriesTest, CheckpointTriggerFailureDoesNotFailApply) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    trigger_.fail_next = true;
    dev_->seed_lsns(10, {});

    auto r = do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 10);
    EXPECT_EQ(trigger_.call_count, 1);
}

// ── on_commit dispatch ─────────────────────────────────────────────────────────

TEST_F(CraftRaftEntriesTest, OnCommitDispatchesSyncRSCommitLSN) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/0, /*empty_slots=*/{});
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    // last_append_lsn advances unconditionally
    EXPECT_EQ(dev_->last_append_lsn(), 7);
}

TEST_F(CraftRaftEntriesTest, OnCommitRejectsHeaderTooSmall) {
    std::vector< uint8_t > empty_header;
    auto key_buf = make_sync_rs_commit_lsn_key(7, 0, {});
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(empty_header), as_blob(key_buf), {}, ctx);

    EXPECT_EQ(dev_->commit_lsn(), -1); // untouched
}

TEST_F(CraftRaftEntriesTest, OnCommitRejectsMalformedSyncRSCommitLSNKey) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    std::vector< uint8_t > short_key(sizeof(SyncRSCommitLSNPayload) - 1, 0);
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(short_key), {}, ctx);

    EXPECT_EQ(dev_->commit_lsn(), -1);      // untouched
    EXPECT_EQ(dev_->last_append_lsn(), -1); // an applied Sync would have raised it
}

// Distinct from the too-short case above: this key is large enough for the fixed prefix (and even
// carries 2 real trailing slots), but lies about how many follow -- parse_sync_rs_commit_lsn's
// exact-size check is what rejects it.
TEST_F(CraftRaftEntriesTest, OnCommitRejectsMismatchedEmptySlotsCount) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(7, 0, {10, 20});
    reinterpret_cast< SyncRSCommitLSNPayload* >(key_buf.data())->num_empty_slots = 5;
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    EXPECT_EQ(dev_->commit_lsn(), -1);      // untouched
    EXPECT_EQ(dev_->last_append_lsn(), -1); // an applied Sync would have raised it
}

// A Sync key of another version is rejected rather than misread, and its proposal fails.
TEST_F(CraftRaftEntriesTest, OnCommitRejectsSyncRSCommitLSNOfAnotherVersion) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(7, 0, {});
    reinterpret_cast< SyncRSCommitLSNPayload* >(key_buf.data())->version =
        static_cast< uint8_t >(SyncRSCommitLSNPayload::VERSION + 1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INVALID_ENTRY));
    EXPECT_EQ(dev_->last_append_lsn(), -1); // untouched
}

TEST_F(CraftRaftEntriesTest, OnCommitIgnoresUnrecognizedEntryType) {
    std::vector< uint8_t > header_buf(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header_buf.data())->type = static_cast< CraftEntryType >(99);
    std::vector< uint8_t > key_buf;
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    EXPECT_EQ(dev_->commit_lsn(), -1); // untouched
}

// ── InternalLogin apply (SDSTOR-22887) ────────────────────────────────────────

TEST_F(CraftRaftEntriesTest, OnCommitDispatchesInternalLogin) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/42, /*term=*/5);
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    EXPECT_EQ(dev_->client_token(), 42u);
    EXPECT_EQ(dev_->term(), 5u);
}

TEST_F(CraftRaftEntriesTest, OnCommitRejectsInternalLoginWrongSize) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto short_key = make_internal_login_key(/*client_token=*/42, /*term=*/5);
    short_key.pop_back();
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(short_key), {}, ctx);

    EXPECT_EQ(dev_->client_token(), 0u); // untouched
    EXPECT_EQ(dev_->term(), 0u);         // untouched
}

// Unlike SyncRSCommitLSN's coarser "at least the fixed prefix" check (it has variable trailing data),
// InternalLoginPayload never does -- on_commit's check is an exact-size `!=`, so a key that's too LARGE
// must be rejected just as much as one that's too small.
TEST_F(CraftRaftEntriesTest, OnCommitRejectsInternalLoginKeyTooLarge) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    std::vector< uint8_t > long_key(sizeof(InternalLoginPayload) + 1, 0);
    serialize_internal_login(long_key.data(), /*client_token=*/42, /*term=*/5, /*rs_commit_lsn=*/-1);
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(long_key), {}, ctx);

    EXPECT_EQ(dev_->client_token(), 0u); // untouched
    EXPECT_EQ(dev_->term(), 0u);         // untouched
}

// A key written in another layout is rejected rather than misread.
TEST_F(CraftRaftEntriesTest, OnCommitRejectsInternalLoginOfAnotherVersion) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/42, /*term=*/5);
    reinterpret_cast< InternalLoginPayload* >(key_buf.data())->version =
        static_cast< uint8_t >(InternalLoginPayload::VERSION + 1);
    cintrusive< homestore::repl_req_ctx > ctx{};

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    EXPECT_EQ(dev_->client_token(), 0u); // untouched
    EXPECT_EQ(dev_->term(), 0u);         // untouched
}

// "A second InternalLogin invalidates any existing session before establishing the new one" (ticket) --
// the second apply's values must win outright, not merge with the first's. Driven through on_commit
// (apply_internal_login itself is private, and TEST_F bodies live in a class derived from
// CraftRaftEntriesTest -- friendship doesn't propagate to it, so the public dispatch path is used here).
TEST_F(CraftRaftEntriesTest, SecondInternalLoginReplacesSession) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    cintrusive< homestore::repl_req_ctx > ctx{};

    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/1);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, ctx);
    auto key2 = make_internal_login_key(/*client_token=*/2, /*term=*/2);
    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, ctx);

    EXPECT_EQ(dev_->client_token(), 2u);
    EXPECT_EQ(dev_->term(), 2u);
}

TEST_F(CraftRaftEntriesTest, InternalLoginTermNeverRegresses) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    cintrusive< homestore::repl_req_ctx > ctx{};

    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, ctx);
    auto key2 = make_internal_login_key(/*client_token=*/2, /*term=*/3);
    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, ctx);

    EXPECT_EQ(dev_->term(), 5u);
}

// An InternalLogin whose term isn't newer than the session's is ignored outright: its token doesn't replace the
// session's either.
TEST_F(CraftRaftEntriesTest, InternalLoginWithALowerTermIsIgnored) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    cintrusive< homestore::repl_req_ctx > ctx{};

    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, ctx);
    auto key2 = make_internal_login_key(/*client_token=*/99, /*term=*/3); // lower term, different token
    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, ctx);

    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->client_token(), 1u);
}

// Two logins that both proposed the same term: the first to commit wins it.
TEST_F(CraftRaftEntriesTest, InternalLoginAtTheSameTermIsIgnored) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    cintrusive< homestore::repl_req_ctx > ctx{};

    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, ctx);
    auto key2 = make_internal_login_key(/*client_token=*/2, /*term=*/5);
    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, ctx);

    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->client_token(), 1u);
}

// Replaying an InternalLogin after a later one has applied changes nothing.
TEST_F(CraftRaftEntriesTest, ReplayedInternalLoginChangesNothing) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    cintrusive< homestore::repl_req_ctx > ctx{};

    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, ctx);
    auto key2 = make_internal_login_key(/*client_token=*/2, /*term=*/6);
    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, ctx);
    dev_->raft_listener().on_commit(3, as_blob(header_buf), as_blob(key1), {}, ctx);

    EXPECT_EQ(dev_->term(), 6u);
    EXPECT_EQ(dev_->client_token(), 2u);
}

// The proposer of an ignored InternalLogin learns that its login lost: the proposal fails STALE_TERM.
TEST_F(CraftRaftEntriesTest, IgnoredInternalLoginFailsItsProposalStaleTerm) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key1 = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    auto const first = make_test_proposal_ctx();
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key1), {}, first);
    auto key2 = make_internal_login_key(/*client_token=*/2, /*term=*/5);
    auto const second = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(header_buf), as_blob(key2), {}, second);

    auto const won = take_test_proposal_outcome(first);
    ASSERT_TRUE(won.has_value());
    EXPECT_TRUE(won->has_value());
    auto const lost = take_test_proposal_outcome(second);
    ASSERT_TRUE(lost.has_value());
    ASSERT_FALSE(lost->has_value());
    EXPECT_EQ(lost->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
}

// Another leader's Sync(7), committed ahead of an InternalLogin that settled at 5 (a leadership change mid-login):
// the session would start below committed slots, so the entry is rejected at commit. It doesn't fence the old
// session either: a write at its term still goes through.
TEST_F(CraftRaftEntriesTest, InternalLoginBelowACommittedSyncIsRejected) {
    dev_->seed_lsns(7, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/0, /*empty_slots=*/{});
    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, {});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/42, /*term=*/1, /*rs_commit_lsn=*/5);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::NO_QUORUM));
    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_EQ(dev_->client_token(), 0u);
    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/8,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{}));
    EXPECT_TRUE(w.has_value()) << w.error().message();
}

// At the committed watermark it installs as usual.
TEST_F(CraftRaftEntriesTest, InternalLoginAtTheCommittedWatermarkInstalls) {
    dev_->seed_lsns(7, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/0, /*empty_slots=*/{});
    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, {});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/42, /*term=*/1, /*rs_commit_lsn=*/7);

    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, {});

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->client_token(), 42u);
}

// A login that lost its term to one committed ahead of it gets STALE_TERM, not the watermark check's NO_QUORUM, even
// with a Sync past its watermark between them; whether the winner has applied yet or is still queued.
class CraftLosingLoginTest : public CraftRaftEntriesTest, public ::testing::WithParamInterface< bool > {};

TEST_P(CraftLosingLoginTest, BehindASyncFailsStaleTerm) {
    bool const winner_queued = GetParam();
    dev_->seed_lsns(5, {});
    if (winner_queued) dev_->pause_apply();
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto winner = make_internal_login_key(/*client_token=*/1, /*term=*/5, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(1, as_blob(login_hdr), as_blob(winner), {}, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/1, {}, /*term=*/5);
    dev_->raft_listener().on_commit(2, as_blob(sync_hdr), as_blob(sync_key), {}, {});
    auto loser = make_internal_login_key(/*client_token=*/2, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(3, as_blob(login_hdr), as_blob(loser), {}, ctx);
    if (winner_queued) dev_->resume_apply();

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->client_token(), 1u);
}

INSTANTIATE_TEST_SUITE_P(Winner, CraftLosingLoginTest, ::testing::Bool(),
                         [](auto const& info) { return std::string{info.param ? "Queued" : "Applied"}; });

// An old-session Sync that commits behind the InternalLogin replacing its session (another leader's round after a
// leadership change) would settle slots past the new session's watermark: it's rejected at commit, before the login
// has even applied, and installs nothing.
TEST_F(CraftRaftEntriesTest, SyncFromAReplacedSessionIsRejected) {
    dev_->seed_lsns(5, {});
    dev_->pause_apply();
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/1, /*term=*/1, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(1, as_blob(login_hdr), as_blob(login_key), {}, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto old_session = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/0, {7}, /*term=*/0);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(sync_hdr), as_blob(old_session), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->last_append_lsn(), 5); // its watermark wasn't installed
    EXPECT_FALSE(dev_->is_missing(6));     // nor the gap it would have opened
    dev_->resume_apply();
    EXPECT_EQ(dev_->term(), 1u);
}

// A login's Sync forwarded before its leader gave up commits behind the LoginAborted for its term: the abort
// re-admitted the old session, whose Sync term the stale one carries too, and a write acknowledged after the abort
// would be voided by its Empty verdicts. The login term it carries rejects it.
TEST_F(CraftRaftEntriesTest, ALoginsSyncBehindItsAbortIsRejected) {
    dev_->seed_lsns(2, {});
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    auto abort_hdr = make_header(CraftEntryType::LoginAborted);
    std::vector< uint8_t > abort_key(sizeof(LoginAbortedPayload));
    serialize_login_aborted(abort_key.data(), /*client_token=*/0, /*term=*/1);
    dev_->raft_listener().on_commit(1, as_blob(abort_hdr), as_blob(abort_key), {}, {});
    ASSERT_EQ(dev_->fence_term(), 0u) << "the old session is admitted again";
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto stale = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/42, {3}, /*term=*/0,
                                             /*login_term=*/1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(sync_hdr), as_blob(stale), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(dev_->is_empty_slot(3)) << "its verdict wasn't applied";
    EXPECT_EQ(dev_->last_append_lsn(), 2);
}

// A login's Sync for a term not aborted applies as any Sync of its session does.
TEST_F(CraftRaftEntriesTest, ALoginsSyncNotAbortedApplies) {
    dev_->seed_lsns(2, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/42, {3}, /*term=*/0,
                                           /*login_term=*/1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    EXPECT_TRUE(outcome->has_value());
    EXPECT_TRUE(dev_->is_empty_slot(3));
}

// A Sync from the new session goes through.
TEST_F(CraftRaftEntriesTest, SyncFromTheNewSessionInstalls) {
    dev_->seed_lsns(5, {});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/1, /*term=*/1, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(1, as_blob(login_hdr), as_blob(login_key), {}, {});
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/1, {6, 7}, /*term=*/1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(sync_hdr), as_blob(sync_key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    EXPECT_TRUE(outcome->has_value());
    EXPECT_EQ(dev_->commit_lsn(), 7);
}

// Happy-path regression check for the write()-term-check-under-lock reorg: a matching term still
// succeeds normally (only the mismatch path changed).
TEST_F(CraftRaftEntriesTest, WriteSucceedsWithMatchingTermAfterInternalLogin) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 5, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/1,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write

    ASSERT_TRUE(r.has_value());
}

// End-to-end: once InternalLogin moves state_.term forward, a write() still presenting the old term is
// fenced out on its very next call -- the "invalidation" this ticket calls for, and the regression test
// for write()'s term-check-under-lock fix.
TEST_F(CraftRaftEntriesTest, WriteRejectsStaleTermAfterInternalLogin) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/1, /*term=*/5);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 4, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/1,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
}

// InternalLogin commits while a write's journal append is in flight, with a watermark below the write: the login drops
// the slot, so the write fails STALE_TERM when it lands and frees its own blocks (the record stays, unread). The
// login's apply waits for it.
TEST_F(CraftRaftEntriesTest, WriteFailsStaleTermWhenLoginLandsDuringWriteSlot) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/1, /*term=*/1);
    journal_->on_write = [&](int64_t) {
        cintrusive< homestore::repl_req_ctx > ctx{};
        dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);
    };
    std::vector< uint8_t > buf(k_page_size);
    sisl::sg_list data;
    data.size = k_page_size;
    data.iovs.push_back(iovec{buf.data(), buf.size()});

    auto r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/0,
                    /*addr=*/0, /*len=*/k_page_size, std::move(data)));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_TRUE(journal_->has_slot(0));
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_FALSE(dev_->is_missing(0));
    EXPECT_EQ(dev_->last_append_lsn(), -1);
    EXPECT_EQ(dev_->term(), 1u); // applied once the write landed
}

// InternalLogin establishing a new client_token has no bearing on SyncRSCommitLSN applies -- neither the
// stale/old token nor the newly-established one gates the apply; both succeed identically. Guards against
// reintroducing an equality-fence keyed off InternalLogin's client_token.
TEST_F(CraftRaftEntriesTest, SyncRSCommitLSNAppliesRegardlessOfInternalLoginToken) {
    auto header_buf = make_header(CraftEntryType::InternalLogin);
    auto key_buf = make_internal_login_key(/*client_token=*/7, /*term=*/1);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto stale = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0); // the old default -- would have been a mismatch
    ASSERT_TRUE(stale.has_value());

    auto fresh = do_apply(/*rs_commit_lsn=*/5, /*client_token=*/7); // the token InternalLogin just set
    ASSERT_TRUE(fresh.has_value());
    EXPECT_EQ(dev_->last_append_lsn(), 5);
}

// A login's truncation is made at its commit and the dropped slots' blocks are freed at its apply.
TEST_F(CraftRaftEntriesTest, InternalLoginFreesTheSlotsItDroppedWhenItApplies) {
    dev_->seed_lsns(8, {7});
    journal_->slots[6] = JournalSlot{.lsn = 6, .len_bytes = k_page_size};
    journal_->slots[7] = JournalSlot{.lsn = 7, .len_bytes = k_page_size}; // a record, but missing here
    journal_->slots[8] = JournalSlot{.lsn = 8, .all_zeros = true, .len_bytes = k_page_size};
    dev_->pause_apply();
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/1, /*term=*/1, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(1, as_blob(login_hdr), as_blob(login_key), {}, {});

    EXPECT_EQ(dev_->last_append_lsn(), 5); // dropped at commit
    EXPECT_EQ(journal_->free_data_calls, 0);

    dev_->resume_apply();

    EXPECT_EQ(journal_->free_data_calls, 1); // 6 only: 7 is missing here and 8 holds no blocks
    EXPECT_EQ(dev_->term(), 1u);
}

// A login whose watermark is below a slot this member has already indexed can't truncate: the member faults rather
// than start a session below data it serves, and the login isn't applied.
TEST_F(CraftRaftEntriesTest, InternalLoginBelowAnIndexedSlotFaultsThePartition) {
    auto* store = with_store();
    dev_->seed_lsns(7, {});
    dev_->seed_commit_lsn(6);
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/1, /*term=*/1, /*rs_commit_lsn=*/5);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(login_hdr), as_blob(login_key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted) << "the state record carries the fault";
    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_EQ(dev_->last_append_lsn(), 7); // nothing dropped
}

// A newer login below the previous login's watermark, with no Sync committed between them, is rejected at commit like
// one below a committed Sync: committed logins' watermarks never decrease, which the stale-slot filter relies on. It
// doesn't fence or truncate.
TEST_F(CraftRaftEntriesTest, ALoginBelowThePreviousLoginsWatermarkIsRejected) {
    dev_->seed_lsns(5, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);
    ASSERT_EQ(dev_->term(), 1u);
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/2, /*term=*/2, /*rs_commit_lsn=*/3);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::NO_QUORUM));
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->last_append_lsn(), 5); // nothing dropped
    auto const write = homeblocks::detail::sync_get(dev_->write(
        craft::client_hdr{.term = 1, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/6, 0, k_page_size, {}));
    EXPECT_TRUE(write.has_value()) << "the session at term 1 isn't fenced";
}

// ── SyncRSCommitLSN codec (SDSTOR-26801) ──────────────────────────────────────

TEST(SyncRSCommitLSNCodecTest, RoundTrip) {
    auto buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/9, /*client_token=*/42, {3, 7}, /*term=*/5);
    EXPECT_EQ(reinterpret_cast< SyncRSCommitLSNPayload const* >(buf.data())->version, SyncRSCommitLSNPayload::VERSION);

    auto const out = parse_sync_rs_commit_lsn(as_blob(buf));

    ASSERT_TRUE(out);
    EXPECT_EQ(out->rs_commit_lsn, 9);
    EXPECT_EQ(out->client_token, 42u);
    EXPECT_EQ(out->term, 5u);
    EXPECT_EQ(out->empty_slots, (std::vector< int64_t >{3, 7}));
}

// A login's Sync carries the login's own term after its slots (version 2); any other Sync is version 1, without it.
TEST(SyncRSCommitLSNCodecTest, RoundTripsALoginsTerm) {
    auto buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/9, /*client_token=*/42, {3, 7}, /*term=*/5,
                                           /*login_term=*/8);
    EXPECT_EQ(reinterpret_cast< SyncRSCommitLSNPayload const* >(buf.data())->version,
              SyncRSCommitLSNPayload::VERSION_LOGIN);
    EXPECT_EQ(buf.size(), sync_rs_commit_lsn_key_size(2) + sizeof(uint64_t));

    auto const out = parse_sync_rs_commit_lsn(as_blob(buf));

    ASSERT_TRUE(out);
    EXPECT_EQ(out->term, 5u);
    EXPECT_EQ(out->empty_slots, (std::vector< int64_t >{3, 7}));
    EXPECT_EQ(out->login_term, 8u);
    auto v1 = make_sync_rs_commit_lsn_key(9, 42, {3, 7}, 5);
    auto const plain = parse_sync_rs_commit_lsn(as_blob(v1));
    ASSERT_TRUE(plain);
    EXPECT_EQ(plain->login_term, 0u);
}

// Version 2 without its trailer, with a zero login term, or a version 1 key with one: none parses.
TEST(SyncRSCommitLSNCodecTest, RejectsALoginsSyncMalformed) {
    auto login = make_sync_rs_commit_lsn_key(9, 42, {3}, 5, /*login_term=*/8);
    auto no_trailer = std::vector< uint8_t >(login.begin(), login.end() - sizeof(uint64_t));
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(no_trailer)));
    auto zero = login;
    std::memset(zero.data() + zero.size() - sizeof(uint64_t), 0, sizeof(uint64_t));
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(zero)));
    auto v1_with_trailer = login;
    reinterpret_cast< SyncRSCommitLSNPayload* >(v1_with_trailer.data())->version = SyncRSCommitLSNPayload::VERSION;
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(v1_with_trailer)));
}

TEST(SyncRSCommitLSNCodecTest, RoundTripsNoEmptySlots) {
    auto buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/9, /*client_token=*/42, {}, /*term=*/5);
    auto const out = parse_sync_rs_commit_lsn(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_TRUE(out->empty_slots.empty());
}

TEST(SyncRSCommitLSNCodecTest, RejectsAKeyWhoseSizeDisagreesWithItsCount) {
    auto buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/9, /*client_token=*/42, {3, 7}, /*term=*/5);
    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(truncated)));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(padded)));
    auto prefix_only = std::vector< uint8_t >(buf.begin(), buf.begin() + sizeof(SyncRSCommitLSNPayload) - 1);
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(prefix_only)));
}

// A login on an empty volume proposes its Sync at -1; nothing proposes one below that.
TEST(SyncRSCommitLSNCodecTest, RejectsAWatermarkBelowMinusOne) {
    auto below = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/-2, /*client_token=*/42, {}, /*term=*/5);
    EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(below)));
    auto empty_volume = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/-1, /*client_token=*/42, {}, /*term=*/5);
    auto const out = parse_sync_rs_commit_lsn(as_blob(empty_volume));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->rs_commit_lsn, -1);
}

TEST(SyncRSCommitLSNCodecTest, RejectsAnotherVersion) {
    auto buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/9, /*client_token=*/42, {7}, /*term=*/5);
    for (int const version : {0, SyncRSCommitLSNPayload::VERSION_LOGIN + 1}) {
        reinterpret_cast< SyncRSCommitLSNPayload* >(buf.data())->version = static_cast< uint8_t >(version);
        EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(buf))) << "version " << version;
    }
}

// A Sync key in one of the earlier, unversioned layouts, built byte for byte: {rs_commit_lsn, client_token, [term,]
// num_empty_slots} and the slots.
std::vector< uint8_t > unversioned_sync_key(int64_t rs_commit_lsn, uint64_t client_token,
                                            std::optional< uint64_t > term, std::vector< int64_t > const& empty_slots) {
    std::vector< uint8_t > buf;
    auto const put = [&buf](auto v) {
        auto const* bytes = reinterpret_cast< uint8_t const* >(&v);
        buf.insert(buf.end(), bytes, bytes + sizeof(v));
    };
    put(rs_commit_lsn);
    put(client_token);
    if (term) put(*term);
    put(static_cast< uint32_t >(empty_slots.size()));
    for (int64_t lsn : empty_slots)
        put(lsn);
    return buf;
}

// Neither earlier layout parses as this one: their sizes (20 + 8n bytes before SDSTOR-22892 added term, 28 + 8n after)
// are 4 more than a multiple of 8, this layout's 29 + 8m 5 more. Each key is built to get past the minimum size and the
// version check (rs_commit_lsn's low byte is the version), so only the exact-size check is left to reject it. The
// first is the layout of the review's example (#216, r4670501472), which SDSTOR-22892's parser misread as term
// 0x700000001 with no Empty slot.
TEST(SyncRSCommitLSNCodecTest, RejectsTheUnversionedLayouts) {
    int64_t const lookalike_rs = SyncRSCommitLSNPayload::VERSION;
    for (auto key : {unversioned_sync_key(lookalike_rs, /*client_token=*/42, std::nullopt, {7, 8}),
                     unversioned_sync_key(lookalike_rs, /*client_token=*/42, /*term=*/3, {7})}) {
        ASSERT_GE(key.size(), sizeof(SyncRSCommitLSNPayload));
        ASSERT_EQ(key[0], SyncRSCommitLSNPayload::VERSION);
        EXPECT_FALSE(parse_sync_rs_commit_lsn(as_blob(key))) << key.size() << "-byte key";
    }
}

// ── CreateVolume codec (SDSTOR-22894) ─────────────────────────────────────────

volume_info make_craft_volume_info() {
    auto gen = boost::uuids::random_generator();
    volume_info v{gen(), 1 << 30, 4096, "vol_7", 3 /* ordinal: each node's own, not replicated */};
    v.repl_mode = replication_mode::CRAFT;
    v.members = {gen(), gen(), gen()};
    return v;
}

std::vector< uint8_t > serialize(volume_info const& v) {
    std::vector< uint8_t > buf(create_volume_key_size(v.members.size(), v.name.size()));
    serialize_create_volume(buf.data(), v);
    return buf;
}

TEST(CreateVolumeCodecTest, RoundTrip) {
    auto const in = make_craft_volume_info();
    auto buf = serialize(in);
    auto const out = parse_create_volume(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->id, in.id);
    EXPECT_EQ(out->size_bytes, in.size_bytes);
    EXPECT_EQ(out->page_size, in.page_size);
    EXPECT_EQ(out->members, in.members);
    EXPECT_EQ(out->name, in.name);
    EXPECT_EQ(out->repl_mode, replication_mode::CRAFT);
    EXPECT_EQ(out->ordinal, 0u);
}

TEST(CreateVolumeCodecTest, RejectsKeyWhoseSizeDisagreesWithItsCounts) {
    auto buf = serialize(make_craft_volume_info());
    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parse_create_volume(as_blob(truncated)));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(parse_create_volume(as_blob(padded)));
    auto prefix_only = std::vector< uint8_t >(buf.begin(), buf.begin() + sizeof(CreateVolumeHeader) - 1);
    EXPECT_FALSE(parse_create_volume(as_blob(prefix_only)));
}

TEST(CreateVolumeCodecTest, RejectsAnotherVersion) {
    auto buf = serialize(make_craft_volume_info());
    ASSERT_EQ(reinterpret_cast< CreateVolumeHeader const* >(buf.data())->version, CreateVolumeHeader::VERSION);
    for (int const version : {0, CreateVolumeHeader::VERSION + 1}) {
        reinterpret_cast< CreateVolumeHeader* >(buf.data())->version = static_cast< uint8_t >(version);
        EXPECT_FALSE(parse_create_volume(as_blob(buf))) << "version " << version;
    }
}

// ── DeleteVolume codec (SDSTOR-26581) ─────────────────────────────────────────

TEST(DeleteVolumeCodecTest, AcceptsItsOwnLayoutOnly) {
    std::vector< uint8_t > key{DeleteVolumePayload::VERSION};
    EXPECT_TRUE(is_delete_volume_key(as_blob(key)));
    for (int const version : {0, DeleteVolumePayload::VERSION + 1}) {
        key[0] = static_cast< uint8_t >(version);
        EXPECT_FALSE(is_delete_volume_key(as_blob(key))) << "version " << version;
    }
    key = {DeleteVolumePayload::VERSION, 0};
    EXPECT_FALSE(is_delete_volume_key(as_blob(key))) << "a key of another size";
    key.clear();
    EXPECT_FALSE(is_delete_volume_key(as_blob(key))) << "an empty key";
}

// ── InternalLogin codec (SDSTOR-22892) ────────────────────────────────────────

TEST(InternalLoginCodecTest, RoundTrip) {
    auto buf = make_internal_login_key(/*client_token=*/42, /*term=*/5, /*rs_commit_lsn=*/17);
    EXPECT_EQ(reinterpret_cast< InternalLoginPayload const* >(buf.data())->version, InternalLoginPayload::VERSION);

    auto const out = parse_internal_login(as_blob(buf));

    ASSERT_TRUE(out);
    EXPECT_EQ(out->client_token, 42u);
    EXPECT_EQ(out->term, 5u);
    EXPECT_EQ(out->rs_commit_lsn, 17);
}

// A login on an empty volume settles at -1.
TEST(InternalLoginCodecTest, RoundTripsAnEmptyVolumesWatermark) {
    auto buf = make_internal_login_key(/*client_token=*/42, /*term=*/1, /*rs_commit_lsn=*/-1);
    auto const out = parse_internal_login(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->rs_commit_lsn, -1);
}

TEST(InternalLoginCodecTest, RejectsAKeyOfAnotherSize) {
    auto buf = make_internal_login_key(/*client_token=*/42, /*term=*/5, /*rs_commit_lsn=*/17);
    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parse_internal_login(as_blob(truncated)));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(parse_internal_login(as_blob(padded)));
}

TEST(InternalLoginCodecTest, RejectsAnotherVersion) {
    auto buf = make_internal_login_key(/*client_token=*/42, /*term=*/5, /*rs_commit_lsn=*/17);
    for (int const version : {0, InternalLoginPayload::VERSION + 1}) {
        reinterpret_cast< InternalLoginPayload* >(buf.data())->version = static_cast< uint8_t >(version);
        EXPECT_FALSE(parse_internal_login(as_blob(buf))) << "version " << version;
    }
}

TEST(InternalLoginCodecTest, RejectsAWatermarkBelowMinusOne) {
    auto buf = make_internal_login_key(/*client_token=*/42, /*term=*/5, /*rs_commit_lsn=*/-2);
    EXPECT_FALSE(parse_internal_login(as_blob(buf)));
}

// ── exposure entry codecs ─────────────────────────────────────────────────────

exposure_endpoint make_endpoint() {
    return exposure_endpoint{.host = "10.1.2.3", .port = 4420, .username = "user-7", .password = "secret-7"};
}

TEST(ExposureCodecTest, AddExposureRoundTrips) {
    exposure_client const in{.name = "10.9.8.7", .addr = "10.9.8.7:51000"};
    auto buf = serialize_add_exposure(in);
    EXPECT_EQ(buf.size(), sizeof(AddExposureHeader) + in.name.size() + in.addr.size());
    EXPECT_EQ(parse_add_exposure(as_blob(buf)), in);
}

TEST(ExposureCodecTest, AddExposureWithoutAClientNameIsRejected) {
    auto buf = serialize_add_exposure(exposure_client{.name = "", .addr = "10.9.8.7"});
    EXPECT_FALSE(parse_add_exposure(as_blob(buf)));
}

TEST(ExposureCodecTest, AddEndpointRoundTrips) {
    auto const member = boost::uuids::random_generator()();
    auto buf = serialize_add_endpoint(/*epoch=*/42, member, make_endpoint());
    auto const out = parse_add_endpoint(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->epoch, 42u);
    EXPECT_EQ(out->member, member);
    EXPECT_EQ(out->endpoint, make_endpoint());
}

TEST(ExposureCodecTest, AddEndpointForNoExposureOrWithoutAHostIsRejected) {
    auto const member = boost::uuids::random_generator()();
    auto no_epoch = serialize_add_endpoint(/*epoch=*/0, member, make_endpoint());
    EXPECT_FALSE(parse_add_endpoint(as_blob(no_epoch)));
    auto ep = make_endpoint();
    ep.host.clear();
    auto no_host = serialize_add_endpoint(/*epoch=*/42, member, ep);
    EXPECT_FALSE(parse_add_endpoint(as_blob(no_host)));
}

TEST(ExposureCodecTest, RemExposureRoundTripsANameAndAnyClient) {
    auto named = serialize_rem_exposure("10.9.8.7");
    EXPECT_EQ(parse_rem_exposure(as_blob(named)), "10.9.8.7");
    auto any = serialize_rem_exposure("");
    EXPECT_EQ(parse_rem_exposure(as_blob(any)), "");
}

// `parses` takes a key cut short, padded, or in another version for one that doesn't parse.
template < typename Parse >
void expect_only_exact_keys_parse(std::vector< uint8_t > buf, Parse parses) {
    ASSERT_TRUE(parses(as_blob(buf)));
    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parses(as_blob(truncated)));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(parses(as_blob(padded)));
    for (uint8_t const version : {0, 2}) {
        auto other = buf;
        other[0] = version;
        EXPECT_FALSE(parses(as_blob(other))) << "version " << int{version};
    }
}

TEST(ExposureCodecTest, RejectsAKeyOfAnotherSizeOrVersion) {
    expect_only_exact_keys_parse(serialize_add_exposure({.name = "10.9.8.7", .addr = "10.9.8.7"}),
                                 [](sisl::blob const& k) { return parse_add_exposure(k).has_value(); });
    expect_only_exact_keys_parse(serialize_add_endpoint(42, boost::uuids::random_generator()(), make_endpoint()),
                                 [](sisl::blob const& k) { return parse_add_endpoint(k).has_value(); });
    expect_only_exact_keys_parse(serialize_rem_exposure("10.9.8.7"),
                                 [](sisl::blob const& k) { return parse_rem_exposure(k).has_value(); });
}

TEST(ExposureCodecTest, StringsBeyondALengthFieldDontFit) {
    EXPECT_TRUE(exposure_strings_fit({"a", std::string(UINT16_MAX, 'x')}));
    EXPECT_FALSE(exposure_strings_fit({"a", std::string(UINT16_MAX + 1, 'x')}));
}

// ── the message repl_dev::propose() replicates ───────────────────────────────

TEST(CraftMessageTest, SplitsBackIntoTheHeaderAndKeyItWasMadeOf) {
    auto key = make_internal_login_key(/*client_token=*/42, /*term=*/5);
    auto msg = make_craft_message(CraftEntryType::InternalLogin, /*request_id=*/77, as_blob(key));
    std::vector< uint8_t > no_key;

    auto const [header, split_key] = split_craft_message(as_blob(msg), as_blob(no_key));

    EXPECT_EQ(craft_entry_type(header), CraftEntryType::InternalLogin);
    EXPECT_EQ(craft_request_id(header), 77u);
    EXPECT_EQ(std::vector< uint8_t >(split_key.cbytes(), split_key.cbytes() + split_key.size()), key);
}

TEST(CraftMessageTest, LeavesAnEntryWithAKeyOfItsOwnAsItCame) {
    auto header = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, {});

    auto const [h, k] = split_craft_message(as_blob(header), as_blob(key));

    EXPECT_EQ(h.cbytes(), header.data());
    EXPECT_EQ(h.size(), header.size());
    EXPECT_EQ(k.cbytes(), key.data());
    EXPECT_EQ(k.size(), key.size());
}

TEST(CraftMessageTest, LeavesAMessageTooShortForAHeaderAsItCame) {
    std::vector< uint8_t > short_msg(sizeof(CraftEntryHeader) - 1);
    std::vector< uint8_t > no_key;

    auto const [h, k] = split_craft_message(as_blob(short_msg), as_blob(no_key));

    EXPECT_EQ(h.size(), short_msg.size());
    EXPECT_EQ(k.size(), 0u);
}

TEST(CraftMessageTest, ReadsAHeaderWrittenWithoutARequestId) {
    std::vector< uint8_t > type_only{static_cast< uint8_t >(CraftEntryType::CreateVolume)};
    EXPECT_EQ(craft_entry_type(as_blob(type_only)), CraftEntryType::CreateVolume);
    EXPECT_EQ(craft_request_id(as_blob(type_only)), 0u);
}

TEST(CraftMessageTest, RejectsAHeaderOfAnyOtherSize) {
    for (size_t const size : {size_t{0}, size_t{2}, sizeof(CraftEntryHeader) + 1}) {
        std::vector< uint8_t > header(size);
        EXPECT_FALSE(craft_entry_type(as_blob(header))) << size << " bytes";
        EXPECT_EQ(craft_request_id(as_blob(header)), 0u) << size << " bytes";
    }
}

TEST_F(CraftRaftEntriesTest, AppliesAnEntryWhoseHeaderHasNoRequestId) {
    std::vector< uint8_t > type_only{static_cast< uint8_t >(CraftEntryType::InternalLogin)};
    auto key = make_internal_login_key(/*client_token=*/42, /*term=*/5);

    dev_->raft_listener().on_commit(1, as_blob(type_only), as_blob(key), {}, {});

    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->client_token(), 42u);
}

// ── ProposalWaiters ──────────────────────────────────────────────────────────

TEST(ProposalWaitersTest, HandsARequestBackOnce) {
    ProposalWaiters waiters;
    auto const group = boost::uuids::random_generator()();
    auto const ctx = make_test_proposal_ctx();

    auto const id = waiters.add(group, ctx);

    EXPECT_NE(id, 0u);
    EXPECT_EQ(waiters.take(group, id), ctx);
    EXPECT_EQ(waiters.take(group, id), nullptr);
    EXPECT_EQ(waiters.pending(), 0u);
}

TEST(ProposalWaitersTest, FindsARequestOnlyUnderItsOwnGroup) {
    ProposalWaiters waiters;
    auto const group = boost::uuids::random_generator()();
    auto const id = waiters.add(group, make_test_proposal_ctx());

    EXPECT_EQ(waiters.take(boost::uuids::random_generator()(), id), nullptr);
    EXPECT_EQ(waiters.take(group, 0), nullptr);
    EXPECT_EQ(waiters.pending(), 1u);
}

TEST(ProposalWaitersTest, GivesEveryRequestItsOwnId) {
    ProposalWaiters waiters;
    auto const group = boost::uuids::random_generator()();
    std::set< uint64_t > ids;
    for (int i = 0; i < 100; ++i)
        ids.insert(waiters.add(group, make_test_proposal_ctx()));
    EXPECT_EQ(ids.size(), 100u);
    EXPECT_FALSE(ids.contains(0));
}

TEST(ProposalErrorTest, MapsHomeStoresFailures) {
    using homestore::ReplServiceError;
    EXPECT_EQ(proposal_error(ReplServiceError::NOT_LEADER),
              craft::make_error_condition(craft::craft_error::NOT_LEADER));
    for (auto const err : {ReplServiceError::SERVER_IS_JOINING, ReplServiceError::UNREADY_STATE,
                           ReplServiceError::SERVER_IS_LEAVING, ReplServiceError::STOPPING})
        EXPECT_EQ(proposal_error(err), make_error_condition(volume_error::OFFLINE)) << enum_name(err);
    EXPECT_EQ(proposal_error(ReplServiceError::TIMEOUT), make_error_condition(volume_error::INTERNAL_ERROR));
}

// A failure before the append ends the request; one after it may still commit, so the request waits for the entry.
TEST(ProposalErrorTest, FinalOnlyWhenNothingWasAppended) {
    using homestore::ReplServiceError;
    EXPECT_EQ(final_proposal_error(make_error_condition(ReplServiceError::NOT_LEADER)),
              craft::make_error_condition(craft::craft_error::NOT_LEADER));
    for (auto const err : {ReplServiceError::SERVER_IS_JOINING, ReplServiceError::UNREADY_STATE,
                           ReplServiceError::SERVER_IS_LEAVING, ReplServiceError::STOPPING})
        EXPECT_EQ(final_proposal_error(make_error_condition(err)), make_error_condition(volume_error::OFFLINE))
            << enum_name(err);
    for (auto const err : {ReplServiceError::CANCELLED, ReplServiceError::TIMEOUT, ReplServiceError::FAILED,
                           ReplServiceError::TERM_MISMATCH})
        EXPECT_FALSE(final_proposal_error(make_error_condition(err)).has_value()) << enum_name(err);
    EXPECT_EQ(final_proposal_error(std::make_error_condition(std::errc::io_error)),
              std::make_error_condition(std::errc::io_error));
}

// ── proposal completion (make_homestore_raft_proposer's ctx) ──────────────────

TEST_F(CraftRaftEntriesTest, OnCommitCompletesOwnProposalOk) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    EXPECT_TRUE(outcome->has_value());
    EXPECT_EQ(dev_->last_append_lsn(), 3); // and it was applied
}

TEST_F(CraftRaftEntriesTest, OnCommitMalformedEntryFailsProposal) {
    std::vector< uint8_t > empty_header;
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(empty_header), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INVALID_ENTRY));
}

// The proposal completes with its apply's outcome, not just "dispatched": an entry that parses but whose apply rejects
// it (a verdict past its own watermark) fails the proposal.
TEST_F(CraftRaftEntriesTest, OnCommitApplyRejectionFailsProposal) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{5});
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INVALID_ENTRY));
    EXPECT_EQ(dev_->last_append_lsn(), -1); // nothing applied
}

// An apply that faults the partition (a verdict for a slot already in the index) fails the proposal too.
TEST_F(CraftRaftEntriesTest, OnCommitApplyFaultFailsProposal) {
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    journal_->slots[3] = JournalSlot{.lsn = 3, .all_zeros = false, .lba_off_bytes = 0, .len_bytes = 4};
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3});
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(dev_->is_faulted());
}

// An exception escaping an apply fails that entry's proposal and faults the partition (the apply stopped partway). The
// queue isn't left wedged: the entry committed after it is refused, as on any faulted partition, and the queue stops.
TEST_F(CraftRaftEntriesTest, ApplyThatThrowsFailsProposalAndFaultsWithoutWedgingTheQueue) {
    // The Sync's commit advance throws, from the index. (Its catch-up can't: that runs off the queue, and a pass that
    // throws is a pass without progress -- CatchUpPassThatThrowsIsRetried.)
    for (int64_t l = 0; l <= 5; ++l)
        journal_->slots[l] = JournalSlot{.lsn = l,
                                         .all_zeros = true,
                                         .lba_off_bytes = static_cast< lba_t >(l) * k_page_size,
                                         .len_bytes = k_page_size};
    dev_->seed_lsns(5, {});
    auto const index_throws = [](auto&&...) -> status { throw std::runtime_error("index threw"); };
    dev_->use_test_index(index_throws, index_throws);
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const sync_ctx = make_test_proposal_ctx();
    auto const login_ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, sync_ctx);
    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, login_ctx);

    auto const outcome = take_test_proposal_outcome(sync_ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(dev_->is_faulted());
    auto const login = take_test_proposal_outcome(login_ctx);
    ASSERT_TRUE(login.has_value()) << "the login behind it never completed";
    EXPECT_FALSE(login->has_value());
    EXPECT_EQ(dev_->term(), 0u);
    bool stopped = false;
    homeblocks::detail::detach([](CraftReplDev& dev, bool& stopped) -> sisl::async::task< void > {
        (void)co_await dev.stop_apply();
        stopped = true;
    }(*dev_, stopped));
    EXPECT_TRUE(stopped) << "the apply that threw left the queue running";
}

TEST_F(CraftRaftEntriesTest, OnErrorLeavesTheProposalPending) {
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_error(homestore::ReplServiceError::NOT_LEADER, {}, {}, ctx);

    EXPECT_FALSE(take_test_proposal_outcome(ctx).has_value());
}

TEST_F(CraftRaftEntriesTest, OnRollbackFailsProposalWithNotLeader) {
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_rollback(1, {}, {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
}

// value_awaitable must complete exactly once: a later report for the same proposal is dropped.
TEST_F(CraftRaftEntriesTest, FirstProposalOutcomeWins) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_rollback(1, {}, {}, ctx);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
}

// A journal write that never completes fails at its deadline; one completed before is forgotten, not failed, and a
// late completion of a failed one changes nothing; one within its deadline waits on.
TEST_F(CraftRaftEntriesTest, JournalWriteDeadlinesFailTheOverdueWrites) {
    JournalWriteDeadlines deadlines;
    auto const t0 = JournalWriteDeadlines::clock::now();
    auto const lost = std::make_shared< JournalWriteDeadlines::Wait >();
    auto const written = std::make_shared< JournalWriteDeadlines::Wait >();
    auto const slow = std::make_shared< JournalWriteDeadlines::Wait >();
    deadlines.add(lost, t0 + std::chrono::seconds{1});
    deadlines.add(written, t0 + std::chrono::seconds{1});
    deadlines.add(slow, t0 + std::chrono::seconds{30});
    written->complete(true);

    deadlines.sweep(t0 + std::chrono::seconds{1});
    ASSERT_TRUE(lost->done.await_ready());
    EXPECT_FALSE(lost->done.await_resume());
    ASSERT_TRUE(written->done.await_ready());
    EXPECT_TRUE(written->done.await_resume());
    EXPECT_FALSE(slow->done.await_ready());
    EXPECT_EQ(deadlines.pending(), 1u);

    lost->complete(true); // lands after all: its writer was already told
    slow->complete(true);
    deadlines.sweep(t0 + std::chrono::seconds{60});
    EXPECT_EQ(deadlines.pending(), 0u);
}

// Completed writes leave as new ones are added, without waiting for a sweep.
TEST_F(CraftRaftEntriesTest, JournalWriteDeadlinesForgetCompletedWritesOnAdd) {
    JournalWriteDeadlines deadlines;
    auto const t0 = JournalWriteDeadlines::clock::now();
    auto const first = std::make_shared< JournalWriteDeadlines::Wait >();
    auto const second = std::make_shared< JournalWriteDeadlines::Wait >();
    deadlines.add(first, t0 + std::chrono::seconds{1});
    deadlines.add(second, t0 + std::chrono::seconds{1});
    first->complete(true);
    second->complete(true);
    deadlines.add(std::make_shared< JournalWriteDeadlines::Wait >(), t0 + std::chrono::seconds{2});
    EXPECT_EQ(deadlines.pending(), 1u);
}

// A write whose deadline is earlier than one ahead of it, as after the timeout is lowered at runtime, fails at its own
// deadline, not once the one ahead leaves.
TEST_F(CraftRaftEntriesTest, JournalWriteDeadlinesExpireEachAtItsOwnDeadline) {
    JournalWriteDeadlines deadlines;
    auto const t0 = JournalWriteDeadlines::clock::now();
    auto const slow = std::make_shared< JournalWriteDeadlines::Wait >();
    auto const quick = std::make_shared< JournalWriteDeadlines::Wait >();
    deadlines.add(slow, t0 + std::chrono::seconds{30});
    deadlines.add(quick, t0 + std::chrono::seconds{1});
    deadlines.sweep(t0 + std::chrono::seconds{2});
    EXPECT_TRUE(quick->completed.load()) << "waits behind the write ahead of it";
    EXPECT_FALSE(slow->completed.load()) << "failed before its deadline";
    EXPECT_EQ(deadlines.pending(), 1u);
}

// A sweep drops the completed writes behind one still in flight at the front: one whose completion is lost would
// otherwise hold them all until its own deadline.
TEST_F(CraftRaftEntriesTest, JournalWriteDeadlinesDropCompletedWritesBehindAStuckOne) {
    JournalWriteDeadlines deadlines;
    auto const t0 = JournalWriteDeadlines::clock::now();
    auto const stuck = std::make_shared< JournalWriteDeadlines::Wait >();
    deadlines.add(stuck, t0 + std::chrono::seconds{30});
    for (int i = 0; i < 3; ++i) {
        auto const w = std::make_shared< JournalWriteDeadlines::Wait >();
        deadlines.add(w, t0 + std::chrono::seconds{30});
        w->complete(true);
    }
    ASSERT_EQ(deadlines.pending(), 4u);
    deadlines.sweep(t0 + std::chrono::seconds{1});
    EXPECT_EQ(deadlines.pending(), 1u) << "completed writes held behind the stuck one";
    EXPECT_FALSE(stuck->completed.load()) << "expired before its deadline";
}

// A write whose journal write timed out may still land, referencing its blocks: they stay, and the partition faults,
// as its journal can't be trusted any more.
TEST_F(CraftRaftEntriesTest, WriteWhoseJournalWriteTimesOutFaultsAndKeepsItsBlocks) {
    journal_->fail_on_write = 0;
    journal_->write_error = std::errc::timed_out;
    std::vector< uint8_t > buf(k_page_size, 'x');
    sisl::sg_list data;
    data.size = k_page_size;
    data.iovs.push_back(iovec{buf.data(), buf.size()});
    auto const r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/0,
                    /*addr=*/0, /*len=*/k_page_size, std::move(data)));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_EQ(journal_->free_data_calls, 0);
}

// A write whose blocks the allocator can't be told to keep: a checkpoint passing its slot would leave the slot pointing
// at blocks the allocator may hand out again. The partition faults, the write fails, and the blocks the journal
// references aren't freed.
TEST_F(CraftRaftEntriesTest, WriteWhoseBlocksCantBeCommittedFaults) {
    journal_->fail_commit = true;
    std::vector< uint8_t > buf(k_page_size, 'x');
    sisl::sg_list data;
    data.size = k_page_size;
    data.iovs.push_back(iovec{buf.data(), buf.size()});
    auto const r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/0,
                    /*addr=*/0, /*len=*/k_page_size, std::move(data)));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_EQ(journal_->free_data_calls, 0);
}

// The deadline sweep completes an overdue proposal with timed_out (its outcome is unknown, not rejected), and leaves
// one still within its deadline pending.
TEST_F(CraftRaftEntriesTest, DeadlineSweepExpiresOverdueProposal) {
    ProposalDeadlines deadlines;
    auto const t0 = ProposalDeadlines::clock::now();
    auto const ctx = make_test_proposal_ctx();
    deadlines.add(ctx, t0 + std::chrono::seconds{10});

    deadlines.sweep(t0 + std::chrono::seconds{9});
    EXPECT_FALSE(take_test_proposal_outcome(ctx).has_value()); // still pending
    deadlines.sweep(t0 + std::chrono::seconds{10});

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(deadlines.pending(), 0u);
}

// Overlapping proposals keep their own deadlines: one added later with an earlier deadline expires first, and none
// postpones another (as iomgr v13's shared one-shot timer would).
TEST_F(CraftRaftEntriesTest, OverlappingDeadlinesExpireIndependently) {
    ProposalDeadlines deadlines;
    auto const t0 = ProposalDeadlines::clock::now();
    auto const a = make_test_proposal_ctx();
    auto const b = make_test_proposal_ctx();
    auto const c = make_test_proposal_ctx();
    deadlines.add(a, t0 + std::chrono::seconds{10});
    deadlines.add(b, t0 + std::chrono::seconds{1});
    deadlines.add(c, t0 + std::chrono::seconds{20});

    deadlines.sweep(t0 + std::chrono::seconds{1});
    EXPECT_FALSE(take_test_proposal_outcome(a).has_value());
    EXPECT_TRUE(take_test_proposal_outcome(b).has_value());

    deadlines.sweep(t0 + std::chrono::seconds{10});
    EXPECT_TRUE(take_test_proposal_outcome(a).has_value());
    EXPECT_FALSE(take_test_proposal_outcome(c).has_value());
    EXPECT_EQ(deadlines.pending(), 1u);
}

// The entry commits after its deadline: it's still applied, but the proposer was already told timed_out.
TEST_F(CraftRaftEntriesTest, CommitAfterDeadlineIsAppliedButOutcomeStaysTimedOut) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    ProposalDeadlines deadlines;
    auto const t0 = ProposalDeadlines::clock::now();
    auto const ctx = make_test_proposal_ctx();
    deadlines.add(ctx, t0);

    deadlines.sweep(t0);
    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(dev_->last_append_lsn(), 3); // applied all the same
}

// Closed, as the proposer's stop() does it: hands back every proposal still tracked, with or without a deadline, and
// tracks no more.
TEST_F(CraftRaftEntriesTest, ClosedDeadlinesHandBackThePendingAndTrackNoMore) {
    ProposalDeadlines deadlines;
    auto const a = make_test_proposal_ctx();
    auto const b = make_test_proposal_ctx();
    EXPECT_TRUE(deadlines.add(a, ProposalDeadlines::clock::now() + std::chrono::seconds{10}));
    EXPECT_TRUE(deadlines.add(b, ProposalDeadlines::clock::time_point::max()));

    auto const pending = deadlines.close();
    EXPECT_EQ(pending, (std::vector< intrusive< homestore::repl_req_ctx > >{a, b}));
    EXPECT_EQ(deadlines.pending(), 0u);
    EXPECT_FALSE(deadlines.add(make_test_proposal_ctx(), ProposalDeadlines::clock::now()));
    EXPECT_EQ(deadlines.pending(), 0u);
}

// A proposal that commits before its deadline is released by the next sweep, not held until its deadline.
TEST_F(CraftRaftEntriesTest, SweepDropsCommittedProposalWithoutExpiringIt) {
    auto header_buf = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key_buf = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    ProposalDeadlines deadlines;
    auto const t0 = ProposalDeadlines::clock::now();
    auto const ctx = make_test_proposal_ctx();
    deadlines.add(ctx, t0 + std::chrono::seconds{10});

    dev_->raft_listener().on_commit(1, as_blob(header_buf), as_blob(key_buf), {}, ctx);
    deadlines.sweep(t0 + std::chrono::seconds{1}); // well before the deadline

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    EXPECT_TRUE(outcome->has_value());
    EXPECT_EQ(deadlines.pending(), 0u);
}

// A ctx this backend didn't create (or none, as on a follower) is left alone.
TEST_F(CraftRaftEntriesTest, ForeignProposalCtxIgnored) {
    auto const foreign = intrusive< homestore::repl_req_ctx >{new homestore::repl_req_ctx()};

    dev_->raft_listener().on_error(homestore::ReplServiceError::TIMEOUT, {}, {}, foreign);
    dev_->raft_listener().on_rollback(1, {}, {}, foreign);

    EXPECT_FALSE(take_test_proposal_outcome(foreign).has_value());
}

// ── apply queue (SDSTOR-26655) ────────────────────────────────────────────────
//
// Committed entries apply one at a time, in log order, each fully before the next. Each test holds a Sync(5) apply in
// its commit advance (hold_commits(); slots 3..5 are missing), then commits more entries behind it.

// An InternalLogin committed while a Sync is still applying waits for it, and the Sync's proposal completes only once
// its apply has finished.
TEST_F(CraftRaftEntriesTest, InternalLoginWaitsForSuspendedSyncApply) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const sync_ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, sync_ctx);
    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, {});
    EXPECT_FALSE(take_test_proposal_outcome(sync_ctx).has_value()); // still applying
    EXPECT_EQ(dev_->term(), 0u);                                    // the login waits behind it

    held.reset();

    auto const outcome = take_test_proposal_outcome(sync_ctx);
    ASSERT_TRUE(outcome.has_value());
    EXPECT_TRUE(outcome->has_value());
    EXPECT_EQ(dev_->term(), 5u);
}

// A second Sync committed during the first one's apply changes its state at once, but its I/O (handing its slots to
// the catch-up runner) starts only after the first apply finishes.
TEST_F(CraftRaftEntriesTest, SyncsApplyInLogOrder) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key5 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto key8 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/8, /*client_token=*/0, /*empty_slots=*/{});
    auto const ctx5 = make_test_proposal_ctx();
    auto const ctx8 = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(hdr), as_blob(key5), {}, ctx5);
    dev_->raft_listener().on_commit(2, as_blob(hdr), as_blob(key8), {}, ctx8);
    EXPECT_EQ(dev_->last_append_lsn(), 8);                                 // state: at commit
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{3, 4, 5})); // I/O: only the first Sync's so far
    EXPECT_FALSE(take_test_proposal_outcome(ctx5).has_value());
    EXPECT_FALSE(take_test_proposal_outcome(ctx8).has_value());

    held.reset();

    EXPECT_TRUE(take_test_proposal_outcome(ctx5).has_value());
    EXPECT_TRUE(take_test_proposal_outcome(ctx8).has_value());
    // The first pass found nothing and backs off; the retry fetches up to the second Sync's watermark.
    dev_->end_catch_up_backoff();
    dev_->expire_overdue();
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{3, 4, 5, 6, 7, 8}));
}

// A faulted partition applies nothing more: an entry queued before the fault is dropped, and one that commits after it
// is refused. Neither starts a catch-up nor records an apply.
TEST_F(CraftRaftEntriesTest, AFaultedPartitionAppliesNothingMore) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key5 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto key8 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/8, /*client_token=*/0, /*empty_slots=*/{});
    auto const applied = dev_->durable_state().last_applied_raft_idx;

    dev_->pause_apply();
    dev_->raft_listener().on_commit(1, as_blob(hdr), as_blob(key5), {}, {}); // queued
    dev_->fault_for_test();
    dev_->raft_listener().on_commit(2, as_blob(hdr), as_blob(key8), {}, {}); // refused
    dev_->resume_apply();

    EXPECT_TRUE(fetcher_.last_requested.empty()) << "a catch-up on a faulted partition";
    EXPECT_EQ(dev_->durable_state().last_applied_raft_idx, applied);
    EXPECT_EQ(dev_->last_append_lsn(), 5) << "the Sync committed after the fault changed the state at its commit";
}

// A Sync waiting in the queue already fences writes: its Empty verdict takes effect at commit, so a late write to the
// voided slot is rejected before it can be acked, not discarded once the queue reaches the verdict.
TEST_F(CraftRaftEntriesTest, QueuedSyncVerdictFencesWritesAtCommit) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key3 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    auto key5 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{4});

    dev_->raft_listener().on_commit(1, as_blob(hdr), as_blob(key3), {}, {}); // held in its commit advance
    dev_->raft_listener().on_commit(2, as_blob(hdr), as_blob(key5), {}, {}); // queued behind it
    EXPECT_TRUE(dev_->is_empty_slot(4));

    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/4,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write
    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));

    held.reset();
}

// ...and stops serving the voided slot at commit: its overlay entry is retired then, not when its blocks are freed.
TEST_F(CraftRaftEntriesTest, QueuedSyncVerdictStopsServingVoidedSlotAtCommit) {
    dev_->set_peer_fetcher(&fetcher_);
    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/4,
                    /*addr=*/5 * k_page_size, /*len=*/k_page_size, sisl::sg_list{})); // all_zeros write at lba 5
    ASSERT_TRUE(w.has_value());
    ASSERT_EQ(dev_->overlay_lsn_for(5), 4);
    auto held = hold_commits();
    auto hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key3 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    auto key5 = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{4});

    ASSERT_TRUE(dev_->overlay_has_extent(4));

    dev_->raft_listener().on_commit(1, as_blob(hdr), as_blob(key3), {}, {}); // held in its commit advance
    dev_->raft_listener().on_commit(2, as_blob(hdr), as_blob(key5), {}, {}); // voids the held slot 4
    EXPECT_EQ(dev_->overlay_lsn_for(5), -1);
    EXPECT_FALSE(dev_->overlay_has_extent(4)); // retired through its extent, not an overlay scan

    held.reset();
}

// Later writes to an lsn's LBAs add versions alongside its own, so its extent lasts until its versions are retired.
TEST_F(CraftRaftEntriesTest, OverwrittenWriteKeepsItsOverlayExtent) {
    auto const write_at = [this](int64_t dlsn, uint64_t lba, uint64_t nlbas) {
        return homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, dlsn,
                        /*addr=*/lba * k_page_size, /*len=*/nlbas * k_page_size, sisl::sg_list{})); // all_zeros
    };
    ASSERT_TRUE(write_at(/*dlsn=*/4, /*lba=*/5, /*nlbas=*/2).has_value()); // lbas 5..6
    ASSERT_TRUE(write_at(/*dlsn=*/6, /*lba=*/5, /*nlbas=*/1).has_value());
    ASSERT_TRUE(write_at(/*dlsn=*/7, /*lba=*/6, /*nlbas=*/1).has_value());

    EXPECT_TRUE(dev_->overlay_has_extent(4));
    EXPECT_TRUE(dev_->overlay_has_extent(6));
    EXPECT_TRUE(dev_->overlay_has_extent(7));
}

// A committed InternalLogin waiting in the queue already fences the old session: its writes are rejected from the
// login's commit, not once the queue reaches it. The new term is admitted only when the login applies.
TEST_F(CraftRaftEntriesTest, QueuedLoginFencesOldSessionWritesAtCommit) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const write_at = [this](uint64_t term, int64_t dlsn) {
        return homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{.term = term, .commit_lsn = -1, .all_committed_lsn = -1}, dlsn,
                        /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write
    };
    auto const stale = craft::make_error_condition(craft::craft_error::STALE_TERM);

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, {});   // held in its commit advance
    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, {}); // queued behind it

    auto old_session = write_at(/*term=*/0, /*dlsn=*/6);
    ASSERT_FALSE(old_session.has_value());
    EXPECT_EQ(old_session.error(), stale);
    auto new_session = write_at(/*term=*/5, /*dlsn=*/6); // not admitted until the login applies
    ASSERT_FALSE(new_session.has_value());
    EXPECT_EQ(new_session.error(), stale);
    // The old session's swap point is fenced as its writes are (Case 7): its J is no longer the client's word.
    auto const swap_at = [this](uint64_t term) {
        return homeblocks::detail::sync_get(
            dev_->swap_point(craft::client_hdr{.term = term, .commit_lsn = -1, .all_committed_lsn = -1}, /*j=*/3));
    };
    auto old_swap = swap_at(/*term=*/0);
    ASSERT_FALSE(old_swap.has_value());
    EXPECT_EQ(old_swap.error(), stale);
    auto const queued = dev_->status_of(dev_->metrics_sample()).session;
    EXPECT_EQ(queued.term, 0u);
    EXPECT_EQ(queued.login_fence_term, 5u);

    held.reset();

    EXPECT_TRUE(write_at(/*term=*/5, /*dlsn=*/6).has_value());
    EXPECT_TRUE(swap_at(/*term=*/5).has_value());
    EXPECT_EQ(dev_->status_of(dev_->metrics_sample()).session.term, 5u);
}

// An old-session write already in flight when the login commits isn't acked either: its post-flight check sees the
// fence, though the login itself is still queued.
TEST_F(CraftRaftEntriesTest, QueuedLoginFencesInFlightOldSessionWrite) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, {}); // held in its commit advance
    journal_->on_write = [&](int64_t) {
        dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, {}); // queued behind it
    };

    auto r = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/6,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // empty data -> all_zeros write

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->term(), 0u); // the login hasn't applied yet

    journal_->on_write = nullptr;
    held.reset();
}

// A malformed entry fails its proposal at once, even while an apply is in progress, and doesn't block later entries.
TEST_F(CraftRaftEntriesTest, MalformedEntryFailsAtOnceWithoutStallingTheQueue) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    std::vector< uint8_t > bad_hdr; // too small to hold an entry type
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const bad_ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, {});
    dev_->raft_listener().on_commit(2, as_blob(bad_hdr), as_blob(sync_key), {}, bad_ctx);
    auto const bad = take_test_proposal_outcome(bad_ctx);
    ASSERT_TRUE(bad.has_value());
    ASSERT_FALSE(bad->has_value());
    EXPECT_EQ(bad->error(), make_error_condition(volume_error::INVALID_ENTRY));
    dev_->raft_listener().on_commit(3, as_blob(login_hdr), as_blob(login_key), {}, {});

    held.reset();

    EXPECT_EQ(dev_->term(), 5u);
}

// stop_apply() waits out the apply in progress and fails the queued entry unapplied; an entry committed after it
// fails too.
TEST_F(CraftRaftEntriesTest, StopApplyWaitsOutInFlightApplyAndDropsTheRest) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{});
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    auto const sync_ctx = make_test_proposal_ctx();
    auto const login_ctx = make_test_proposal_ctx();
    auto const canceled = std::make_error_condition(std::errc::operation_canceled);

    dev_->raft_listener().on_commit(1, as_blob(sync_hdr), as_blob(sync_key), {}, sync_ctx);
    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, login_ctx);
    bool stopped = false;
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool& done) -> async_status {
        auto r = co_await dev->stop_apply();
        done = true;
        co_return r;
    }(dev_, stopped));

    EXPECT_FALSE(stopped); // the Sync is still applying
    auto const dropped = take_test_proposal_outcome(login_ctx);
    ASSERT_TRUE(dropped.has_value());
    ASSERT_FALSE(dropped->has_value());
    EXPECT_EQ(dropped->error(), canceled);

    held.reset();

    EXPECT_TRUE(stopped);
    auto const applied = take_test_proposal_outcome(sync_ctx);
    ASSERT_TRUE(applied.has_value());
    EXPECT_TRUE(applied->has_value());
    EXPECT_EQ(dev_->term(), 0u); // the dropped login never applied

    auto const late_ctx = make_test_proposal_ctx();
    dev_->raft_listener().on_commit(3, as_blob(login_hdr), as_blob(login_key), {}, late_ctx);
    auto const late = take_test_proposal_outcome(late_ctx);
    ASSERT_TRUE(late.has_value());
    ASSERT_FALSE(late->has_value());
    EXPECT_EQ(late->error(), canceled);
    EXPECT_EQ(dev_->term(), 0u);

    // A Sync committed after the stop changes no state either: no watermark, no verdict.
    auto late_sync_key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/8, /*client_token=*/0, /*empty_slots=*/{7});
    auto const late_sync_ctx = make_test_proposal_ctx();
    dev_->raft_listener().on_commit(4, as_blob(sync_hdr), as_blob(late_sync_key), {}, late_sync_ctx);
    auto const late_sync = take_test_proposal_outcome(late_sync_ctx);
    ASSERT_TRUE(late_sync.has_value());
    ASSERT_FALSE(late_sync->has_value());
    EXPECT_EQ(late_sync->error(), canceled);
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_FALSE(dev_->is_empty_slot(7));
}

// ══ S8: durable partition state and restart recovery (SDSTOR-22745) ══════════

// One page at lba lsn, carrying data (so freeing it frees blocks) unless zeros.
// A data slot carries one page of payload (zeros, shared by every slot: nothing writes it), as a fetched slot must
// (install_fetched_slot() refuses one without its bytes).
JournalSlot page_slot(int64_t lsn, bool zeros = false) {
    static std::vector< uint8_t > page(k_page_size, 0);
    JournalSlot slot{.lsn = lsn,
                     .all_zeros = zeros,
                     .lba_off_bytes = static_cast< lba_t >(lsn) * k_page_size,
                     .len_bytes = k_page_size,
                     .csums = zeros ? std::vector< homestore::csum_t >{} : std::vector< homestore::csum_t >{1}};
    if (!zeros) {
        slot.data = sisl::sg_list{.size = k_page_size, .iovs = {iovec{page.data(), k_page_size}}};
        seal_payload(slot);
    }
    return slot;
}

// Zero slots go through the index's delete path, which reports the blocks it unmapped (see replace_on_delete).
std::map< int64_t, JournalSlot > page_slots(std::initializer_list< int64_t > lsns, bool zeros = false) {
    std::map< int64_t, JournalSlot > m;
    for (int64_t l : lsns)
        m[l] = page_slot(l, zeros);
    return m;
}

CraftDurableState sample_state() {
    return CraftDurableState{.term = 3,
                             .client_token = 77,
                             .last_applied_raft_idx = 9,
                             .durable_commit_lsn = 1,
                             .sync_watermark = 6,
                             .empty_lsns = {4}};
}

// A keep_alive reporting the set-wide committed prefix: it drives the journal reclaim.
auto keep_alive_with(CraftReplDev& dev, int64_t all_committed_lsn) {
    return homeblocks::detail::sync_get(dev.keep_alive(craft::client_hdr{dev.term(), -1, all_committed_lsn}));
}

// An index that maps each LBA to its block, and reports what each write replaces and each delete unmaps.
struct MapIndex {
    std::map< lba_t, homestore::blk_id > mapped;
    auto writes() {
        return [this](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >& info) -> status {
            for (auto& [lba, b] : info) {
                if (auto it = mapped.find(lba); it != mapped.end()) b.old_blkid = it->second;
                mapped[lba] = b.new_blkid;
            }
            return ok();
        };
    }
    auto deletes() {
        return [this](lba_t start, lba_t end, std::vector< homestore::blk_id >& freed) -> status {
            for (lba_t l = start; l <= end; ++l) {
                if (auto it = mapped.find(l); it != mapped.end()) {
                    freed.push_back(it->second);
                    mapped.erase(it);
                }
            }
            return ok();
        };
    }
};

// An index that applies nothing and replaces block 7 + LBA at every LBA it unmaps or remaps (a block is superseded
// once).
status replace_on_write(lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >& info) {
    for (auto& [lba, b] : info)
        b.old_blkid = homestore::blk_id{static_cast< homestore::blk_num_t >(7 + lba), 1, 0};
    return ok();
}
status replace_on_delete(lba_t start, lba_t, std::vector< homestore::blk_id >& freed) {
    freed.push_back(homestore::blk_id{static_cast< homestore::blk_num_t >(7 + start), 1, 0});
    return ok();
}

// ── LoginAborted (SDSTOR-22910) ──────────────────────────────────────────────

std::vector< uint8_t > make_login_aborted_key(uint64_t client_token, uint64_t term) {
    std::vector< uint8_t > buf(sizeof(LoginAbortedPayload));
    serialize_login_aborted(buf.data(), client_token, term);
    return buf;
}

TEST(LoginAbortedCodecTest, RoundTrip) {
    auto buf = make_login_aborted_key(/*client_token=*/42, /*term=*/5);
    EXPECT_EQ(buf[0], LoginAbortedPayload::VERSION);
    auto const out = parse_login_aborted(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->client_token, 42u);
    EXPECT_EQ(out->term, 5u);
}

TEST(LoginAbortedCodecTest, RejectsAnotherSizeVersionOrTermZero) {
    auto buf = make_login_aborted_key(/*client_token=*/42, /*term=*/5);
    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parse_login_aborted(as_blob(truncated)));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(parse_login_aborted(as_blob(padded)));
    auto other = buf;
    other[0] = LoginAbortedPayload::VERSION + 1;
    EXPECT_FALSE(parse_login_aborted(as_blob(other)));
    auto zero = make_login_aborted_key(42, /*term=*/0);
    EXPECT_FALSE(parse_login_aborted(as_blob(zero)));
}

// Committed, it ends its login: the term is final, and the fence that login raised here lifts. A newer login's fence
// is left alone.
TEST_F(CraftRaftEntriesTest, LoginAbortedLiftsOnlyItsOwnLoginsFence) {
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/2, /*is_login=*/true)).has_value());
    commit(1, make_header(CraftEntryType::LoginAborted), make_login_aborted_key(7, /*term=*/1)); // an older login's
    EXPECT_EQ(dev_->fence_term(), 2u);
    EXPECT_EQ(dev_->aborted_upto(), 1u);

    commit(2, make_header(CraftEntryType::LoginAborted), make_login_aborted_key(7, /*term=*/2));
    EXPECT_EQ(dev_->fence_term(), 0u) << "back to the session";
    EXPECT_EQ(dev_->aborted_upto(), 2u);

    // D6: a delayed poll for the aborted login doesn't fence again.
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/2, /*is_login=*/true)).has_value());
    EXPECT_EQ(dev_->fence_term(), 0u);
}

// An abort that commits behind its login's InternalLogin loses: the session is installed, and stays.
TEST_F(CraftRaftEntriesTest, LoginAbortedBehindItsInternalLoginIsIgnored) {
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::LoginAborted), make_login_aborted_key(7, /*term=*/1));
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->aborted_upto(), 0u);
}

// A repeated poll for the same login waits for the fence to be durable too: when the first poll's persist failed, it
// fails the same way rather than counting as fenced.
TEST_F(CraftRaftEntriesTest, ARepeatedPollWaitsForADurableFence) {
    auto* store = with_store();
    store->fail_persist = true;
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/3, /*is_login=*/true)).has_value());
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/3, /*is_login=*/true)).has_value())
        << "the fence isn't durable yet";
    store->fail_persist = false;
    auto const r = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/3, /*is_login=*/true));
    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->fence_term, 3u);
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->fence_term, 3u);
}

// The fence and aborted_upto survive a restart: a restart must not lift a fence, nor let a login reuse an aborted term.
TEST_F(CraftRaftEntriesTest, TheFenceAndAbortsSurviveARestart) {
    auto* store = with_store();
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/3, /*is_login=*/true)).has_value());
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->fence_term, 3u) << "persisted before the poll's reply";
    commit(1, make_header(CraftEntryType::LoginAborted), make_login_aborted_key(7, /*term=*/2));
    ASSERT_TRUE(store->saved);
    auto image = *store->saved;
    EXPECT_EQ(image.aborted_upto, 2u);

    restart(image, {});

    EXPECT_EQ(dev_->fence_term(), 3u);
    EXPECT_EQ(dev_->aborted_upto(), 2u);
}

// The RAFT term of the entries committed only rises, goes into the image, and comes back with a restart: the peer-plane
// fence must not be lowered by a restart, as the entries that carried it may be compacted away.
TEST_F(CraftRaftEntriesTest, TheRaftTermOnlyRisesAndSurvivesARestart) {
    auto* store = with_store();
    dev_->note_raft_term(4);
    dev_->note_raft_term(2);
    EXPECT_EQ(dev_->raft_term(), 4u);
    EXPECT_EQ(dev_->durable_state().raft_term, 4u);
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->raft_term, 4u);

    restart(*store->saved, {});

    EXPECT_EQ(dev_->raft_term(), 4u);
}

// A peer request from a leader below the RAFT term committed here is refused STALE_TERM; at or above it, or without a
// term (a follower's, or a member from before the fence), it is answered.
TEST_F(CraftRaftEntriesTest, APeerRequestFromALowerRaftTermIsRefused) {
    dev_->note_raft_term(4);
    EXPECT_EQ(dev_->refuse_raft_term(3), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->refuse_raft_term(0), std::nullopt);
    EXPECT_EQ(dev_->refuse_raft_term(4), std::nullopt);
    EXPECT_EQ(dev_->refuse_raft_term(5), std::nullopt);
}

std::vector< uint8_t > make_internal_logout_key(uint64_t client_token, uint64_t term) {
    std::vector< uint8_t > buf(sizeof(InternalLogoutPayload));
    serialize_internal_logout(buf.data(), client_token, term);
    return buf;
}

TEST(InternalLogoutCodecTest, RoundTripsAndRejectsMalformedKeys) {
    auto buf = make_internal_logout_key(/*client_token=*/42, /*term=*/5);
    EXPECT_EQ(buf[0], InternalLogoutPayload::VERSION);
    auto const out = parse_internal_logout(as_blob(buf));
    ASSERT_TRUE(out);
    EXPECT_EQ(out->client_token, 42u);
    EXPECT_EQ(out->term, 5u);

    auto truncated = std::vector< uint8_t >(buf.begin(), buf.end() - 1);
    EXPECT_FALSE(parse_internal_logout(as_blob(truncated)));
    auto other = buf;
    other[0] = InternalLogoutPayload::VERSION + 1;
    EXPECT_FALSE(parse_internal_logout(as_blob(other)));
    auto zero = make_internal_logout_key(42, /*term=*/0);
    EXPECT_FALSE(parse_internal_logout(as_blob(zero)));
}

// Committed, it ends the session: no active client, the token cleared, the term kept. The next login goes above it
// and admits a client again.
TEST_F(CraftRaftEntriesTest, InternalLogoutEndsTheSessionAndKeepsTheTerm) {
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->client_token(), 0u);

    commit(3, make_header(CraftEntryType::InternalLogin), make_internal_login_key(8, /*term=*/2, /*rs=*/-1));
    EXPECT_FALSE(dev_->logged_out());
    EXPECT_EQ(dev_->term(), 2u);
    EXPECT_EQ(dev_->client_token(), 8u);
}

// One that commits behind a newer login names a session already replaced: rejected, the newer session goes on.
TEST_F(CraftRaftEntriesTest, InternalLogoutForAReplacedSessionIsRejected) {
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogin), make_internal_login_key(8, /*term=*/2, /*rs=*/-1));
    auto hdr = make_header(CraftEntryType::InternalLogout);
    auto key = make_internal_logout_key(7, /*term=*/1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(3, as_blob(hdr), as_blob(key), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(dev_->logged_out());
    EXPECT_EQ(dev_->term(), 2u);
}

// The logout survives a restart, because its entry may be compacted out of the RAFT log.
TEST_F(CraftRaftEntriesTest, ALogoutSurvivesARestart) {
    auto* store = with_store();
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->logged_out_term, 1u);

    restart(*store->saved, {});

    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->term(), 1u);
}

// A member whose queue lags commits InternalLogin(1) and then InternalLogout(1) before the login applies. The logout
// is decided against the committed login, so it's accepted here as on the leader, and the login then applies with its
// session already ended: it doesn't admit the client the logout ended.
TEST_F(CraftRaftEntriesTest, ALogoutBehindAQueuedLoginEndsItsSession) {
    dev_->pause_apply();
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));
    EXPECT_EQ(dev_->logged_out_term(), 1u) << "decided at commit";
    EXPECT_EQ(dev_->term(), 0u) << "the login hasn't applied";

    dev_->resume_apply();

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->client_token(), 0u);
    EXPECT_EQ(dev_->durable_state().client_token, 0u);
}

// The same across a restart taken before the login applied: the image holds the logout's term and the pending login,
// which applies at recovery with its session ended.
TEST_F(CraftRaftEntriesTest, ALogoutBehindAQueuedLoginSurvivesARestart) {
    auto* store = with_store();
    dev_->pause_apply();
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->logged_out_term, 1u);
    EXPECT_EQ(store->saved->term, 0u);

    restart(*store->saved, {});

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->client_token(), 0u);
}

// A logout commits while the login's apply waits for its persist: the login has set the image's term and token, not
// yet the session. The image's token is cleared too, so the ended session's token isn't persisted again or restored.
TEST_F(CraftRaftEntriesTest, ALogoutDuringALoginsPersistClearsTheImagesToken) {
    auto* store = with_store();
    store->hold = true; // the login's apply persists first
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/-1));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));

    store->gate.complete(true);

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->client_token(), 0u);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->client_token, 0u);
    restart(*store->saved, {});
    EXPECT_EQ(dev_->client_token(), 0u);
    EXPECT_TRUE(dev_->logged_out());
}

// An ordinary Sync of a logged-out session (a former leader's round, delayed or forwarded) is rejected at commit and
// installs nothing. A login's Sync, which carries the old session's term and settles it for the next login, still
// applies.
TEST_F(CraftRaftEntriesTest, ASyncBehindALogoutIsRejected) {
    dev_->seed_lsns(5, {});
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(7, /*term=*/1, /*rs=*/5));
    commit(2, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(7, /*term=*/1));
    auto sync_hdr = make_header(CraftEntryType::SyncRSCommitLSN);
    auto stale = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/7, /*client_token=*/7, {7}, /*term=*/1);
    auto const ctx = make_test_proposal_ctx();

    dev_->raft_listener().on_commit(3, as_blob(sync_hdr), as_blob(stale), {}, ctx);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->last_append_lsn(), 5); // its watermark wasn't installed
    EXPECT_FALSE(dev_->is_missing(6));     // nor the gap it would have opened

    auto settle = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/6, /*client_token=*/7, {6}, /*term=*/1,
                                              /*login_term=*/2);
    auto const settle_ctx = make_test_proposal_ctx();
    dev_->raft_listener().on_commit(4, as_blob(sync_hdr), as_blob(settle), {}, settle_ctx);
    auto const settled = take_test_proposal_outcome(settle_ctx);
    ASSERT_TRUE(settled.has_value());
    EXPECT_TRUE(settled->has_value()) << settled->error().message();
    EXPECT_TRUE(dev_->is_empty_slot(6));
}

// A joiner's mark survives a restart (Case 7): the record it was seeded with, before the volume's superblock, restores
// it, and so does a later image. It ends as it would have: once commit_lsn reaches the client's swap point J
// (first_target - 1).
TEST_F(CraftRaftEntriesTest, AJoinersMarkSurvivesARestart) {
    restart(CraftDurableState{.joiner = 1}, {});
    EXPECT_TRUE(dev_->pending_joiner()) << "the seeded record: the client hasn't written here yet";
    EXPECT_EQ(dev_->first_target(), -1);

    restart(CraftDurableState{.durable_commit_lsn = 3, .joiner = 1, .first_target = 5}, {});
    EXPECT_TRUE(dev_->pending_joiner()) << "slot 4 is still to fetch";
    EXPECT_EQ(dev_->first_target(), 5);

    restart(CraftDurableState{.durable_commit_lsn = 4, .joiner = 1, .first_target = 5}, {});
    EXPECT_FALSE(dev_->pending_joiner()) << "every slot below the client's first write here";

    restart(std::nullopt, {});
    EXPECT_FALSE(dev_->pending_joiner()) << "no record: an original member's new partition";
}

// ── codec ──

// v10 carries the joiner flag and its first target, v9 the superseded blocks held with no record naming them, v8 where
// superseded blocks started being held, v7 the RAFT term of the entries committed, v6 a snapshot
// install's journal floor, read gate and snapshot index and the RetainFrom pins, v5 logged_out_term, v4 the fence and
// aborted_upto. An older image decodes with the fields it lacks at their defaults, because none of them existed when it
// was written; a v7 or older one with the hold unknown, as the code that wrote it freed superseded blocks earlier.
TEST(CraftDurableStateCodec, CarriesTheFenceLogoutAndInstallAndDecodesOlderImages) {
    auto s = sample_state();
    s.fence_term = 4;
    s.aborted_upto = 3;
    s.logged_out_term = 3;
    s.journal_floor = 1;
    s.read_gate = 9;
    s.install_p = 11;
    s.install_gate_floor = 10;
    s.install_raft_idx = 200;
    s.install_voided = {12, 13, 15};
    s.raft_term = 6;
    s.hold_superseded_from = 14;
    s.held_blocks = {CraftHeldBlock{.replacing = 15, .chunk = 2, .blk = 77},
                     CraftHeldBlock{.replacing = 16, .chunk = 3, .blk = 5}};
    s.joiner = 1;
    s.first_target = 42;
    {
        auto const cur = encode_durable_state(s);
        auto const d = decode_durable_state(cur.data(), cur.size());
        ASSERT_TRUE(d);
        EXPECT_EQ(*d, s);
        auto img = cur;
        img.resize(img.size() - 1); // a held record cut short
        EXPECT_FALSE(decode_durable_state(img.data(), img.size()));
    }
    s.held_blocks.clear();
    {
        auto const cur = encode_durable_state(s);
        auto bad = s;
        bad.install_voided.clear();
        auto img = encode_durable_state(bad);
        img.insert(img.end(), cur.end() - sizeof(int64_t), cur.end()); // a voided dLSN the header doesn't count
        EXPECT_FALSE(decode_durable_state(img.data(), img.size()));
    }
    // The older images below are cut from one with nothing voided and nothing held, as those end the image.
    s.install_voided.clear();
    auto const cur = encode_durable_state(s);

    constexpr size_t k_v3_header = 8 + 4 * 4 + 5 * 8;
    constexpr size_t k_v4_header = k_v3_header + 2 * sizeof(uint64_t);
    constexpr size_t k_v5_header = k_v4_header + sizeof(uint64_t);
    // the install fields, and the voided dLSNs' and the pins' counts
    constexpr size_t k_v6_header = k_v5_header + 5 * sizeof(int64_t) + 2 * sizeof(uint32_t);
    constexpr size_t k_v7_header = k_v6_header + sizeof(uint64_t); // the RAFT term
    constexpr size_t k_v8_header = k_v7_header + sizeof(int64_t);  // where superseded blocks started being held
    constexpr size_t k_v9_header = k_v8_header + sizeof(uint32_t); // the held blocks' count
    constexpr size_t k_v10_header = k_v9_header + sizeof(uint8_t) + sizeof(int64_t); // the joiner and its first target
    constexpr size_t k_v11_header = k_v10_header + sizeof(uint32_t);                 // the owner pins' count
    // An older image: the header cut after `header` bytes (its trailing fields gone), that version.
    auto const older = [&cur](size_t header, uint32_t version) {
        std::vector< uint8_t > img(cur.begin(), cur.begin() + header);
        img.insert(img.end(), cur.begin() + k_v11_header, cur.end());
        std::memcpy(img.data() + 8, &version, sizeof(version));
        return img;
    };

    // A joiner flag other than 0 or 1, or a first target below -1, is a malformed image.
    {
        auto bad = cur;
        bad[k_v9_header] = 2;
        EXPECT_FALSE(decode_durable_state(bad.data(), bad.size()));
    }
    {
        auto bad = cur;
        int64_t const below = -2;
        std::memcpy(bad.data() + k_v9_header + sizeof(uint8_t), &below, sizeof(below));
        EXPECT_FALSE(decode_durable_state(bad.data(), bad.size()));
    }

    auto const v10 = older(k_v10_header, 10); // no member's own pin
    auto const d10 = decode_durable_state(v10.data(), v10.size());
    ASSERT_TRUE(d10);
    EXPECT_EQ(*d10, s);

    auto const v9 = older(k_v9_header, 9); // no joiner: every member of an older image predates joining
    auto const d9 = decode_durable_state(v9.data(), v9.size());
    ASSERT_TRUE(d9);
    auto expected = s;
    expected.joiner = 0;
    expected.first_target = -1;
    EXPECT_EQ(*d9, expected);

    auto const v8 = older(k_v8_header, 8); // nothing held without a record saved
    auto const d8 = decode_durable_state(v8.data(), v8.size());
    ASSERT_TRUE(d8);
    EXPECT_EQ(*d8, expected);

    auto const v7 = older(k_v7_header, 7); // superseded blocks freed at the durable frontier
    auto const d7 = decode_durable_state(v7.data(), v7.size());
    ASSERT_TRUE(d7);
    expected.hold_superseded_from = CraftDurableState::k_hold_unknown;
    EXPECT_EQ(*d7, expected);

    auto const v6 = older(k_v6_header, 6); // no RAFT term
    auto const d6 = decode_durable_state(v6.data(), v6.size());
    ASSERT_TRUE(d6);
    expected.raft_term = 0;
    EXPECT_EQ(*d6, expected);

    auto const v5 = older(k_v5_header, 5); // no install either
    auto const d5 = decode_durable_state(v5.data(), v5.size());
    ASSERT_TRUE(d5);
    expected.journal_floor = -1;
    expected.read_gate = -1;
    expected.install_p = -1;
    expected.install_gate_floor = -1;
    expected.install_raft_idx = -1;
    EXPECT_EQ(*d5, expected);

    auto const v4 = older(k_v4_header, 4); // no logout either
    auto const d4 = decode_durable_state(v4.data(), v4.size());
    ASSERT_TRUE(d4);
    expected.logged_out_term = 0;
    EXPECT_EQ(*d4, expected);

    auto const v3 = older(k_v3_header, 3); // no fence or aborted_upto either
    auto const d3 = decode_durable_state(v3.data(), v3.size());
    ASSERT_TRUE(d3);
    expected.fence_term = 0;
    expected.aborted_upto = 0;
    EXPECT_EQ(*d3, expected);

    // A logout of a term no login reached, neither the session nor one in the history, is a malformed image.
    auto bad = v7;
    uint64_t const beyond = 4;
    std::memcpy(bad.data() + k_v4_header, &beyond, sizeof(beyond));
    EXPECT_FALSE(decode_durable_state(bad.data(), bad.size()));
}

TEST(CraftDurableStateCodec, RoundTrips) {
    for (auto const& s : {sample_state(), CraftDurableState{}}) {
        auto const bytes = encode_durable_state(s);
        auto const d = decode_durable_state(bytes.data(), bytes.size());
        ASSERT_TRUE(d.has_value());
        EXPECT_EQ(*d, s);
    }
}

// RetainFrom and ReleaseRetain keys: a round trip, and a key of another size or version is refused.
TEST(CraftRetainEntries, KeysRoundTripAndRejectOtherFormats) {
    auto const pin = serialize_retain_from(40, 0xabcd, 7);
    auto const r = parse_retain_from(sisl::blob{pin.data(), static_cast< uint32_t >(pin.size())});
    ASSERT_TRUE(r);
    EXPECT_EQ(r->raft_idx, 40);
    EXPECT_EQ(r->digest, 0xabcdu);
    EXPECT_EQ(r->w, 7);
    auto const rel = serialize_release_retain(40, 0xabcd);
    auto const u = parse_release_retain(sisl::blob{rel.data(), static_cast< uint32_t >(rel.size())});
    ASSERT_TRUE(u);
    EXPECT_EQ(u->raft_idx, 40);
    EXPECT_EQ(u->digest, 0xabcdu);

    EXPECT_FALSE(parse_retain_from(sisl::blob{rel.data(), static_cast< uint32_t >(rel.size())})) << "a release's key";
    auto bad = pin;
    bad[0] = RetainFromPayload::VERSION + 1;
    EXPECT_FALSE(parse_retain_from(sisl::blob{bad.data(), static_cast< uint32_t >(bad.size())}));
    auto const at = [](int64_t w) {
        auto const k = serialize_retain_from(40, 0xabcd, w);
        return parse_retain_from(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    EXPECT_TRUE(at(-1)) << "no data yet";
    EXPECT_FALSE(at(-2)) << "a watermark below -1";
    EXPECT_FALSE(at(std::numeric_limits< int64_t >::min()));
    EXPECT_FALSE(at(std::numeric_limits< int64_t >::max())) << "the reserved install-in-progress sentinel";
}

// RetainOwner and ReleaseOwner keys: a round trip; a nil owner, a W below -1 or INT64_MAX, an entry below 1, another
// size or version is refused.
TEST(CraftRetainEntries, OwnerKeysRoundTripAndRejectOtherFormats) {
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const pin = serialize_retain_owner(a, 7);
    auto const r = parse_retain_owner(sisl::blob{pin.data(), static_cast< uint32_t >(pin.size())});
    ASSERT_TRUE(r);
    EXPECT_EQ(r->owner, a);
    EXPECT_EQ(r->w, 7);
    auto const rel = serialize_release_owner(a, 60);
    auto const u = parse_release_owner(sisl::blob{rel.data(), static_cast< uint32_t >(rel.size())});
    ASSERT_TRUE(u);
    EXPECT_EQ(u->owner, a);
    EXPECT_EQ(u->entry, 60);
    auto const own = [](boost::uuids::uuid const& o, int64_t w) {
        auto const k = serialize_retain_owner(o, w);
        return parse_retain_owner(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    EXPECT_TRUE(own(a, -1)) << "no data yet";
    EXPECT_FALSE(own(a, -2));
    EXPECT_FALSE(own(a, std::numeric_limits< int64_t >::max()));
    EXPECT_FALSE(own(boost::uuids::uuid{}, 7)) << "no owner";
    auto const released = [](int64_t entry) {
        auto const k =
            serialize_release_owner(boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f"), entry);
        return parse_release_owner(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    EXPECT_FALSE(released(0)) << "no entry";
    auto bad = pin;
    bad[0] = RetainOwnerPayload::VERSION + 1;
    EXPECT_FALSE(parse_retain_owner(sisl::blob{bad.data(), static_cast< uint32_t >(bad.size())}));
    auto const from = serialize_retain_from(40, 9, 3);
    EXPECT_FALSE(parse_retain_owner(sisl::blob{from.data(), static_cast< uint32_t >(from.size())})) << "another size";
}

// v5 carries the RetainFrom pins, after the pending entries.
TEST(CraftDurableStateCodec, RetainPinsRoundTrip) {
    auto s = sample_state();
    s.retain_pins = {CraftRetainPin{.raft_idx = 40, .digest = 0xabcd, .w = 3, .entry = 41},
                     CraftRetainPin{.raft_idx = 90, .digest = 7, .w = 5}};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);
    EXPECT_FALSE(decode_durable_state(bytes.data(), bytes.size() - 1).has_value()) << "a pin cut short";
}

// v11 carries the members' own pins at the image's end: one per member.
TEST(CraftDurableStateCodec, OwnerPinsRoundTrip) {
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const b = boost::uuids::string_generator()("b0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto s = sample_state();
    s.retain_pins = {CraftRetainPin{.raft_idx = 40, .digest = 0xabcd, .w = 3, .entry = 41}};
    s.owner_pins = {CraftOwnerPin{.owner = a, .w = 7, .entry = 60}, CraftOwnerPin{.owner = b, .w = -1, .entry = 61}};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);
    EXPECT_FALSE(decode_durable_state(bytes.data(), bytes.size() - 1).has_value()) << "a pin cut short";
    auto twice = s;
    twice.owner_pins[1].owner = a;
    auto const dup = encode_durable_state(twice);
    EXPECT_FALSE(decode_durable_state(dup.data(), dup.size()).has_value()) << "one member pinned twice";
}

TEST(CraftDurableStateCodec, RejectsMalformedImages) {
    auto s = sample_state();
    s.empty_lsns = {4, 9};
    auto const good = encode_durable_state(s);

    EXPECT_FALSE(decode_durable_state(nullptr, 0).has_value());
    EXPECT_FALSE(decode_durable_state(good.data(), 10).has_value());              // shorter than the header
    EXPECT_FALSE(decode_durable_state(good.data(), good.size() - 1).has_value()); // verdicts cut short
    auto longer = good;
    longer.push_back(0);
    EXPECT_FALSE(decode_durable_state(longer.data(), longer.size()).has_value()); // trailing bytes

    auto bad_magic = good;
    bad_magic[0] ^= 0xff;
    EXPECT_FALSE(decode_durable_state(bad_magic.data(), bad_magic.size()).has_value());
    auto bad_version = good;
    bad_version[8] ^= 0xff;
    EXPECT_FALSE(decode_durable_state(bad_version.data(), bad_version.size()).has_value());

    // Verdicts must be strictly ascending and not negative; at or below the frontier (1) is fine.
    size_t const first = good.size() - 2 * sizeof(int64_t);
    int64_t const nine = 9, four = 4, one = 1, negative = -1;
    auto unsorted = good;
    std::memcpy(unsorted.data() + first, &nine, sizeof(nine));
    std::memcpy(unsorted.data() + first + sizeof(int64_t), &four, sizeof(four));
    EXPECT_FALSE(decode_durable_state(unsorted.data(), unsorted.size()).has_value());
    auto below_zero = good;
    std::memcpy(below_zero.data() + first, &negative, sizeof(negative));
    EXPECT_FALSE(decode_durable_state(below_zero.data(), below_zero.size()).has_value());
    auto at_frontier = good;
    std::memcpy(at_frontier.data() + first, &one, sizeof(one));
    EXPECT_TRUE(decode_durable_state(at_frontier.data(), at_frontier.size()).has_value());
}

// ── write-ahead persistence ──

// Without a store nothing is persisted, and the applies work as before.
TEST_F(CraftRaftEntriesTest, WithoutAStoreNothingIsPersisted) {
    EXPECT_TRUE(homeblocks::detail::sync_get(persist()).has_value());
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(42, 5));
    EXPECT_EQ(dev_->term(), 5u);
}

// InternalLogin makes the new session durable, then admits it; the image then records the entry as applied.
TEST_F(CraftRaftEntriesTest, InternalLoginPersistsTheSessionBeforeAdmittingIt) {
    auto* store = with_store();
    store->hold = true;
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(42, 5));
    EXPECT_EQ(dev_->term(), 0u) << "admitted before the session was durable";

    store->gate.complete(true);
    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->client_token(), 42u);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->term, 5u);
    EXPECT_EQ(store->saved->client_token, 42u);
    EXPECT_EQ(store->saved->last_applied_raft_idx, 1);
}

// A session the group committed that can't be made durable here isn't admitted, and the partition faults: deciding
// later logins against the session the others moved past, it would admit a second login at that term, which every
// other replica ignores.
TEST_F(CraftRaftEntriesTest, InternalLoginPersistFailureFaultsThePartition) {
    auto* store = with_store();
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(42, 3));
    ASSERT_EQ(store->saved->last_applied_raft_idx, 1);

    store->fail_persist = true;
    commit(2, make_header(CraftEntryType::InternalLogin), make_internal_login_key(43, 5));
    EXPECT_EQ(dev_->term(), 3u) << "admitted although not durable";
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted);

    store->fail_persist = false;
    commit(3, make_header(CraftEntryType::InternalLogin), make_internal_login_key(44, 5));
    EXPECT_EQ(dev_->term(), 3u) << "a second login at the same term admitted";
    EXPECT_EQ(dev_->client_token(), 42u);
}

// A Sync's verdicts and watermark are durable before any block a verdict voids is freed.
TEST_F(CraftRaftEntriesTest, SyncMakesItsVerdictsDurableBeforeFreeing) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3});
    dev_->seed_lsns(3, {});
    std::optional< CraftDurableState > at_free;
    journal_->on_free = [&] { at_free = store->saved; };

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    EXPECT_EQ(journal_->free_data_calls, 1);
    ASSERT_TRUE(at_free.has_value()) << "freed before anything was durable";
    EXPECT_EQ(at_free->empty_lsns, (std::set< int64_t >{3}));
    EXPECT_EQ(at_free->sync_watermark, 5);
}

// If the verdicts can't be made durable nothing is freed: a restart replaying this Sync would free the same blocks
// again. The verdict itself holds.
TEST_F(CraftRaftEntriesTest, SyncLeaksVoidedBlocksIfItsVerdictsCantBeMadeDurable) {
    auto* store = with_store();
    store->fail_persist = true;
    journal_->slots = page_slots({0, 1, 2, 3});
    dev_->seed_lsns(3, {});

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_TRUE(dev_->is_empty_slot(3));
}

// The same for a catch-up fill an Empty verdict voided while it was being journalled.
TEST_F(CraftRaftEntriesTest, CatchUpLeaksAVoidedFillIfTheVerdictCantBeMadeDurable) {
    auto* store = with_store();
    store->fail_persist = true;
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {4});
    fetcher_.response = {page_slot(4)};
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 4) dev_->seed_empty({4});
    };

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    EXPECT_EQ(dev_->overlay_lsn_for(4), -1);
    EXPECT_EQ(journal_->free_data_calls, 0);
}

// Concurrent persist_state() calls share one writer: each returns once an image taken after its call is durable.
TEST_F(CraftRaftEntriesTest, ConcurrentPersistsShareOneWriter) {
    auto* store = with_store();
    store->hold = true;
    std::optional< status > first, second, third;
    auto run = [](CraftRaftEntriesTest* t, std::optional< status >& out) -> async_status {
        out = co_await t->persist();
        co_return ok();
    };
    homeblocks::detail::detach(run(this, first));  // the writer starts, held by the store
    homeblocks::detail::detach(run(this, second)); // waits for the next round
    homeblocks::detail::detach(run(this, third));  // joins that same round
    EXPECT_FALSE(first.has_value());
    EXPECT_EQ(store->persist_calls, 1);

    store->gate.complete(true);
    ASSERT_TRUE(first && second && third);
    EXPECT_TRUE(first->has_value() && second->has_value() && third->has_value());
    EXPECT_EQ(store->persist_calls, 2); // one round for `first`, one for `second` and `third`
}

// A failed write fails the callers it covered, not later ones.
TEST_F(CraftRaftEntriesTest, PersistFailureFailsItsCallers) {
    auto* store = with_store();
    store->fail_persist = true;
    EXPECT_FALSE(homeblocks::detail::sync_get(persist()).has_value());
    store->fail_persist = false;
    EXPECT_TRUE(homeblocks::detail::sync_get(persist()).has_value());
}

// ── durable commit frontier ──

// A checkpoint that flushed makes commit_lsn the durable frontier, and keeps the verdicts at or below it.
TEST_F(CraftRaftEntriesTest, FlushedCheckpointRecordsTheDurableCommit) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(10, {});

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/12, /*client_token=*/0, /*empty_slots=*/{11, 12}).has_value());
    EXPECT_EQ(trigger_.call_count, 1);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->durable_commit_lsn, 12);
    EXPECT_EQ(store->saved->empty_lsns, (std::set< int64_t >{11, 12}));
}

// stop() waits out a checkpoint trigger in flight: once its flush completes it still persists the frontier and frees
// blocks, which a destroy or a shutdown must not pull out from under it. None starts after stop().
TEST_F(CraftRaftEntriesTest, StopWaitsForTheCheckpointInFlight) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(10, {});
    trigger_.hold = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/12, /*client_token=*/0, /*empty_slots=*/{11, 12}).has_value());
    ASSERT_EQ(trigger_.call_count, 1);

    bool stopped = false;
    homeblocks::detail::detach([](CraftReplDev* dev, bool* stopped) -> async_status {
        (void)co_await dev->stop(/*keep_queued=*/true);
        *stopped = true;
        co_return ok();
    }(dev_.get(), &stopped));
    EXPECT_FALSE(stopped) << "the checkpoint is still in flight";
    trigger_.gate.complete(true);
    EXPECT_TRUE(stopped);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->durable_commit_lsn, 12) << "it finished before stop() returned";

    dev_->seed_lsns(20, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/20, /*client_token=*/0).has_value());
    EXPECT_EQ(trigger_.call_count, 1) << "none starts after stop()";
}

// A checkpoint request that coalesced with a flush already running proves nothing about the slots applied since that
// flush started: the frontier stays.
TEST_F(CraftRaftEntriesTest, CoalescedCheckpointDoesNotRecordTheDurableCommit) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    trigger_.flushed = false;
    dev_->seed_lsns(10, {});

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    EXPECT_EQ(trigger_.call_count, 1);
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, -1);
}

// A trigger that didn't checkpoint (coalesced, failed, or while HomeStore started) is tried again by HomeBlocks' sweep,
// so the frontier moves even if no more slots commit; once it has, the sweep leaves it. The retry is forced: the
// partitions retried in one sweep share the checkpoint HomeStore runs after the one in flight.
TEST_F(CraftRaftEntriesTest, ACheckpointThatDidNotHappenIsTriedAgain) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    trigger_.flushed = false;
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, -1);
    EXPECT_FALSE(trigger_.last_force) << "crossing the interval coalesces with a checkpoint in flight";

    trigger_.fail_next = true;
    dev_->expire_overdue();
    EXPECT_EQ(trigger_.call_count, 2);
    EXPECT_TRUE(trigger_.last_force);
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, -1);

    trigger_.flushed = true;
    dev_->expire_overdue();
    EXPECT_EQ(trigger_.call_count, 3);
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, 10);
    dev_->expire_overdue();
    EXPECT_EQ(trigger_.call_count, 3) << "tried again with nothing left to cover";
}

// The frontier never moves back, and a failed persist leaves it recorded in memory for the next one.
TEST_F(CraftRaftEntriesTest, DurableCommitNeverRegressesAndSurvivesAPersistFailure) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(5);
    dev_->seed_lsns(20, {});
    ASSERT_TRUE(do_apply(10, 0).has_value());
    EXPECT_EQ(store->saved->durable_commit_lsn, 10);

    store->fail_persist = true;
    ASSERT_TRUE(do_apply(20, 0).has_value());
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, 20);
    EXPECT_EQ(store->saved->durable_commit_lsn, 10);
}

// ── superseded blocks ──

// With a state store, a block an index write supersedes is freed only once a checkpoint covering the replacing slot is
// durable: until then a restart applies that slot again, which may supersede the block a second time. One that no
// journalled record names (its slot was reclaimed already: an overwrite of cold data) waits for nothing else.
TEST_F(CraftRaftEntriesTest, SupersededBlocksWaitForTheDurableFrontier) {
    with_store();
    journal_->slots = page_slots({0, 1}, /*zeros=*/true);
    dev_->seed_lsns(1, {});
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    trigger_.flushed = false; // a coalesced checkpoint: the blocks keep waiting
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(0, replace_on_write, replace_on_delete)).has_value());
    EXPECT_EQ(journal_->free_data_calls, 0);

    trigger_.flushed = true; // a flushed checkpoint at commit 1 covers both replacing slots
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, replace_on_write, replace_on_delete)).has_value());
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, 1);
    EXPECT_EQ(journal_->free_data_calls, 2);
}

// A superseded block no journalled record names (an overwrite of cold data) has nothing else to find it after a crash
// once the index is flushed past the slot that replaced it: it is saved with the image while held, and leaves the
// image, saved, before it is freed (an image still listing it, restored, would free it twice).
TEST_F(CraftRaftEntriesTest, ABlockNoRecordNamesIsSavedUntilItIsFreed) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1}, /*zeros=*/true);
    dev_->seed_lsns(1, {});
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    trigger_.flushed = false; // the index moves, the frontier doesn't
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(0, replace_on_write, replace_on_delete)).has_value());
    ASSERT_EQ(dev_->durable_state().held_blocks,
              (std::vector< CraftHeldBlock >{{.replacing = 0, .chunk = 0, .blk = 7}}));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->held_blocks.size(), 1u) << "saved while held";
    EXPECT_EQ(journal_->free_data_calls, 0);

    trigger_.flushed = true; // the frontier passes both replacing slots
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, replace_on_write, replace_on_delete)).has_value());
    EXPECT_EQ(journal_->free_data_calls, 2);
    EXPECT_TRUE(dev_->durable_state().held_blocks.empty());
    EXPECT_TRUE(store->saved->held_blocks.empty()) << "out of the saved image before the frees";
}

// The saved held blocks come back with the image after a crash, and go once the frontier passes their replacing slot,
// whatever the restored index says.
TEST_F(CraftRaftEntriesTest, ABlockHeldWithoutARecordComesBackAfterARestart) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 0;
    image.held_blocks = {CraftHeldBlock{.replacing = 1, .chunk = 0, .blk = 77}};
    restart(image, page_slots({0, 1}, /*zeros=*/true));
    EXPECT_EQ(dev_->held_block_count(), 1u);
    MapIndex index;
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, index.writes(), index.deletes())).has_value());
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{77}));
    EXPECT_TRUE(dev_->durable_state().held_blocks.empty());
    EXPECT_EQ(dev_->held_block_count(), 0u);
}

// A crash after the frontier was saved, before the release saved the image without the block: the restored block's
// bounds are already met, and the restart releases it, on a partition where nothing else may happen.
TEST_F(CraftRaftEntriesTest, ARestartReleasesARestoredBlockWhoseBoundsAreMet) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 1;
    image.held_blocks = {CraftHeldBlock{.replacing = 1, .chunk = 0, .blk = 77}};
    auto* store = restart(image, page_slots({0, 1}, /*zeros=*/true));
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{77}));
    EXPECT_EQ(dev_->held_block_count(), 0u);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_TRUE(store->saved->held_blocks.empty());
}

// A save of the image without a released block that fails puts the block back, held and listed; the next successful
// save releases it again, though neither the frontier nor the floor has moved since.
TEST_F(CraftRaftEntriesTest, AReleaseWhoseSaveFailedIsRetriedByTheNextSave) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1}, /*zeros=*/true);
    dev_->seed_lsns(1, {});
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    trigger_.flushed = false;
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(0, replace_on_write, replace_on_delete)).has_value());
    ASSERT_EQ(dev_->durable_state().held_blocks.size(), 1u);

    store->fail_if = [](CraftDurableState const& s) { return s.held_blocks.empty(); }; // the release's save fails
    trigger_.flushed = true;
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, replace_on_write, replace_on_delete)).has_value());
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_EQ(dev_->held_block_count(), 2u) << "put back";

    store->fail_if = nullptr;
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value()); // a checkpoint's save, say
    EXPECT_EQ(journal_->free_data_calls, 2);
    EXPECT_EQ(dev_->held_block_count(), 0u);
    EXPECT_TRUE(store->saved->held_blocks.empty());
}

// Without a store nothing is applied again after a restart, so superseded blocks are freed at once, as before S8.
TEST_F(CraftRaftEntriesTest, SupersededBlocksAreFreedAtOnceWithoutAStore) {
    journal_->slots = page_slots({0}, /*zeros=*/true);
    dev_->seed_lsns(0, {});
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(0, replace_on_write, replace_on_delete)).has_value());
    EXPECT_EQ(journal_->free_data_calls, 1);
}

// ── restart recovery ──

// A partition that never persisted anything comes back from its journal: a write at term 0 needs no login, so writes
// acked before the first persist are there to serve, their blocks kept.
TEST_F(CraftRaftEntriesTest, RestartWithoutAnImageComesBackFromItsJournal) {
    auto slots = page_slots({0, 1});
    slots[1].blkid = homestore::multi_blk_id{102, 1, 0};
    restart(std::nullopt, std::move(slots));
    EXPECT_FALSE(dev_->is_faulted());
    EXPECT_FALSE(dev_->is_recovering());
    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), -1);
    EXPECT_EQ(dev_->last_append_lsn(), 1);
    EXPECT_EQ(dev_->overlay_lsn_for(1), 1) << "slot 1 isn't served";
    EXPECT_EQ(journal_->commits, (std::vector< std::pair< homestore::blk_num_t, bool > >{{102, true}}))
        << "its blocks aren't kept";
}

// The session comes back from the image; commit_lsn restarts at the durable frontier; last_append_lsn is the larger of
// the journal tail and the Sync watermark; a slot above the frontier the journal doesn't hold (and isn't Empty) is
// missing, and the ones it holds are readable again.
TEST_F(CraftRaftEntriesTest, RestartRestoresTheSessionAndTheJournalRange) {
    restart(sample_state(), page_slots({0, 1, 2, 3, 7}, /*zeros=*/true)); // a zero slot's overlay entry needs no blkid
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_FALSE(dev_->is_recovering());

    EXPECT_EQ(dev_->term(), 3u);
    EXPECT_EQ(dev_->client_token(), 77u);
    EXPECT_EQ(dev_->commit_lsn(), 1);
    EXPECT_EQ(dev_->last_append_lsn(), 7);
    EXPECT_TRUE(dev_->is_empty_slot(4));
    EXPECT_EQ(dev_->missing_count(), 2u);
    EXPECT_TRUE(dev_->is_missing(5));
    EXPECT_TRUE(dev_->is_missing(6));
    EXPECT_EQ(dev_->overlay_lsn_for(2), 2);
    EXPECT_EQ(dev_->overlay_lsn_for(7), 7);
    EXPECT_EQ(dev_->overlay_lsn_for(1), -1) << "at the frontier: in the index, not the overlay";
    EXPECT_EQ(dev_->durable_state(), sample_state());

    auto const status = dev_->status_of(dev_->metrics_sample());
    EXPECT_EQ(status.session.term, 3u);
    EXPECT_EQ(status.session.client_token, 77u);
    EXPECT_EQ(status.data.commit_lsn, 1);
    EXPECT_EQ(status.data.last_append_lsn, 7);
    EXPECT_EQ(status.data.durable_commit_lsn, 1);
    EXPECT_EQ(status.data.sync_watermark, 6);
    EXPECT_EQ(status.data.missing_slots, 2);
    ASSERT_TRUE(keep_alive_with(*dev_, /*all_committed_lsn=*/0));
    EXPECT_EQ(dev_->status_of(dev_->metrics_sample()).data.all_committed_lsn, 0);
}

// A restart commits the blocks of every live slot again, as the allocator's record of them may not have been persisted:
// the slots above the durable frontier the journal holds, not the zero ones, the Empty ones or those at the frontier.
TEST_F(CraftRaftEntriesTest, RestartCommitsTheBlocksOfLiveSlotsAgain) {
    auto slots = page_slots({0, 1, 2, 3, 4, 7});
    for (auto& [lsn, slot] : slots)
        slot.blkid = homestore::multi_blk_id{static_cast< homestore::blk_num_t >(100 + lsn), 1, 0};
    slots[3] = page_slot(3, /*zeros=*/true);
    restart(sample_state(), std::move(slots)); // frontier 1, 4 Empty, 5 and 6 missing
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(journal_->commits, (std::vector< std::pair< homestore::blk_num_t, bool > >{{102, true}, {107, true}}));
}

// Blocks a restart can't commit again could be handed out while a slot still references them: the partition faults.
TEST_F(CraftRaftEntriesTest, RestartFaultsWhenItCantCommitALiveSlotsBlocks) {
    auto* store = with_store();
    store->saved = sample_state();
    journal_->slots = page_slots({0, 1, 2});
    journal_->slots[2].blkid = homestore::multi_blk_id{102, 1, 0};
    journal_->fail_commit = true;
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
    auto const status = dev_->status_of(dev_->metrics_sample()).session;
    EXPECT_TRUE(status.faulted);
    EXPECT_TRUE(status.recovering) << "a failed recovery never ends";
}

// The verdicts at or below the durable frontier survive a restart too: a late write to a voided slot is still refused,
// not acked as already written.
TEST_F(CraftRaftEntriesTest, RestartKeepsTheVerdictsAtOrBelowTheFrontier) {
    auto image = sample_state(); // frontier 1
    image.empty_lsns = {0, 4};
    restart(image, page_slots({1, 2, 3}));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_TRUE(dev_->is_empty_slot(0));
    auto const w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 3, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/0,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{}));
    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));
}

// A snapshot install drops the journal logically: its records stay, their blocks freed. Recovery treats a voided one as
// missing rather than live, so the freed blocks aren't taken back; one not voided is live.
TEST_F(CraftRaftEntriesTest, ARestartVoidsTheJournalRecordsAnInstallDropped) {
    auto image = sample_state(); // frontier 1, session 3
    image.install_voided = {2};
    restart(image, page_slots({2, 3}));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_TRUE(dev_->is_missing(2)) << "dropped by the install: fetched again, not trusted";
    EXPECT_FALSE(dev_->is_missing(3)) << "not voided";
}

// A restart in the middle of an install comes back behind the whole barrier: the entries the image holds stay queued,
// because applying one would change the partly replaced index or journal.
TEST_F(CraftRaftEntriesTest, ARestartDuringAnInstallAppliesNoQueuedEntry) {
    auto image = sample_state(); // frontier 1, last applied raft index 9
    image.read_gate = CraftReplDev::k_install_in_progress;
    image.pending = {CraftPendingEntry{
        .raft_idx = 10, .type = CraftEntryType::SyncRSCommitLSN, .rs_commit_lsn = 3, .client_token = 77, .term = 3}};
    restart(image, page_slots({2, 3}));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_TRUE(dev_->snapshot_installing());
    EXPECT_EQ(dev_->commit_lsn(), 1) << "the queued Sync didn't apply";

    (void)homeblocks::detail::sync_get(dev_->stop_apply()); // empties the queue for the teardown's invariant check
}

// P is saved with the barrier: a restart before the receive record is saved trims the tail to the durable commit, and
// a transfer restarted then still gets the P the barrier went up with.
TEST_F(CraftRaftEntriesTest, ARestartedInstallKeepsThePItsBarrierWentUpWith) {
    auto image = sample_state(); // frontier 1
    image.read_gate = CraftReplDev::k_install_in_progress;
    image.install_p = 5;
    restart(image, page_slots({0, 1}));
    ASSERT_TRUE(dev_->snapshot_installing());
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_EQ(*p, 5);
    (void)homeblocks::detail::sync_get(dev_->stop_apply());
}

// A later install doesn't lower a gate an earlier one left unreached: that one's fuzzy regions may hold data up to it.
TEST_F(CraftRaftEntriesTest, ALaterInstallKeepsAnUnreachedReadGate) {
    {
        auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
        ASSERT_TRUE(p) << p.error().message();
        craft_snapshot::snapshot_meta meta{
            .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
        ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/10, *p, /*control_only=*/false));
        ASSERT_EQ(dev_->read_gate(), 10);
    }
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{.raft_idx = 200, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    EXPECT_EQ(dev_->read_gate(), 10);
    EXPECT_EQ(dev_->snapshot_last_append_lsn(), 10) << "a snapshot served from here bounds its receiver by the gate";
}

// An install keeps this member's committed owner pins, less one a ReleaseOwner applied behind the barrier released; an
// appended RetainOwner at or below L is the snapshot's and goes, one past it stays. The member reports itself
// receiving while installing, then until its commit reaches the read gate the install left.
TEST_F(CraftRaftEntriesTest, AnInstallKeepsTheMembersOwnerPins) {
    auto* store = with_store();
    auto const id = [](char c) {
        return boost::uuids::string_generator()(std::string(1, c) + "0010203-0405-0607-0809-0a0b0c0d0e0f");
    };
    auto const a = id('a'), b = id('b'), d = id('d'), f = id('f');
    dev_->commit_owner_pin(a, 3, 12);
    dev_->commit_owner_pin(d, 2, 40);
    dev_->pin_owner(b, 5, 90);  // appended at or below L
    dev_->pin_owner(f, 6, 160); // appended past it
    EXPECT_FALSE(dev_->snapshot_receiving());
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_TRUE(dev_->snapshot_receiving()) << "installing";
    dev_->release_owner(d, 40, 105); // behind the barrier: applied at once
    EXPECT_FALSE(dev_->owner_pin(d));
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/10, *p, /*control_only=*/false));
    auto pins = dev_->owner_pins();
    std::sort(pins.begin(), pins.end(), [](auto const& x, auto const& y) { return x.entry < y.entry; });
    ASSERT_EQ(pins.size(), 2u);
    EXPECT_EQ(pins[0], (CraftOwnerPin{.owner = a, .w = 3, .entry = 12})) << "this member's own, kept";
    EXPECT_EQ(pins[1], (CraftOwnerPin{.owner = f, .w = 6, .entry = 160})) << "appended past L, kept";
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->owner_pins, (std::vector< CraftOwnerPin >{{.owner = a, .w = 3, .entry = 12}}));
    ASSERT_EQ(dev_->read_gate(), 10);
    EXPECT_EQ(dev_->snapshot_receiving(), dev_->commit_lsn() < 10) << "receiving until the commit reaches the gate";
}

// The log replay after a restart starts at HomeStore's checkpoint, which may be below owner entries the saved pins
// reflect: replayed in order, they end where they did, and a RetainOwner replayed below the pin changes nothing.
TEST_F(CraftRaftEntriesTest, AReplayedOwnerEntryChangesNothing) {
    auto* store = with_store();
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const h = make_header(CraftEntryType::RetainOwner);
    commit(60, h, serialize_retain_owner(a, 7));
    ASSERT_TRUE(store->saved) << "saved at its commit: no apply writes the image for it";
    EXPECT_EQ(store->saved->owner_pins, (std::vector< CraftOwnerPin >{{.owner = a, .w = 7, .entry = 60}}));
    commit(61, h, serialize_retain_owner(a, 8)); // a later RetainOwner: the pin is now its
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 8, .entry = 61}));
    commit(63, make_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, 61));
    ASSERT_FALSE(dev_->owner_pin(a));
    EXPECT_TRUE(store->saved->owner_pins.empty()) << "the release is saved too";
    dev_->pin_owner(a, 8, 61); // the replay's pre-commit and commits
    commit(61, h, serialize_retain_owner(a, 8));
    commit(63, make_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, 61));
    EXPECT_FALSE(dev_->owner_pin(a)) << "replayed in order: released again";
    commit(64, h, serialize_retain_owner(a, 9));
    dev_->pin_owner(a, 8, 61);
    commit(61, h, serialize_retain_owner(a, 8));
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 9, .entry = 64})) << "below the pin: no change";
    commit(63, make_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, 61));
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 9, .entry = 64})) << "nor its release";
}

// The barrier names its snapshot durably: saved with it, saved again before a barrier already up returns for another
// snapshot (the receiver saves that one's record after), kept after the completion. A restart completes a receive
// record only for the snapshot the barrier names.
TEST_F(CraftRaftEntriesTest, TheBarrierNamesItsSnapshotDurably) {
    auto* store = with_store();
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_EQ(dev_->install_raft_idx(), 100);
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->install_raft_idx, 100);
    auto const same = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(same) << same.error().message();
    auto const newer = dev_->begin_snapshot_install(std::chrono::seconds{1}, 150);
    ASSERT_TRUE(newer) << newer.error().message();
    EXPECT_EQ(*newer, *p) << "the barrier already up keeps its P";
    EXPECT_EQ(store->saved->install_raft_idx, 150) << "saved before the receiver saves the newer record";
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    store->fail_persist = true;
    EXPECT_FALSE(dev_->begin_snapshot_install(std::chrono::seconds{1}, 175)) << "not named durably: refused";
    store->fail_persist = false;
    craft_snapshot::snapshot_meta meta{.raft_idx = 175, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    ASSERT_TRUE(dev_->begin_snapshot_install(std::chrono::seconds{1}, 175));
    EXPECT_EQ(store->saved->install_raft_idx, 175) << "the retry saves the name";
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    EXPECT_FALSE(dev_->snapshot_installing());
    EXPECT_EQ(store->saved->install_raft_idx, 175) << "kept after the completion";
}

// A completion whose save failed, retried, doesn't lower the gate an earlier install left: the retry finds it in
// force, though the failed attempt took the floor out of memory.
TEST_F(CraftRaftEntriesTest, ARetriedCompletionKeepsAnUnreachedReadGate) {
    auto* store = with_store();
    {
        auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
        ASSERT_TRUE(p) << p.error().message();
        craft_snapshot::snapshot_meta meta{
            .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
        ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/10, *p, /*control_only=*/false));
        ASSERT_EQ(dev_->read_gate(), 10);
    }
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{.raft_idx = 200, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    store->fail_persist = true;
    EXPECT_FALSE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    store->fail_persist = false;
    // The barrier's image stays, so a later save under the partly replaced index (a replacement transfer's region
    // checkpoint) writes the barrier, not a finite gate: the sentinel, P, and the attempt's gate as the floor. The
    // next barrier attempt saves it again before anything is replaced.
    EXPECT_TRUE(dev_->snapshot_installing());
    EXPECT_EQ(dev_->durable_state().read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_EQ(dev_->durable_state().install_p, *p);
    EXPECT_EQ(dev_->durable_state().install_gate_floor, 10);
    auto const again = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(again) << again.error().message();
    EXPECT_EQ(*again, *p);
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_EQ(store->saved->install_gate_floor, 10);
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    EXPECT_EQ(dev_->read_gate(), 10);
    EXPECT_EQ(store->saved->read_gate, 10);
}

// An entry committed behind an install barrier is held undecided, and decided once the install completes, on the
// snapshot's control state: a logout of the snapshot's newer session ends it, where the replaced state (no session)
// would have rejected it and left that client active.
TEST_F(CraftRaftEntriesTest, ALogoutCommittedDuringAnInstallIsDecidedOnTheSnapshotsSession) {
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    auto const ctx = make_test_proposal_ctx();
    auto hdr = make_header(CraftEntryType::InternalLogout);
    auto key = make_internal_logout_key(42, /*term=*/9);
    dev_->raft_listener().on_commit(110, as_blob(hdr), as_blob(key), {}, ctx);
    EXPECT_FALSE(take_test_proposal_outcome(ctx).has_value()) << "held, undecided";
    EXPECT_EQ(dev_->logged_out_term(), 0u);

    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100,
        .tuple = craft_snapshot::control_tuple{
            .session_term = 9, .client_token = 42, .data_watermark = -1, .logins = {{9, -1}}}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev_->term(), 9u);
    EXPECT_EQ(dev_->logged_out_term(), 9u) << "decided on the snapshot's session";
    EXPECT_TRUE(dev_->logged_out());
    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value()) << "applied once the install completed";
    EXPECT_TRUE(outcome->has_value());
}

// A commit held behind the barrier goes in every image taken meanwhile, undecided: a checkpoint covering its RAFT
// index makes HomeStore's replay skip it, so the image is its only copy. Decided, it leaves the held list in the same
// step, and the next image has its effect instead.
TEST_F(CraftRaftEntriesTest, ACommitHeldBehindTheBarrierGoesInTheImage) {
    auto* store = with_store();
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    commit(110, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(42, /*term=*/9));
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()));
    ASSERT_TRUE(store->saved);
    ASSERT_EQ(store->saved->pending.size(), 1u);
    EXPECT_EQ(
        store->saved->pending[0],
        (CraftPendingEntry{
            .raft_idx = 110, .type = CraftEntryType::InternalLogout, .client_token = 42, .term = 9, .held = true}));
    EXPECT_EQ(store->saved->logged_out_term, 0u) << "undecided";

    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100,
        .tuple = craft_snapshot::control_tuple{
            .session_term = 9, .client_token = 42, .data_watermark = -1, .logins = {{9, -1}}}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()));
    EXPECT_EQ(store->saved->logged_out_term, 9u);
    EXPECT_TRUE(
        std::none_of(store->saved->pending.begin(), store->saved->pending.end(), [](auto const& e) { return e.held; }));
}

// A restart behind the barrier holds the image's held commits again, and decides them when the install completes; the
// log replay delivering one again doesn't hold it twice.
TEST_F(CraftRaftEntriesTest, AHeldCommitIsHeldAgainBehindARestoredBarrier) {
    auto image = sample_state(); // last applied raft index 9, session term 3
    image.read_gate = CraftReplDev::k_install_in_progress;
    image.install_p = 1;
    image.pending = {CraftPendingEntry{
        .raft_idx = 110, .type = CraftEntryType::InternalLogout, .client_token = 42, .term = 9, .held = true}};
    restart(image, page_slots({0, 1}));
    ASSERT_FALSE(dev_->is_faulted());
    ASSERT_TRUE(dev_->snapshot_installing());
    EXPECT_EQ(dev_->logged_out_term(), 0u) << "held";
    commit(110, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(42, /*term=*/9)); // the replay

    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100,
        .tuple = craft_snapshot::control_tuple{
            .session_term = 9, .client_token = 42, .data_watermark = -1, .logins = {{9, -1}}}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    EXPECT_EQ(dev_->logged_out_term(), 9u) << "decided on the snapshot's session";
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{});
}

// An image taken after the install completed but before its held commits were decided restores no barrier: the
// restart decides them at once, on the restored (installed) state.
TEST_F(CraftRaftEntriesTest, AHeldCommitIsDecidedAtARestartWithoutABarrier) {
    auto image = sample_state();
    image.term = 9;
    image.client_token = 42;
    image.logins = {{9, 6}};
    image.pending = {CraftPendingEntry{
        .raft_idx = 110, .type = CraftEntryType::InternalLogout, .client_token = 42, .term = 9, .held = true}};
    auto* store = restart(image, page_slots({0, 1}));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_FALSE(dev_->snapshot_installing());
    EXPECT_EQ(dev_->logged_out_term(), 9u);
    EXPECT_TRUE(dev_->logged_out());
    commit(110, make_header(CraftEntryType::InternalLogout), make_internal_logout_key(42, /*term=*/9)); // the replay
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()));
    EXPECT_TRUE(store->saved->pending.empty());
    EXPECT_EQ(store->saved->logged_out_term, 9u);
}

// A logout behind an install barrier is refused as OFFLINE, as a login is: the replica's session is the one from
// before the install, and STALE_TERM from it would read as "already logged out".
TEST_F(CraftRaftEntriesTest, ALogoutIsRefusedBehindAnInstallBarrier) {
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    auto const r = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{1, -1, -1}));
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), make_error_condition(volume_error::OFFLINE));
    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
}

// A donor's object read is admitted as an op is: the barrier's drain waits for one in progress, and none is admitted
// behind the barrier.
TEST_F(CraftRaftEntriesTest, ADonorReadHoldsTheBarriersDrainAndIsRefusedBehindIt) {
    {
        auto const read = dev_->admit_snapshot_read();
        ASSERT_TRUE(read);
        EXPECT_FALSE(dev_->begin_snapshot_install(std::chrono::milliseconds{50}, 100))
            << "the drain waits for the read";
        EXPECT_FALSE(dev_->snapshot_installing()) << "lowered on the timeout";
    }
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_FALSE(dev_->admit_snapshot_read());
    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    EXPECT_TRUE(dev_->admit_snapshot_read());
}

// The install barrier checkpoints as it goes up, a control-only install's too: this member's own commits up to its
// commit_lsn may be newer than the last checkpoint, and the install frees blocks and drops the journal prefix that
// would replay them.
TEST_F(CraftRaftEntriesTest, AnInstallCheckpointsAsItsBarrierGoesUp) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_EQ(trigger_.call_count, 1);
    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(trigger_.call_count, 1);
    EXPECT_TRUE(trigger_.last_force);
}

// The barrier persists, before anything is freed, the durable commit at commit_lsn and every journal record above it
// as voided: a restart in the middle of the install neither replays a record whose blocks it freed nor reads one as
// live. A write that lands on a voided dLSN after the install takes it out, durably before its ack.
TEST_F(CraftRaftEntriesTest, AnInstallVoidsTheTailBeforeItFreesAndAWriteUnvoidsItsSlot) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);

    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_EQ(store->saved->durable_commit_lsn, 3);
    EXPECT_EQ(store->saved->install_voided, (std::set< int64_t >{4, 5}));

    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(store->saved->install_voided, (std::set< int64_t >{4, 5})) << "above the commit: still voided";
    EXPECT_FALSE(dev_->is_missing(4)) << "above S: not certified, so not fetched";
    EXPECT_EQ(dev_->last_append_lsn(), 3);
    EXPECT_EQ(dev_->read_gate(), 5) << "P stays the gate";

    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/4,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{})); // all_zeros
    ASSERT_TRUE(w.has_value()) << w.error().message();
    EXPECT_EQ(store->saved->install_voided, (std::set< int64_t >{5})) << "the write's record is live";
}

// A write that replaced an install-voided record isn't acked until an image saying so is durable, and neither is a
// duplicate of it: a restart in between would void the acked record again.
TEST_F(CraftRaftEntriesTest, AWriteOverAVoidedSlotAcksOnlyOnceThatIsDurable) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));

    auto const write4 = [this] {
        return homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/4,
                        /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{}));
    };
    store->fail_persist = true;
    EXPECT_FALSE(write4().has_value()) << "landed, but the image saying so isn't durable";
    EXPECT_FALSE(write4().has_value()) << "a duplicate waits for the same save";
    store->fail_persist = false;
    auto const dup = write4();
    ASSERT_TRUE(dup.has_value()) << dup.error().message();
    EXPECT_EQ(store->saved->install_voided, (std::set< int64_t >{5}));
}

// A barrier whose save failed isn't taken as up by the next attempt: it saves it before anything is replaced or freed.
TEST_F(CraftRaftEntriesTest, ABarrierWhoseSaveFailedIsSavedOnTheNextAttempt) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    store->fail_persist = true;
    EXPECT_FALSE(dev_->begin_snapshot_install(std::chrono::seconds{1}, 100));
    store->fail_persist = false;
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_EQ(store->saved->install_voided, (std::set< int64_t >{4, 5}));
}

// A replica created for an install has nothing to checkpoint or void: its barrier goes up in memory, before the
// replica is published, and the install's begin saves it.
TEST_F(CraftRaftEntriesTest, ANewReplicasBarrierIsSavedWhenItsInstallBegins) {
    auto* store = with_store();
    dev_->hold_new_replica_for_install();
    EXPECT_TRUE(dev_->snapshot_installing());
    EXPECT_FALSE(store->saved) << "in memory only";
    dev_->hold_new_replica_for_install(); // a second hold changes nothing
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_TRUE(store->saved->install_voided.empty());
}

// Held at a restart, a new replica may have applies running that recover() started: the install's begin waits them out
// before it saves the barrier, which stays up meanwhile.
TEST_F(CraftRaftEntriesTest, ANewReplicasBarrierIsSavedOnlyOnceWhatRanBeforeItEnds) {
    auto* store = with_store();
    dev_->hold_new_replica_for_install();
    dev_->add_active_ops_for_test(1);
    EXPECT_FALSE(dev_->begin_snapshot_install(std::chrono::milliseconds{50}, 100));
    EXPECT_TRUE(dev_->snapshot_installing());
    EXPECT_FALSE(store->saved);
    dev_->add_active_ops_for_test(-1);
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
    EXPECT_EQ(store->saved->install_p, *p);
}

// A full install marks missing only up to S: catch-up fills a slot only below a committed Sync's watermark, where no
// login can drop it. (S, W_hi] waits for the Sync or login that certifies it, and reads stay refused until then.
TEST_F(CraftRaftEntriesTest, AFullInstallFetchesNothingAboveS) {
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/5, *p, /*control_only=*/false);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_FALSE(dev_->is_missing(4));
    EXPECT_FALSE(dev_->is_missing(5));
    EXPECT_EQ(dev_->read_gate(), 5);
}

// A Sync above L, committed behind the barrier, made its commit-time effects on the state the install replaces: the
// completion makes them again on the snapshot's, so its verdict stays Empty and the slots it spans stay missing.
TEST_F(CraftRaftEntriesTest, AnInstallKeepsTheCommitTimeEffectsOfASyncAboveIt) {
    // Committed before the barrier, queued behind a paused apply: one committed behind the barrier is held undecided
    // (ALogoutCommittedDuringAnInstallIsDecidedOnTheSnapshotsSession).
    dev_->pause_apply();
    commit(110, make_header(CraftEntryType::SyncRSCommitLSN),
           make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/8, /*client_token=*/0, /*empty_slots=*/{7}));
    ASSERT_TRUE(dev_->is_empty_slot(7)) << "installed at commit, queued";
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/5, *p, /*control_only=*/false);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_TRUE(dev_->is_empty_slot(7)) << "the queued Sync's verdict was dropped";
    EXPECT_EQ(dev_->last_append_lsn(), 8);
    for (int64_t l : {4, 5, 6, 8})
        EXPECT_TRUE(dev_->is_missing(l)) << "slot " << l;
    EXPECT_FALSE(dev_->is_missing(7));
    EXPECT_TRUE(dev_->durable_state().empty_lsns.contains(7));
}

// The same for a Sync that has applied, so is no longer queued: this member's own verdicts and Sync watermark are kept
// through the install, because committed verdicts are final on every member. Dropped, a late write to the voided slot
// would be taken, and catch-up would lose the range the Sync certified.
TEST_F(CraftRaftEntriesTest, AnInstallKeepsTheVerdictsAndWatermarkOfASyncThatApplied) {
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 8});
    dev_->seed_lsns(8, {});
    dev_->seed_commit_lsn(3);
    commit(110, make_header(CraftEntryType::SyncRSCommitLSN),
           make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/8, /*client_token=*/0, /*empty_slots=*/{7}));
    ASSERT_TRUE(dev_->is_empty_slot(7));
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 3, .sync_watermark = 3}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/5, *p, /*control_only=*/false);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_TRUE(dev_->is_empty_slot(7)) << "the applied Sync's verdict was dropped";
    EXPECT_EQ(dev_->last_append_lsn(), 8);
    for (int64_t l : {4, 5, 6, 8})
        EXPECT_TRUE(dev_->is_missing(l)) << "slot " << l;
    EXPECT_FALSE(dev_->is_missing(7));
    EXPECT_TRUE(dev_->durable_state().empty_lsns.contains(7));
    EXPECT_EQ(dev_->sync_marks_for_test(), (std::vector< std::pair< int64_t, int64_t > >{{8, 110}}))
        << "still in the log: kept for the log compaction";
    auto const w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1}, /*dlsn=*/7,
                    /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{}));
    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));
}

// A queued entry the snapshot covers still frees the slots it chose at commit (a Sync's voided ones here): truncate()
// skips them, as they are Empty, so the install frees them once the image no longer holds the entry.
TEST_F(CraftRaftEntriesTest, AnInstallFreesTheSlotsOfTheEntriesItCovers) {
    with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5});
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    dev_->pause_apply(); // queued, decided before the barrier
    commit(10, make_header(CraftEntryType::SyncRSCommitLSN),
           make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{5}));
    ASSERT_TRUE(dev_->is_empty_slot(5)) << "installed at commit, queued";
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    auto const before = journal_->free_data_calls;

    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(journal_->free_data_calls, before + 2) << "slot 4 by the truncation, slot 5 as the covered Sync's";
}

// A completion whose save failed is retried with the queue already without the covered entries: the slots they free
// are still freed, once the retry's save is durable.
TEST_F(CraftRaftEntriesTest, ARetriedCompletionStillFreesTheSlotsOfTheEntriesItCovered) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5});
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    dev_->pause_apply(); // queued, decided before the barrier
    commit(10, make_header(CraftEntryType::SyncRSCommitLSN),
           make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{5}));
    ASSERT_TRUE(dev_->is_empty_slot(5));
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();

    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    store->fail_persist = true;
    EXPECT_FALSE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    auto const after_failed = journal_->free_data_calls;
    store->fail_persist = false;
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_GT(journal_->free_data_calls, after_failed) << "slot 5, the covered Sync's, freed by the retry";
}

// A full install whose save failed leaves the snapshot's W in memory. Its retry truncates and reclaims to this
// member's own commit, as the barrier saved it, not to W.
TEST_F(CraftRaftEntriesTest, ARetriedFullCompletionReclaimsToTheCommitTheBarrierSaved) {
    auto* store = with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5});
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 3);

    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 8, .sync_watermark = 8}};
    store->fail_persist = true;
    EXPECT_FALSE(dev_->complete_snapshot_install(meta, /*w_hi=*/8, *p, /*control_only=*/false));
    store->fail_persist = false;
    EXPECT_EQ(dev_->commit_lsn(), 8) << "the failed attempt's W, in memory";
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, 3) << "the barrier's image";
    EXPECT_EQ(journal_->reclaimed, -1) << "nothing reclaimed before the save";

    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/8, *p, /*control_only=*/false);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(journal_->reclaimed, 3) << "this member's own commit, not W";
    EXPECT_EQ(dev_->commit_lsn(), 8);
    EXPECT_EQ(store->saved->durable_commit_lsn, 8);
}

// Behind the barrier, a shutdown's checkpoint doesn't save the W a failed completion left in memory as the frontier:
// the restart comes back behind the barrier with this member's own commit, which the retried install truncates to.
TEST_F(CraftRaftEntriesTest, AShutdownBehindTheBarrierKeepsTheFrontierItSaved) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5});
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 8, .sync_watermark = 8}};
    store->fail_persist = true;
    EXPECT_FALSE(dev_->complete_snapshot_install(meta, /*w_hi=*/8, *p, /*control_only=*/false));
    store->fail_persist = false;

    homeblocks::detail::sync_get([](CraftReplDev* dev) -> async_status {
        (void)co_await dev->stop(/*keep_queued=*/true);
        co_return ok();
    }(dev_.get()));
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->durable_commit_lsn, 3);
    EXPECT_EQ(store->saved->read_gate, CraftReplDev::k_install_in_progress);
}

// The Sync watermark can be above the journal tail: the slots up to it were never received here.
TEST_F(CraftRaftEntriesTest, RestartRaisesLastAppendToTheSyncWatermark) {
    restart(sample_state(), page_slots({0, 1, 2}));
    EXPECT_EQ(dev_->last_append_lsn(), 6);
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(dev_->is_missing(4)); // Empty
    EXPECT_TRUE(dev_->is_missing(5));
    EXPECT_TRUE(dev_->is_missing(6));
}

// The log replay after a restart delivers some entries the image already counts as applied: they are skipped.
TEST_F(CraftRaftEntriesTest, RestartSkipsEntriesAppliedBeforeIt) {
    restart(sample_state(), page_slots({0, 1, 2, 3}));
    commit(9, make_header(CraftEntryType::InternalLogin), make_internal_login_key(100, 8, /*rs_commit_lsn=*/6));
    EXPECT_EQ(dev_->term(), 3u) << "applied again";
    commit(10, make_header(CraftEntryType::InternalLogin), make_internal_login_key(100, 8, /*rs_commit_lsn=*/6));
    EXPECT_EQ(dev_->term(), 8u);
}

// commit_lsn comes back from the durable commit frontier, but a checkpoint flushes the index whenever it runs: after a
// restart the index may hold any slot the journal held. A read below them is stale, as below commit_lsn: the index may
// answer it with a newer slot's block.
TEST_F(CraftRaftEntriesTest, RestartRefusesReadsBelowWhatTheIndexMayHold) {
    restart(sample_state(), page_slots({0, 1, 2, 3})); // durable commit frontier 1, journal tail 3
    ASSERT_EQ(dev_->commit_lsn(), 1);
    auto read_at = [this](int64_t read_lsn) {
        std::vector< uint8_t > buf(k_page_size);
        sisl::sg_list dest;
        dest.size = buf.size();
        dest.iovs.push_back(iovec{buf.data(), buf.size()});
        return homeblocks::detail::sync_get(dev_->read_with(read_lsn, /*addr=*/100 * k_page_size, k_page_size,
                                                            std::move(dest), [](lba_t, lba_t, auto&) { return ok(); }));
    };
    auto const stale = read_at(2);
    ASSERT_FALSE(stale.has_value());
    EXPECT_EQ(stale.error(), make_error_condition(volume_error::HORIZON_STALE));
    EXPECT_TRUE(read_at(3).has_value());
}

// A login's truncate ends that window at its watermark: the slots journalled again above it are new, not ones the index
// may hold. Left at the old tail, the window would keep them from freeing the blocks they replace, and keep refusing
// reads below the old tail.
TEST_F(CraftRaftEntriesTest, TruncateEndsTheReplayWindowAtItsLsn) {
    auto image = sample_state(); // durable commit frontier 1
    image.sync_watermark = 3;    // the login's watermark below
    image.empty_lsns.clear();
    restart(image, page_slots({0, 1, 2, 3, 4, 5, 6})); // journal tail 6
    auto read_at = [this](int64_t read_lsn) {
        std::vector< uint8_t > buf(k_page_size);
        sisl::sg_list dest;
        dest.size = buf.size();
        dest.iovs.push_back(iovec{buf.data(), buf.size()});
        return homeblocks::detail::sync_get(dev_->read_with(read_lsn, /*addr=*/100 * k_page_size, k_page_size,
                                                            std::move(dest), [](lba_t, lba_t, auto&) { return ok(); }));
    };
    auto const stale = read_at(3);
    ASSERT_FALSE(stale.has_value());
    ASSERT_EQ(stale.error(), make_error_condition(volume_error::HORIZON_STALE));

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->truncate(3)).has_value());
    auto const r = read_at(3);
    EXPECT_TRUE(r.has_value()) << r.error().message();
}

// An image that can't be read, or a journal tail that can't be read, faults the partition: restarting it empty would
// forget its session and verdicts.
TEST_F(CraftRaftEntriesTest, RestartFaultsOnAnUnreadableImage) {
    auto* store = with_store();
    store->saved = sample_state();
    store->fail_load = true;
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted) << "the record says so, for the next restart";
}

// A faulted partition persists nothing more: its record keeps the last image, marked faulted, and a checkpoint's save
// succeeds without writing. Persisting what the partition holds now could make a later restart look healthy.
TEST_F(CraftRaftEntriesTest, AFaultedPartitionPersistsNothingMore) {
    auto* store = with_store();
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()).has_value());
    auto const saved = store->saved;
    auto const calls = store->persist_calls;
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    ASSERT_FALSE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    ASSERT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted);

    EXPECT_FALSE(homeblocks::detail::sync_get(persist()).has_value());
    EXPECT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    EXPECT_EQ(store->persist_calls, calls);
    EXPECT_EQ(store->saved, saved);
}

// A partition that faults while a checkpoint saves it (here, while the round ahead of the save's is being written): the
// save succeeds, its record marked faulted, rather than failing the checkpoint, which stops the process.
TEST_F(CraftRaftEntriesTest, AFaultDuringACheckpointSaveFailsNoCheckpoint) {
    auto* store = with_store();
    store->hold = true;
    std::optional< status > held, saved;
    homeblocks::detail::detach([](CraftRaftEntriesTest* t, std::optional< status >& out) -> async_status {
        out = co_await t->persist();
        co_return ok();
    }(this, held)); // the writer starts, held by the store
    homeblocks::detail::detach([](CraftReplDev* dev, std::optional< status >& out) -> async_status {
        out = co_await dev->save_state();
        co_return ok();
    }(dev_.get(), saved)); // the checkpoint's save, in the next round
    fault();
    store->gate.complete(true);
    ASSERT_TRUE(held && saved);
    EXPECT_FALSE(held->has_value()) << "written after the fault: refused";
    EXPECT_TRUE(saved->has_value());
    EXPECT_TRUE(store->faulted);
}

// Same, but the save's own write wins the race with the fault's mark: the save still completes only once the mark is
// durable, which it makes sure of itself (the real store's mark waits for the write in flight, under the same lock).
TEST_F(CraftRaftEntriesTest, ACheckpointSaveWhoseWriteWonTheRaceWaitsForTheFaultsMark) {
    auto* store = with_store();
    store->hold = true;
    store->write_through_fault = true;
    std::optional< status > saved;
    homeblocks::detail::detach([](CraftReplDev* dev, std::optional< status >& out) -> async_status {
        out = co_await dev->save_state();
        co_return ok();
    }(dev_.get(), saved));
    fault();
    ASSERT_EQ(store->mark_calls, 1);
    store->gate.complete(true);
    ASSERT_TRUE(saved);
    EXPECT_TRUE(saved->has_value());
    EXPECT_EQ(store->mark_calls, 2) << "completed without making sure of the mark";
}

// A record marked faulted faults the next restart at once.
TEST_F(CraftRaftEntriesTest, RestartFaultsOnAFaultedRecord) {
    auto* store = with_store();
    store->saved = sample_state();
    store->faulted = true;
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
}

TEST_F(CraftRaftEntriesTest, RestartFaultsOnAnUnreadableJournalTail) {
    auto* store = with_store();
    store->saved = sample_state();
    journal_->fail_tail = true;
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
}

// A backend that can't report its tail (the interface default) can't be restored either.
TEST_F(CraftRaftEntriesTest, RestartFaultsWhenTheBackendHasNoTail) {
    struct NoTailJournal : MockCraftJournalBackend {
        async_result< int64_t > tail_lsn() override { return CraftJournalBackend::tail_lsn(); }
    };
    auto store = std::make_unique< MockCraftStateStore >();
    store->saved = sample_state();
    dev_ = CraftReplDev::create(volume_id_t{}, std::make_unique< NoTailJournal >(), k_page_size, nullptr,
                                std::move(store));
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
}

// A read error other than "not there" still faults the rebuild.
TEST_F(CraftRaftEntriesTest, RestartFaultsOnAJournalReadError) {
    struct BadReadJournal : MockCraftJournalBackend {
        async_result< JournalSlot > read_slot(int64_t) override {
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
    };
    auto journal = std::make_unique< BadReadJournal >();
    journal->slots = page_slots({0, 1, 2, 3});
    auto store = std::make_unique< MockCraftStateStore >();
    store->saved = sample_state();
    dev_ = CraftReplDev::create(volume_id_t{}, std::move(journal), k_page_size, nullptr, std::move(store));
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
}

// A journal read that throws fails the recovery as one that returns an error does, the fault durable: escaping
// recover(), the exception would leave the volume's reattach, and with it init and every checkpoint, waiting forever.
TEST_F(CraftRaftEntriesTest, RestartFaultsOnAJournalReadThatThrows) {
    struct ThrowingReadJournal : MockCraftJournalBackend {
        async_result< JournalSlot > read_slot(int64_t) override {
            throw std::runtime_error("read_slot threw");
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        }
    };
    auto journal = std::make_unique< ThrowingReadJournal >();
    journal->slots = page_slots({0, 1, 2, 3});
    auto store = std::make_unique< MockCraftStateStore >();
    store->saved = sample_state();
    auto const* const s = store.get();
    dev_ = CraftReplDev::create(volume_id_t{}, std::move(journal), k_page_size, nullptr, std::move(store));
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(s->faulted) << "the state record carries the fault";
}

// The slots journalled before a restart write LBA 0 here, with blocks 100 + lsn.
std::map< int64_t, JournalSlot > lba0_slots(std::initializer_list< int64_t > lsns) {
    auto slots = page_slots(lsns);
    for (auto& [lsn, slot] : slots) {
        slot.lba_off_bytes = 0;
        slot.blkid = homestore::multi_blk_id{static_cast< homestore::blk_num_t >(100 + lsn), 1, 0};
    }
    return slots;
}

// A slot journalled before the restart and applied again may find the index already holding a NEWER window slot's
// block (a checkpoint ran past the recorded frontier): that block stays. The newer slot, applied next, supersedes the
// older one's block, which goes once the frontier covers it. Here slot 3's write was flushed before the restart, slot
// 2's wasn't.
TEST_F(CraftRaftEntriesTest, RestartReplayKeepsANewerSlotsBlock) {
    auto image = sample_state(); // frontier 1
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    restart(image, lba0_slots({0, 1, 2, 3}));
    ASSERT_EQ(dev_->last_append_lsn(), 3);
    MapIndex index;
    index.mapped[0] = homestore::blk_id{103, 1, 0};
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    auto const c = homeblocks::detail::sync_get(dev_->commit_with(3, index.writes(), index.deletes()));
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(*c, 3);
    EXPECT_TRUE(index.mapped[0] == (homestore::blk_id{103, 1, 0}));
    EXPECT_TRUE(journal_->freed.empty()) << "held until the reclaim passes slot 3";
    ASSERT_TRUE(keep_alive_with(*dev_, 3).has_value());
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{102})) << "slot 2's block, superseded by slot 3";
}

// A block a journalled record still names waits, past the frontier, for that record to be reclaimed: until then the
// record is served, and a restart finding the block unmapped holds it again. No longer: once its own record is gone,
// whatever has become of the record of the slot that replaced it. Waiting for that one instead would let a reclaim drop
// the owner's record while the block was held only in memory, and a restart then would lose the block for good.
TEST_F(CraftRaftEntriesTest, ASupersededBlockGoesOnceItsOwnRecordIsReclaimed) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = -1;
    restart(image, lba0_slots({0, 1})); // slot 1 overwrites slot 0's LBA: blocks 100, 101
    EXPECT_EQ(dev_->journal_block_record_count(), 2u);
    MapIndex index;
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, index.writes(), index.deletes())).has_value());
    EXPECT_EQ(dev_->durable_state().durable_commit_lsn, 1);
    EXPECT_TRUE(journal_->freed.empty()) << "slot 0's record still names block 100";
    EXPECT_EQ(dev_->held_block_count(), 1u);

    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value()); // the journal reclaimed past slot 0, not slot 1
    EXPECT_EQ(dev_->reclaimed_upto(), 0);
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{100}));
    EXPECT_EQ(dev_->held_block_count(), 0u);
    EXPECT_EQ(dev_->journal_block_record_count(), 1u) << "slot 0's blocks forgotten with its record";
}

// After a restart, the slots at or below the restored frontier whose blocks the index no longer maps were superseded
// before it: their blocks are held again, each owned by its record, and go once the frontier has passed the journal's
// tail (the latest that can have replaced them) and the reclaim has passed their record. One the index still maps is
// live, and one at or below hold_superseded_from may have been freed by older code already: neither is held.
TEST_F(CraftRaftEntriesTest, ARestartHoldsAgainTheBlocksTheIndexNoLongerMaps) {
    auto image = sample_state(); // frontier 1
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 2;
    restart(image, lba0_slots({0, 1, 2, 3}));
    MapIndex index;
    index.mapped[0] = homestore::blk_id{102, 1, 0}; // slot 2's: slots 0 and 1 were superseded
    auto const reads = [&index](lba_t s, lba_t e, auto& kvs) -> status {
        for (lba_t l = s; l <= e; ++l)
            if (auto it = index.mapped.find(l); it != index.mapped.end())
                kvs.emplace_back(VolumeIndexKey{l}, VolumeIndexValue{it->second, 0});
        return ok();
    };
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->hold_superseded_blocks_with(reads)).has_value());
    EXPECT_EQ(dev_->held_block_count(), 2u);
    EXPECT_TRUE(journal_->freed.empty());

    // The replay applies slot 3 again, superseding slot 2's block; the frontier passes the tail.
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(3, index.writes(), index.deletes())).has_value());
    EXPECT_TRUE(journal_->freed.empty()) << "their records are all still in the journal";
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(std::set< homestore::blk_num_t >(journal_->freed.begin(), journal_->freed.end()),
              (std::set< homestore::blk_num_t >{100, 101}))
        << "slots 0 and 1's records reclaimed";
    journal_->freed.clear();
    ASSERT_TRUE(keep_alive_with(*dev_, 2).has_value());
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{102}));
}

// A block superseded while a reclaim is already dropping its owner's record is listed in the image (that record won't
// bring it back after a crash), but its owner still bounds its free: if that reclaim fails, the record is servable
// again, and the block must still be its own.
TEST_F(CraftRaftEntriesTest, ABlockSupersededDuringItsOwnersReclaimWaitsForTheReclaimToStick) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 0;
    restart(image, lba0_slots({0, 1})); // slot 1 overwrites slot 0's LBA
    MapIndex index;
    index.mapped[0] = homestore::blk_id{100, 1, 0}; // slot 0's
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    journal_->hold_reclaim = true;
    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value()); // its reclaim to slot 0 waits at the gate
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, index.writes(), index.deletes())).has_value());
    EXPECT_EQ(dev_->durable_state().held_blocks,
              (std::vector< CraftHeldBlock >{{.replacing = 1, .owner = 0, .chunk = 0, .blk = 100}}));

    journal_->fail_reclaim = true;
    journal_->reclaim_gate.complete(true); // the reclaim fails: slot 0's record stays, servable
    EXPECT_EQ(dev_->reclaimed_upto(), -1);
    EXPECT_TRUE(journal_->freed.empty()) << "freed under a record that is still served";
    EXPECT_EQ(dev_->held_block_count(), 1u);
}

// The reclaim doesn't pass the record of a held block whose replacing slot isn't durable yet: a restart may find the
// index already flushed past that slot, so its replay supersedes nothing, and the record is the block's only way back.
// Once the frontier passes the replacing slot, the reclaim goes on and frees the block.
TEST_F(CraftRaftEntriesTest, TheReclaimWaitsForAHeldBlocksReplacementToBeDurable) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 0;
    auto slots = lba0_slots({0, 1, 2});       // slot 1 overwrites slot 0's LBA
    slots[2].lba_off_bytes = 2 * k_page_size; // slot 2 writes elsewhere
    restart(image, std::move(slots));
    MapIndex index;
    index.mapped[0] = homestore::blk_id{100, 1, 0}; // slot 0's, at the frontier
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    trigger_.flushed = false; // the index is written, the frontier doesn't move
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, index.writes(), index.deletes())).has_value());
    ASSERT_EQ(dev_->held_block_count(), 1u);
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), -1) << "slot 0's record stays while slot 1 isn't durable";
    EXPECT_TRUE(journal_->freed.empty());

    trigger_.flushed = true; // the frontier passes slot 1 (and 2)
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(2, index.writes(), index.deletes())).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1);
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{100}));
}

// A block held again at a restart goes with its record's reclaim, even with an unrelated slot above the frontier: the
// slot that replaced it is at or below the frontier, or an index write already flushed, and nothing can supersede it
// again. Held until the frontier passed the journal's tail instead, it would outlive its record, and a second restart
// before the frontier got there would lose it for good.
TEST_F(CraftRaftEntriesTest, ABlockHeldAgainAtARestartGoesWithItsRecord) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = 2;
    auto slots = lba0_slots({0, 1, 2, 3});
    slots[3].lba_off_bytes = 3 * k_page_size; // slot 3, above the frontier, writes elsewhere
    restart(image, std::move(slots));
    MapIndex index;
    index.mapped[0] = homestore::blk_id{102, 1, 0}; // slot 2's: slots 0 and 1 were superseded
    auto const reads = [&index](lba_t s, lba_t e, auto& kvs) -> status {
        for (lba_t l = s; l <= e; ++l)
            if (auto it = index.mapped.find(l); it != index.mapped.end())
                kvs.emplace_back(VolumeIndexKey{l}, VolumeIndexValue{it->second, 0});
        return ok();
    };
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->hold_superseded_blocks_with(reads)).has_value());
    ASSERT_EQ(dev_->held_block_count(), 2u);

    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value()); // the reclaim passes slot 0, the frontier is still 2
    EXPECT_EQ(dev_->reclaimed_upto(), 0);
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{100}));
    EXPECT_EQ(dev_->held_block_count(), 1u);
}

// An image from code that freed superseded blocks at the durable frontier: nothing journalled before the upgrade is
// held again (its blocks may be freed already), and only slots journalled after it have their bytes served.
TEST_F(CraftRaftEntriesTest, AnUpgradeHoldsNothingJournalledBeforeIt) {
    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.hold_superseded_from = CraftDurableState::k_hold_unknown;
    restart(image, lba0_slots({0, 1, 2, 3}));
    EXPECT_EQ(dev_->durable_state().hold_superseded_from, 3) << "the journal's tail";
    auto const reads = [](lba_t, lba_t, auto&) -> status { return ok(); }; // nothing mapped
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->hold_superseded_blocks_with(reads)).has_value());
    EXPECT_EQ(dev_->held_block_count(), 0u);
    EXPECT_EQ(dev_->journal_block_record_count(), 0u) << "their blocks may be other slots' by now";
}

// A slot applied again after a restart supersedes what it replaces unless a window slot at or above it owns it: here
// an older slot's block, still allocated. It goes once the frontier covers the slot; a restart used to leak it.
TEST_F(CraftRaftEntriesTest, RestartReplayFreesTheBlockItSupersedes) {
    auto image = sample_state(); // frontier 1
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    restart(image, lba0_slots({0, 1, 2}));
    MapIndex index;
    index.mapped[0] = homestore::blk_id{50, 1, 0}; // a slot's at or below the frontier
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);

    auto const c = homeblocks::detail::sync_get(dev_->commit_with(2, index.writes(), index.deletes()));
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{50})) << "no journalled record names it";
}

// A shutdown takes the durable frontier to commit_lsn with one forced checkpoint, freeing the blocks the slots up to it
// superseded that no journalled record names (here none is known: the records were put in the journal directly), for
// HomeStore's last checkpoint to persist. One a record names stays held, and the restart holds it again from it.
TEST_F(CraftRaftEntriesTest, ShutdownFreesTheBlocksWaitingOnTheFrontier) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1000); // no checkpoint on the way
    journal_->slots = lba0_slots({0, 1});
    dev_->seed_lsns(1, {});
    MapIndex index;
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(1, index.writes(), index.deletes())).has_value());
    ASSERT_TRUE(journal_->freed.empty()) << "slot 1 superseded slot 0's block: it waits for the frontier";

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->stop(/*keep_queued=*/true)).has_value());
    EXPECT_EQ(trigger_.call_count, 1);
    EXPECT_TRUE(trigger_.last_force);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->durable_commit_lsn, 1);
    EXPECT_EQ(journal_->freed, (std::vector< homestore::blk_num_t >{100}));
}

// End to end: what one device persisted restores the next. The last Sync frees nothing, so a checkpoint's save is what
// writes it: until then a restart would get it back from the RAFT log's replay.
TEST_F(CraftRaftEntriesTest, PersistedStateRestoresAfterARestart) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(2);
    journal_->slots = page_slots({0, 1, 2});
    dev_->seed_lsns(2, {});
    commit(1, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(2, 0, {}));
    commit(2, make_header(CraftEntryType::InternalLogin), make_internal_login_key(42, 5, /*rs_commit_lsn=*/2));
    commit(3, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(4, 0, {4}, /*term=*/5));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    ASSERT_TRUE(store->saved.has_value());
    auto const image = *store->saved;
    auto const slots = journal_->slots;

    restart(image, slots);
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->client_token(), 42u);
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_EQ(dev_->last_append_lsn(), 4);
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_empty_slot(4));
    EXPECT_EQ(dev_->durable_state().last_applied_raft_idx, 3);
}

// ── entries committed but not applied (pending) ──

CraftPendingEntry pending_sync(int64_t raft_idx, int64_t rs_commit_lsn, std::vector< int64_t > to_free = {}) {
    return CraftPendingEntry{.raft_idx = raft_idx,
                             .type = CraftEntryType::SyncRSCommitLSN,
                             .rs_commit_lsn = rs_commit_lsn,
                             .to_free = std::move(to_free)};
}

CraftPendingEntry pending_login(int64_t raft_idx, uint64_t client_token, uint64_t term, int64_t rs_commit_lsn = -1) {
    return CraftPendingEntry{.raft_idx = raft_idx,
                             .type = CraftEntryType::InternalLogin,
                             .rs_commit_lsn = rs_commit_lsn,
                             .client_token = client_token,
                             .term = term};
}

TEST(CraftDurableStateCodec, RoundTripsPendingEntries) {
    auto s = sample_state();
    s.pending = {pending_sync(10, 7, {5, 6}), pending_login(11, 55, 6)};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);
}

// A v6 pending Sync carries its verdicts, which a snapshot install completing ahead of its apply makes again. A v5
// pending record has none and decodes without them.
TEST(CraftDurableStateCodec, RoundTripsAPendingSyncsVerdicts) {
    auto s = sample_state();
    auto sync = pending_sync(10, 7, {5});
    sync.empty_slots = {6, 7};
    s.pending = {sync, pending_login(11, 55, 6)};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);
    auto cut = bytes;
    cut.pop_back(); // a verdict the record counts, missing
    EXPECT_FALSE(decode_durable_state(cut.data(), cut.size()));
}

// An entry held behind an install barrier goes in the image undecided, with its login term and its payload's verdicts:
// HomeStore's log replay skips what a checkpoint covers. Held entries come last and free nothing.
TEST(CraftDurableStateCodec, RoundTripsHeldEntries) {
    auto s = sample_state();
    auto logout = CraftPendingEntry{
        .raft_idx = 11, .type = CraftEntryType::InternalLogout, .client_token = 42, .term = 9, .held = true};
    auto sync = pending_sync(12, 8);
    sync.term = 9;
    sync.login_term = 10;
    sync.empty_slots = {8};
    sync.held = true;
    s.pending = {pending_sync(10, 7, {5}), logout, sync};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);

    auto bad = s;
    bad.pending[2].to_free = {3}; // undecided: frees nothing yet
    auto img = encode_durable_state(bad);
    EXPECT_FALSE(decode_durable_state(img.data(), img.size()));
    bad = s;
    bad.pending[2].held = false; // decided after one held
    img = encode_durable_state(bad);
    EXPECT_FALSE(decode_durable_state(img.data(), img.size()));
}

// A v5 image with entries still queued decodes after an upgrade: its pending records are shorter (no verdict count),
// and keep their fields and frees, with no verdicts.
TEST(CraftDurableStateCodec, DecodesAV5ImageWithPendingEntries) {
    auto s = sample_state();
    auto sync = pending_sync(10, 7, {5});
    sync.empty_slots = {6}; // in the v6 record only
    s.pending = {sync, pending_login(11, 55, 6)};
    auto const v6 = encode_durable_state(s); // the current version's records are v6's

    constexpr size_t k_v5_header = 8 + 4 * 4 + 5 * 8 + 3 * sizeof(uint64_t);
    constexpr size_t k_v7_header = k_v5_header + 5 * sizeof(int64_t) + 2 * sizeof(uint32_t) + sizeof(uint64_t);
    constexpr size_t k_v8_header = k_v7_header + sizeof(int64_t);                    // hold_superseded_from
    constexpr size_t k_v9_header = k_v8_header + sizeof(uint32_t);                   // the held blocks' count
    constexpr size_t k_v10_header = k_v9_header + sizeof(uint8_t) + sizeof(int64_t); // the joiner and its first target
    constexpr size_t k_v11_header = k_v10_header + sizeof(uint32_t);                 // the owner pins' count
    constexpr size_t k_v5_record = 37; // raft_idx, type, rs_commit_lsn, client_token, term, n_free
    std::vector< uint8_t > v5(v6.begin(), v6.begin() + k_v5_header);
    uint32_t const five = 5;
    std::memcpy(v5.data() + 8, &five, sizeof(five));
    size_t off = k_v11_header;
    size_t const lists = s.empty_lsns.size() * sizeof(int64_t) + s.logins.size() * 2 * sizeof(int64_t);
    v5.insert(v5.end(), v6.begin() + off, v6.begin() + off + lists);
    off += lists;
    for (auto const& p : s.pending) {
        v5.insert(v5.end(), v6.begin() + off, v6.begin() + off + k_v5_record);
        off += k_v5_record + sizeof(uint32_t) + sizeof(uint64_t) + 1; // the verdict count, login_term, held
        v5.insert(v5.end(), v6.begin() + off, v6.begin() + off + p.to_free.size() * sizeof(int64_t));
        off += (p.to_free.size() + p.empty_slots.size()) * sizeof(int64_t);
    }
    ASSERT_EQ(off, v6.size()) << "nothing past the pending records: no pins, nothing voided";

    auto const d = decode_durable_state(v5.data(), v5.size());
    ASSERT_TRUE(d.has_value());
    auto expected = s;
    expected.pending[0].empty_slots.clear();
    expected.journal_floor = -1;
    expected.read_gate = -1;
    expected.install_p = -1;
    expected.install_gate_floor = -1;
    expected.install_raft_idx = -1;
    expected.hold_superseded_from = CraftDurableState::k_hold_unknown;
    EXPECT_EQ(*d, expected);
}

// The login history goes with the image, between the verdicts and the pending entries.
TEST(CraftDurableStateCodec, RoundTripsTheLoginHistory) {
    auto s = sample_state();
    s.logins = {{2, 4}, {3, 6}};
    s.pending = {pending_sync(10, 7, {5})};
    auto const bytes = encode_durable_state(s);
    auto const d = decode_durable_state(bytes.data(), bytes.size());
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(*d, s);
}

// Logins ascend by term and their watermarks never decrease: a restart tells a dead record by the first login after its
// term, which is enough only then.
TEST(CraftDurableStateCodec, RejectsAMalformedLoginHistory) {
    auto s = sample_state();
    s.logins = {{2, 4}, {3, 6}};
    auto const good = encode_durable_state(s); // no pending entries: the second login ends the image
    ASSERT_TRUE(decode_durable_state(good.data(), good.size()).has_value());
    size_t const second = good.size() - sizeof(uint64_t) - sizeof(int64_t);
    auto const with_second = [&](uint64_t term, int64_t rs) {
        auto b = good;
        std::memcpy(b.data() + second, &term, sizeof(term));
        std::memcpy(b.data() + second + sizeof(term), &rs, sizeof(rs));
        return decode_durable_state(b.data(), b.size());
    };
    EXPECT_FALSE(with_second(2, 6).has_value()) << "a term repeated";
    EXPECT_FALSE(with_second(1, 6).has_value()) << "terms out of order";
    EXPECT_FALSE(with_second(3, 3).has_value()) << "a watermark below the one before it";
    EXPECT_TRUE(with_second(3, 4).has_value()) << "an equal watermark is fine";
    EXPECT_FALSE(decode_durable_state(good.data(), good.size() - 1).has_value()) << "cut short";
}

TEST(CraftDurableStateCodec, RejectsMalformedPendingEntries) {
    auto s = sample_state();
    s.pending = {pending_sync(10, 7, {5}), pending_login(11, 55, 6)};
    auto const good = encode_durable_state(s);
    // packed: raft_idx, type, rs_commit_lsn, client_token, term, n_free, n_verdicts (the login has neither),
    // login_term, held
    size_t const record = 41 + sizeof(uint64_t) + 1;
    size_t const second = good.size() - record;

    EXPECT_FALSE(decode_durable_state(good.data(), good.size() - 1).has_value()); // cut short
    auto unsorted = good;
    int64_t const ten = 10;
    std::memcpy(unsorted.data() + second, &ten, sizeof(ten)); // raft_idx 10 twice
    EXPECT_FALSE(decode_durable_state(unsorted.data(), unsorted.size()).has_value());
    auto create_volume = good;
    create_volume[second + sizeof(int64_t)] = static_cast< uint8_t >(CraftEntryType::CreateVolume); // not queued
    EXPECT_FALSE(decode_durable_state(create_volume.data(), create_volume.size()).has_value());
    auto overrun = good;
    uint32_t const one = 1;
    std::memcpy(overrun.data() + second + 37, &one, sizeof(one)); // n_verdicts: a verdict past the end
    EXPECT_FALSE(decode_durable_state(overrun.data(), overrun.size()).has_value());
}

// Every image holds the entries committed but not yet applied, in log order; once applied they leave it.
TEST_F(CraftRaftEntriesTest, ImageHoldsTheEntriesNotYetApplied) {
    auto* store = with_store();
    dev_->pause_apply();
    commit(5, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(3, 0, {}));
    commit(6, make_header(CraftEntryType::InternalLogin), make_internal_login_key(42, 7, /*rs_commit_lsn=*/3));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->pending,
              (std::vector< CraftPendingEntry >{pending_sync(5, 3), pending_login(6, 42, 7, /*rs_commit_lsn=*/3)}));
    EXPECT_TRUE(dev_->durable_state().pending.empty()) << "the in-memory image keeps none";

    dev_->resume_apply();
    EXPECT_EQ(dev_->term(), 7u);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    EXPECT_TRUE(store->saved->pending.empty());
    EXPECT_EQ(store->saved->last_applied_raft_idx, 6);
}

// The entry being applied is pending until its apply completes, without the slots it frees: its frees may have
// happened, and a restart leaks them rather than free twice.
TEST_F(CraftRaftEntriesTest, ImageHoldsTheEntryBeingApplied) {
    auto* store = with_store();
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    journal_->slots[0] = page_slot(0);
    auto held = hold_commits(); // the Sync's apply waits in its commit advance
    commit(5, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(2, 0, {0}));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    auto being_applied = pending_sync(5, 2);
    being_applied.empty_slots = {0}; // kept: a completion after a restart makes its verdicts again
    EXPECT_EQ(store->saved->pending, (std::vector< CraftPendingEntry >{being_applied}));

    held.reset();
    EXPECT_TRUE(store->saved->pending.empty());
    EXPECT_EQ(store->saved->last_applied_raft_idx, 5);
    EXPECT_EQ(journal_->free_data_calls, 1) << "slot 0, voided";
}

// A Sync still queued keeps in the image the slots its verdicts voided: its apply frees them, after a restart too.
TEST_F(CraftRaftEntriesTest, ImageHoldsTheFreesOfAQueuedSync) {
    auto* store = with_store();
    dev_->seed_lsns(3, {});
    journal_->slots[2] = page_slot(2);
    dev_->pause_apply();
    commit(5, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(3, 0, {2}));
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    auto queued = pending_sync(5, 3, {2});
    queued.empty_slots = {2};
    EXPECT_EQ(store->saved->pending, (std::vector< CraftPendingEntry >{queued}));
    EXPECT_EQ(journal_->free_data_calls, 0);

    dev_->resume_apply();
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_TRUE(store->saved->pending.empty());
}

// A Sync that frees nothing writes no record once applied: applied again after a restart, it changes nothing, so its
// index rides the next persist. One that freed blocks is recorded at once: applied again, it would free them again.
TEST_F(CraftRaftEntriesTest, OnlyASyncThatFreedBlocksIsRecordedAsAppliedAtOnce) {
    auto* store = with_store();
    dev_->seed_lsns(3, {});
    journal_->slots[2] = page_slot(2);
    commit(5, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(1, 0, {}));
    EXPECT_EQ(dev_->durable_state().last_applied_raft_idx, 5);
    EXPECT_EQ(store->persist_calls, 0);

    commit(6, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(3, 0, {2}));
    EXPECT_EQ(journal_->free_data_calls, 1);
    ASSERT_TRUE(store->saved.has_value());
    EXPECT_EQ(store->saved->last_applied_raft_idx, 6);
    EXPECT_TRUE(store->saved->pending.empty());
}

// A restart applies again the image's pending entries above its last applied index, in log order, and the log replay
// then skips them.
TEST_F(CraftRaftEntriesTest, RestartAppliesThePendingEntriesAgain) {
    auto image = sample_state(); // last applied raft idx 9, session term 3
    image.pending = {pending_login(8, 88, 9), pending_sync(10, 7), pending_login(11, 55, 6)};
    auto* store = restart(image, page_slots({0, 1, 2, 3, 7}, /*zeros=*/true));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(dev_->term(), 6u) << "the login at raft 8 was applied before the restart";
    EXPECT_EQ(dev_->client_token(), 55u);
    EXPECT_EQ(store->saved->last_applied_raft_idx, 11);
    EXPECT_TRUE(store->saved->pending.empty());
    EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{}); // e.g. the login fence raised again

    commit(11, make_header(CraftEntryType::InternalLogin), make_internal_login_key(99, 12));
    EXPECT_EQ(dev_->term(), 6u) << "the log replay applied a pending entry a second time";
    commit(12, make_header(CraftEntryType::InternalLogin), make_internal_login_key(77, 8, /*rs_commit_lsn=*/7));
    EXPECT_EQ(dev_->term(), 8u);
}

// A pending Sync applies again without its commit-time state change, which the image already holds: no verdict check
// against the restored frontier (its verdicts here are at or below it). One recorded as being applied frees nothing:
// its frees may have happened before.
TEST_F(CraftRaftEntriesTest, RestartAppliesAPendingSyncWithoutItsVerdictsOrFrees) {
    auto image = sample_state();
    image.durable_commit_lsn = 3; // the Sync voided slot 3 before the restart; the frontier has passed it
    image.empty_lsns.clear();
    image.sync_watermark = 3;
    image.pending = {pending_sync(10, 3)};
    restart(image, page_slots({0, 1, 2, 3}));
    EXPECT_FALSE(dev_->is_faulted());
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_EQ(dev_->durable_state().last_applied_raft_idx, 10);
}

// A Sync still queued at the restart frees the slots its verdicts voided when it applies again; the recovery keeps
// their blocks allocated until then.
TEST_F(CraftRaftEntriesTest, RestartFreesTheVoidedSlotsOfAQueuedSync) {
    auto image = sample_state(); // frontier 1, watermark 6
    image.empty_lsns = {2, 4};
    image.pending = {pending_sync(10, 3, {2})};
    auto slots = page_slots({0, 1, 2, 3});
    slots[2].blkid = homestore::multi_blk_id{102, 1, 0};
    restart(image, std::move(slots));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(journal_->commits, (std::vector< std::pair< homestore::blk_num_t, bool > >{{102, true}}))
        << "kept until freed";
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_EQ(dev_->durable_state().last_applied_raft_idx, 10);
}

// A login's truncation is logical: the records it dropped stay in the journal, their blocks freed. A restart tells them
// by the image's login history: they aren't live and their blocks aren't committed again, one below a live slot is
// missing, and the appended range ends at the highest live slot.
TEST_F(CraftRaftEntriesTest, RestartSkipsTheRecordsALoginDropped) {
    auto image = sample_state(); // frontier 1
    image.term = 5;
    image.sync_watermark = 3;
    image.empty_lsns.clear();
    image.logins = {{5, 3}}; // the login at term 5 dropped what term 4 wrote above 3
    auto slots = page_slots({0, 1, 2, 3, 4, 5, 6});
    for (auto& [lsn, slot] : slots) {
        slot.term = 4;
        slot.blkid = homestore::multi_blk_id{static_cast< homestore::blk_num_t >(100 + lsn), 1, 0};
    }
    slots[5].term = 5; // written again in the new session
    restart(image, std::move(slots));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_TRUE(dev_->is_missing(4)) << "dropped, below a live slot";
    EXPECT_FALSE(dev_->is_missing(6)) << "dropped, above every live slot";
    EXPECT_EQ(dev_->overlay_lsn_for(4), -1);
    EXPECT_EQ(dev_->overlay_lsn_for(5), 5);
    EXPECT_EQ(dev_->overlay_lsn_for(6), -1);
    EXPECT_EQ(journal_->commits,
              (std::vector< std::pair< homestore::blk_num_t, bool > >{{102, true}, {103, true}, {105, true}}))
        << "a dropped record's blocks were freed: never committed again";
}

// A login committed but not applied before a restart frees, when it applies again, the slots its truncation dropped:
// the recovery keeps their blocks allocated until then. It holds nothing below the journal reclaim, as a Sync does:
// nothing would release it.
TEST_F(CraftRaftEntriesTest, RestartFreesTheSlotsAPendingLoginDropped) {
    auto image = sample_state(); // frontier 1, session term 3
    image.sync_watermark = 3;
    image.empty_lsns.clear();
    image.logins = {{4, 3}};
    image.pending = {pending_login(10, 44, 4, /*rs_commit_lsn=*/3)};
    image.pending[0].to_free = {5};
    auto slots = page_slots({0, 1, 2, 3, 5});
    for (auto& [lsn, slot] : slots) {
        slot.term = 3;
        slot.blkid = homestore::multi_blk_id{static_cast< homestore::blk_num_t >(100 + lsn), 1, 0};
    }
    restart(image, std::move(slots));
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(dev_->term(), 4u);
    EXPECT_EQ(journal_->commits,
              (std::vector< std::pair< homestore::blk_num_t, bool > >{{102, true}, {103, true}, {105, true}}))
        << "slot 5's blocks are kept until the login frees them";
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_EQ(dev_->awaiting_free_count(), 0u) << "the login holds the journal reclaim";
}

// A write a committed login dropped frees its blocks as it lands, but only once the image holds that login: a restart
// in between would count the write's record live, and the login, applied again, would free its blocks a second time.
// The apply is held, so the login's own persist doesn't come first.
TEST_F(CraftRaftEntriesTest, ADroppedWriteFreesItsBlocksOnceTheLoginIsDurable) {
    auto* store = with_store();
    dev_->pause_apply();
    std::optional< bool > login_durable;
    journal_->on_write = [&](int64_t lsn) {
        if (lsn == 5)
            commit(1, make_header(CraftEntryType::InternalLogin),
                   make_internal_login_key(42, /*term=*/1, /*rs_commit_lsn=*/3));
    };
    journal_->on_free = [&] { login_durable = store->saved && store->saved->logins.contains(1); };
    std::vector< uint8_t > buf(k_page_size, 'x');
    sisl::sg_list data;
    data.size = k_page_size;
    data.iovs.push_back(iovec{buf.data(), buf.size()});
    auto const w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{0, -1, -1}, /*dlsn=*/5, /*addr=*/0, k_page_size, std::move(data)));
    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    ASSERT_TRUE(login_durable.has_value()) << "the dropped write freed nothing";
    EXPECT_TRUE(*login_durable) << "freed before the login was durable";
    dev_->resume_apply();
    EXPECT_EQ(dev_->term(), 1u);
}

// A slot a queued Sync frees that can't be read at the restart fails the recovery: skipped, its blocks would stay free,
// and the Sync's free, reading the slot again, would free them after the allocator may have handed them out.
TEST_F(CraftRaftEntriesTest, RestartFaultsOnAnUnreadableSlotAQueuedSyncFrees) {
    auto image = sample_state();
    image.empty_lsns = {2, 4};
    image.pending = {pending_sync(10, 3, {2})};
    auto* store = with_store();
    store->saved = std::move(image);
    journal_->slots = page_slots({0, 1, 2, 3});
    journal_->fail_read = 2;
    dev_->trigger_on_restart();
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(store->faulted) << "the state record carries the fault";
}

// recover() is the awaitable form of the restart path: client I/O waits for it.
TEST_F(CraftRaftEntriesTest, RecoverRestoresAndClearsTheGate) {
    auto* store = with_store();
    store->saved = sample_state();
    journal_->slots = page_slots({0, 1, 2, 3});
    auto const r = homeblocks::detail::sync_get(dev_->recover());
    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(dev_->is_recovering());
    EXPECT_EQ(dev_->term(), 3u);
}

// ── journal reclaim ──

// A keep_alive of the current session carrying the set-wide committed prefix.

// The journal is reclaimed up to the lower of the persisted durable commit frontier and the set-wide committed prefix
// the client reports.
TEST_F(CraftRaftEntriesTest, ReclaimFollowsTheLowerOfTheDurableCommitAndAllCommitted) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 10);
    EXPECT_EQ(journal_->reclaim_calls, 0) << "no committed prefix from the client yet";

    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 6);
    EXPECT_EQ(journal_->slots.begin()->first, 7);

    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 10) << "past the durable commit frontier";
}

// A write or a read that carries a higher set-wide committed prefix reclaims as well, from HomeBlocks' 1 s sweep rather
// than on its own path: a partition that only does I/O, with no keep_alive, still frees its journal. So does a write
// retried after its reply was lost, which returns before it journals anything.
TEST_F(CraftRaftEntriesTest, AWriteOrAReadAloneAdvancesTheReclaim) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    auto const write = [this](int64_t all_committed) {
        return homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = all_committed},
                        /*dlsn=*/11, /*addr=*/0, /*len=*/k_page_size, sisl::sg_list{}));
    };

    ASSERT_TRUE(write(6).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), -1) << "reclaimed on the write's own path";
    dev_->expire_overdue();
    EXPECT_EQ(dev_->reclaimed_upto(), 6);

    ASSERT_TRUE(write(7).has_value()); // the same slot again: idempotent
    dev_->expire_overdue();
    EXPECT_EQ(dev_->reclaimed_upto(), 7);

    // The read itself needs an index this fixture doesn't have; its header is taken before that.
    (void)homeblocks::detail::sync_get(
        dev_->read(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = 8},
                   /*read_lsn=*/0, /*addr=*/0, k_page_size, sisl::sg_list{}));
    dev_->expire_overdue();
    EXPECT_EQ(dev_->reclaimed_upto(), 8);
}

// ── the retention cap and the RAFT log compaction after it (resync.md 4.8) ──

// craft_journal_retention_slots and craft_log_compaction_interval_s for one test.
class RetentionSettings {
public:
    RetentionSettings(uint64_t slots, uint32_t interval_s) :
            slots_{HB_DYNAMIC_CONFIG(craft_journal_retention_slots)},
            interval_s_{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)} {
        set(slots, interval_s);
    }
    ~RetentionSettings() { set(slots_, interval_s_); }
    RetentionSettings(RetentionSettings const&) = delete;
    RetentionSettings& operator=(RetentionSettings const&) = delete;
    static void set(uint64_t slots, uint32_t interval_s) {
        HB_SETTINGS_FACTORY().modifiable_settings([slots, interval_s](auto& s) {
            s.craft_journal_retention_slots = slots;
            s.craft_log_compaction_interval_s = interval_s;
        });
    }

private:
    uint64_t slots_;
    uint32_t interval_s_;
};

using sync_marks = std::vector< std::pair< int64_t, int64_t > >; // {watermark, RAFT index}

// A member's position as this leader's nuraft reports it, having replied just now, or not since this leader's election
// (nuraft's index for it then is from an earlier term this member led, if any).
CraftRaftProposer::PeerLogPosition replied_at(uint32_t member, int64_t idx) {
    return {.id = test_member_id(member), .idx = idx, .since_reply = std::chrono::microseconds{0}};
}
CraftRaftProposer::PeerLogPosition silent_at(uint32_t member, int64_t idx) {
    return {.id = test_member_id(member), .idx = idx};
}

// Each member keeps the Syncs it commits that raise the watermark, with their RAFT index; the ones below the reclaim
// go.
TEST_F(CraftRaftEntriesTest, CommittedSyncsAreKeptForTheLogCompaction) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 3); // doesn't raise the watermark
    commit_sync(22, 6);
    EXPECT_EQ(dev_->sync_marks_for_test(), (sync_marks{{3, 20}, {6, 22}}));

    ASSERT_TRUE(keep_alive_with(*dev_, 4).has_value());
    ASSERT_EQ(dev_->reclaimed_upto(), 4);
    commit_sync(23, 10);
    EXPECT_EQ(dev_->sync_marks_for_test(), (sync_marks{{6, 22}, {10, 23}}));
}

// Past 1024 kept Syncs every other one goes, except the first at or above the reclaim and the newest.
TEST_F(CraftRaftEntriesTest, TheSyncsKeptAreThinnedPastTheirCap) {
    for (int64_t i = 0; i < 1025; ++i)
        note_sync_mark(/*watermark=*/i, /*raft_idx=*/100 + i);
    auto const marks = dev_->sync_marks_for_test();
    ASSERT_EQ(marks.size(), 513u);
    EXPECT_EQ(marks.front(), (std::pair< int64_t, int64_t >{0, 100}));
    EXPECT_EQ(marks[1], (std::pair< int64_t, int64_t >{2, 102}));
    EXPECT_EQ(marks.back(), (std::pair< int64_t, int64_t >{1024, 1124}));
}

// A snapshot install replaces the log the kept Syncs at or below it were in. One above it stays in the log
// (AnInstallKeepsTheVerdictsAndWatermarkOfASyncThatApplied). The log doesn't count as compacted through the snapshot:
// NuRaft compacts it only once the install returns, so a retention round's compaction runs here as on any member.
TEST_F(CraftRaftEntriesTest, ASnapshotInstallForgetsTheSyncsItCovers) {
    with_store();
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5});
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(3);
    dev_->pause_apply(); // kept at its commit, applied by the install
    commit_sync(10, 5);
    ASSERT_EQ(dev_->sync_marks_for_test(), (sync_marks{{5, 10}}));
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{.raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_TRUE(dev_->sync_marks_for_test().empty());
    EXPECT_LT(dev_->metrics_sample().log_compacted_through, 100);
}

// The member-lag metric trusts a member's index as claim_log_compaction() does. One accepted from an earlier leadership
// of this member may be of entries the log lost since: it counts as at most the log's end at the election, so a member
// silent since doesn't hide behind it.
TEST_F(CraftRaftEntriesTest, MemberLagCountsAStaleIndexAsAtMostTheLogAtTheElection) {
    with_store();
    MockCraftRaftProposer proposer;
    // Member 2 accepted up to 50 when this member last led; the log lost that tail and ended at 40 at this election.
    proposer.positions = {replied_at(1, 40), silent_at(2, 50)};
    proposer.last_log = 40;
    dev_->set_raft_proposer(&proposer);
    dev_->on_become_leader();
    proposer.last_log = 46;
    proposer.positions = {replied_at(1, 46), silent_at(2, 50)};
    EXPECT_EQ(dev_->metrics_sample().member_lag_raft_entries, 6) << "its 50 is of entries since lost: 40 at most";

    // A late vote: a reply, but the index hasn't moved.
    proposer.positions = {replied_at(1, 46), replied_at(2, 50)};
    EXPECT_EQ(dev_->metrics_sample().member_lag_raft_entries, 6);

    // Its first append from this leader moves it: now the index counts as it is.
    proposer.positions = {replied_at(1, 46), replied_at(2, 43)};
    EXPECT_EQ(dev_->metrics_sample().member_lag_raft_entries, 3);
    proposer.positions = {replied_at(1, 46), replied_at(2, 46)};
    EXPECT_EQ(dev_->metrics_sample().member_lag_raft_entries, 0);

    // Off the leader, none.
    proposer.leader = false;
    EXPECT_EQ(dev_->metrics_sample().member_lag_raft_entries, 0);
    dev_->set_raft_proposer(nullptr);
}

// The retention cap's rounds (docs/craft/api.md, Retention cap). A leader whose journal is past the cap: slots 0..10
// committed by Syncs at RAFT 20 (watermark 3), 21 (6) and 22 (10), and a silent member holding all_committed_lsn at 1.
// With a cap of 4 slots the cut is 6 (the tail 10 less 4), and the round compacts through the first Sync at or above
// it, at 21. The entries the device proposes commit at once, from RAFT index 30 on.
class CraftRetentionRoundTest : public CraftRaftEntriesTest {
protected:
    MockCraftRaftProposer proposer_;
    int64_t next_idx_{30};

    void capped() {
        with_store();
        dev_->set_checkpoint_trigger(std::ref(trigger_));
        dev_->set_checkpoint_lsn_interval(1);
        journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
        dev_->seed_lsns(10, {});
        commit_sync(20, 3);
        commit_sync(21, 6);
        commit_sync(22, 10);
        ASSERT_EQ(dev_->commit_lsn(), 10);
        ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
        proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
            commit(next_idx_++, std::vector< uint8_t >(h.cbytes(), h.cbytes() + h.size()),
                   std::vector< uint8_t >(k.cbytes(), k.cbytes() + k.size()));
        };
        dev_->set_raft_proposer(&proposer_);
        dev_->on_become_leader(); // the members' indexes: none recorded yet
    }
    void TearDown() override {
        if (dev_) dev_->set_raft_proposer(nullptr);
        CraftRaftEntriesTest::TearDown();
    }

    // Commits an entry another member proposed, at the next RAFT index; returns that index.
    int64_t commit_entry(CraftEntryType type, std::vector< uint8_t > key) {
        auto const idx = next_idx_++;
        commit(idx, make_header(type), std::move(key));
        return idx;
    }

    CraftEntryType proposed_type(size_t i) const {
        auto const& h = proposer_.proposed.at(i).first;
        return craft_entry_type(sisl::blob{h.data(), static_cast< uint32_t >(h.size())}).value_or(CraftEntryType{});
    }
    sisl::blob proposed_key(size_t i) const {
        auto const& k = proposer_.proposed.at(i).second;
        return sisl::blob{k.data(), static_cast< uint32_t >(k.size())};
    }
    std::optional< CompactThroughEntry > proposed_round(size_t i) const {
        if (proposed_type(i) != CraftEntryType::CompactThrough) return std::nullopt;
        return parse_compact_through(proposed_key(i));
    }
    std::optional< LogCompactedEntry > proposed_ack(size_t i) const {
        if (proposed_type(i) != CraftEntryType::LogCompacted) return std::nullopt;
        return parse_log_compacted(proposed_key(i));
    }
    std::optional< RetentionCutEntry > proposed_cut(size_t i) const {
        if (proposed_type(i) != CraftEntryType::RetentionCut) return std::nullopt;
        return parse_retention_cut(proposed_key(i));
    }

    // The leader's round for member 2, behind at 17: planned, its own log compacted, proposed and acknowledged by the
    // leader itself. Returns the round's entry.
    int64_t leader_round() {
        proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
        EXPECT_EQ(dev_->claim_log_compaction(), 21);
        dev_->log_compaction_done(21, /*done=*/true);
        auto const n = proposer_.proposed.size();
        dev_->tend_retention();
        EXPECT_EQ(proposer_.proposed.size(), n + 1);
        auto const round = proposed_round(n);
        EXPECT_TRUE(round);
        if (round) {
            EXPECT_EQ(round->through, 21);
            EXPECT_EQ(round->cut, 6);
            EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});
        }
        auto const entry = next_idx_ - 1;
        dev_->tend_retention();
        auto const ack = proposed_ack(n + 1);
        EXPECT_TRUE(ack);
        if (ack) {
            EXPECT_EQ(ack->member, test_member_id(0));
            EXPECT_EQ(ack->round, entry);
            EXPECT_EQ(ack->commit_lsn, 10);
        }
        return entry;
    }
};

// CompactThrough, LogCompacted and RetentionCut keys: a round trip; a `through` or round below 1, a cut below 0, a
// commit_lsn below -1, a nil or repeated member, another size or version is refused.
TEST(CraftRetentionEntries, KeysRoundTripAndRejectOtherFormats) {
    auto const a = test_member_id(1);
    auto const b = test_member_id(2);
    auto const round = [](int64_t through, int64_t cut, std::vector< craft::peer_id_t > const& behind) {
        auto const k = serialize_compact_through(through, cut, behind);
        return parse_compact_through(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    auto const r = round(21, 6, {a, b});
    ASSERT_TRUE(r);
    EXPECT_EQ(r->through, 21);
    EXPECT_EQ(r->cut, 6);
    EXPECT_EQ(r->behind, (std::vector< craft::peer_id_t >{a, b}));
    EXPECT_TRUE(round(1, 0, {})) << "none behind decodes; the leader proposes no such round";
    EXPECT_FALSE(round(0, 6, {a}));
    EXPECT_FALSE(round(21, -1, {a}));
    EXPECT_FALSE(round(21, 6, {a, a})) << "repeated";
    EXPECT_FALSE(round(21, 6, {craft::peer_id_t{}})) << "nil";
    auto key = serialize_compact_through(21, 6, {a});
    key.pop_back();
    EXPECT_FALSE(parse_compact_through(sisl::blob{key.data(), static_cast< uint32_t >(key.size())})) << "short";
    key = serialize_compact_through(21, 6, {a});
    key[0] = CompactThroughPayload::VERSION + 1;
    EXPECT_FALSE(parse_compact_through(sisl::blob{key.data(), static_cast< uint32_t >(key.size())}));

    auto const ack = [](craft::peer_id_t const& m, int64_t rnd, int64_t commit_lsn) {
        auto const k = serialize_log_compacted(m, rnd, commit_lsn);
        return parse_log_compacted(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    auto const c = ack(a, 30, 10);
    ASSERT_TRUE(c);
    EXPECT_EQ(c->member, a);
    EXPECT_EQ(c->round, 30);
    EXPECT_EQ(c->commit_lsn, 10);
    EXPECT_TRUE(ack(a, 30, -1)) << "no commit yet";
    EXPECT_FALSE(ack(a, 30, -2));
    EXPECT_FALSE(ack(a, 0, 10));
    EXPECT_FALSE(ack(craft::peer_id_t{}, 30, 10));

    auto const cut = [](int64_t rnd, int64_t at) {
        auto const k = serialize_retention_cut(rnd, at);
        return parse_retention_cut(sisl::blob{k.data(), static_cast< uint32_t >(k.size())});
    };
    auto const x = cut(30, 6);
    ASSERT_TRUE(x);
    EXPECT_EQ(x->round, 30);
    EXPECT_EQ(x->cut, 6);
    EXPECT_FALSE(cut(0, 6));
    EXPECT_FALSE(cut(30, -1));
    auto const other = serialize_log_compacted(a, 30, 10);
    EXPECT_FALSE(parse_retention_cut(sisl::blob{other.data(), static_cast< uint32_t >(other.size())}))
        << "another size";
}

// Past the cap, a silent member's stale commit_lsn holds the reclaim until a round's cut lets it go. The cut lets it go
// no further than itself, the cap and the newest Sync, and a lower one changes nothing.
TEST_F(CraftRetentionRoundTest, TheCapPassesNoMemberWithoutACut) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "no cut: the silent member's commit_lsn holds the floor";
    EXPECT_EQ(dev_->retention_cut(), -1);

    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(/*round=*/24, /*cut=*/5));
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->retention_cut(), 5);
    EXPECT_EQ(dev_->reclaimed_upto(), 5) << "the cut, below the cap's 6";

    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(/*round=*/25, /*cut=*/9));
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->retention_cut(), 9);
    EXPECT_EQ(dev_->reclaimed_upto(), 6) << "4 slots kept below the tail at 10";
    EXPECT_EQ(dev_->metrics_sample().retention_cut, 9);

    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(/*round=*/26, /*cut=*/4));
    EXPECT_EQ(dev_->retention_cut(), 9) << "a cut only rises";
    EXPECT_EQ(dev_->reclaimed_upto(), 6);
}

// The leader plans a round for a member behind the Sync at the cut, compacts its own log, then proposes the round and
// says it compacted. Once every member but the one behind has said so, it proposes the cut, at most the lowest commit
// they said: a member current on RAFT isn't passed.
TEST_F(CraftRetentionRoundTest, ARoundCompactsEveryLogThenCuts) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    EXPECT_FALSE(dev_->claim_log_compaction()) << "one claim at a time";
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty()) << "its own log first";
    dev_->log_compaction_done(21, /*done=*/false);
    EXPECT_EQ(dev_->claim_log_compaction(), 21) << "no snapshot was taken: claimed again";
    dev_->log_compaction_done(21, /*done=*/true);

    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const round = proposed_round(0);
    ASSERT_TRUE(round);
    EXPECT_EQ(round->through, 21);
    EXPECT_EQ(round->cut, 6);
    EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});
    EXPECT_FALSE(dev_->claim_log_compaction()) << "compacted already";
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    auto const ack = proposed_ack(1);
    ASSERT_TRUE(ack);
    EXPECT_EQ(ack->member, test_member_id(0));
    EXPECT_EQ(ack->round, 30);
    EXPECT_EQ(ack->commit_lsn, 10);

    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), 2u) << "member 1 hasn't said it compacted";
    EXPECT_EQ(dev_->reclaimed_upto(), 1);
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), 30, /*commit_lsn=*/4));
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 3u);
    auto const cut = proposed_cut(2);
    ASSERT_TRUE(cut);
    EXPECT_EQ(cut->round, 30);
    EXPECT_EQ(cut->cut, 4) << "member 1's commit";
    EXPECT_EQ(dev_->retention_cut(), 4);
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 4);

    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), 3u) << "complete";
}

// A cut no higher than the last one, or than all_committed_lsn, isn't proposed. An ack of another round doesn't count.
TEST_F(CraftRetentionRoundTest, AnAckOfAnotherRoundOrACutThatMovesNothingIsntProposed) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    auto const n = proposer_.proposed.size();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry + 100, 10));
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "another round's";
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, /*commit_lsn=*/1));
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "a cut at 1 moves nothing past all_committed_lsn";
    EXPECT_EQ(dev_->retention_cut(), -1);
}

// No plan without the cap, off the leader, before it is ready, while every member has the Sync, or while a member's
// position isn't of this leadership: that member might be past the Sync with slots below the cut still to fetch.
TEST_F(CraftRetentionRoundTest, NoRoundWithoutAMemberKnownBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), replied_at(2, 21)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "every member has it";
    proposer_.positions = {replied_at(1, 22), silent_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 may be anywhere";
    proposer_.positions = {replied_at(1, 22)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 not reported";

    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    proposer_.leader = false;
    EXPECT_FALSE(dev_->claim_log_compaction());
    proposer_.leader = true;
    proposer_.ready = false;
    EXPECT_FALSE(dev_->claim_log_compaction());
    proposer_.ready = true;
    RetentionSettings::set(/*slots=*/0, /*interval_s=*/0);
    EXPECT_FALSE(dev_->claim_log_compaction());
    RetentionSettings::set(/*slots=*/4, /*interval_s=*/0);
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/false);

    ASSERT_TRUE(keep_alive_with(*dev_, 8).has_value()); // the silent member is back
    EXPECT_FALSE(dev_->claim_log_compaction()) << "within the cap";
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty());
}

// nuraft keeps the index a member last accepted from this member in any term this member led, and the log may have lost
// entries since: a new leader trusts a member's index only once it has replied, and the index has moved since the
// election. A late vote is a reply that leaves it where it was.
TEST_F(CraftRetentionRoundTest, ANewLeaderPlansOnlyOnIndexesOfItsLeadership) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), silent_at(2, 19)};
    proposer_.last_log = 22;
    dev_->on_become_leader();
    proposer_.positions = {replied_at(1, 23), silent_at(2, 19)}; // member 1 takes this leader's appends
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2's 19 may be of entries since lost";
    proposer_.positions = {replied_at(1, 23), replied_at(2, 19)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "a late vote: not moved";
    proposer_.positions = {replied_at(1, 23), replied_at(2, 20)};
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/true);
}

// The plan is checked again as the round is proposed: a member the log brought past `through` since isn't behind.
TEST_F(CraftRetentionRoundTest, APlanWithNoMemberBehindAnyMoreIsDropped) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/true);
    proposer_.positions = {replied_at(1, 22), replied_at(2, 22)};
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty());
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty()) << "dropped";
}

// A member named behind that a snapshot, or a log not compacted yet, brought past `through` holds the cut until it says
// it compacted: its commit bounds the cut as any other member's.
TEST_F(CraftRetentionRoundTest, AMemberBehindThatCaughtUpHoldsTheCutUntilItSaysSo) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    proposer_.positions = {replied_at(1, 40), replied_at(2, 25)};
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "member 2 is past 21";
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(2), entry, /*commit_lsn=*/5));
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const cut = proposed_cut(n);
    ASSERT_TRUE(cut);
    EXPECT_EQ(cut->cut, 5);
}

// A follower, on a round's commit, claims the compaction through its `through`, and once done says so. Not while a
// snapshot is pinned below it, and not for a round whose `through` isn't before it. Named behind too: committing the
// round, it is past `through` on RAFT, and its commit bounds the cut.
TEST_F(CraftRetentionRoundTest, AFollowerCompactsForTheRoundAndSaysSo) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.leader = false;
    commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(/*through=*/40, /*cut=*/6, {}));
    EXPECT_FALSE(dev_->claim_log_compaction()) << "a round compacting through an entry after it is ignored";

    dev_->pin_retain(20 /* L */, 7 /* digest */, 3 /* W */);
    auto const entry =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(21, 6, {test_member_id(2)}));
    EXPECT_FALSE(dev_->claim_log_compaction()) << "a snapshot pinned below it";
    dev_->unpin_retain(20, 7);
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    EXPECT_FALSE(dev_->claim_log_compaction()) << "one claim at a time";
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty()) << "not compacted yet";
    dev_->log_compaction_done(21, /*done=*/false);
    EXPECT_EQ(dev_->claim_log_compaction(), 21) << "no snapshot taken: again";
    dev_->log_compaction_done(21, /*done=*/true);
    EXPECT_FALSE(dev_->claim_log_compaction());
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const ack = proposed_ack(0);
    ASSERT_TRUE(ack);
    EXPECT_EQ(ack->member, test_member_id(0));
    EXPECT_EQ(ack->round, entry);
    EXPECT_EQ(ack->commit_lsn, 10);
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), 1u) << "said once";
    EXPECT_EQ(dev_->metrics_sample().log_compacted_through, 21);

    // A later round, naming this member behind: it committed the round all the same.
    auto const later =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 9, {test_member_id(0)}));
    EXPECT_EQ(dev_->claim_log_compaction(), 22) << "named behind, past `through` now";
    dev_->log_compaction_done(22, /*done=*/true);
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    auto const behind_ack = proposed_ack(1);
    ASSERT_TRUE(behind_ack);
    EXPECT_EQ(behind_ack->round, later);
    EXPECT_EQ(behind_ack->commit_lsn, 10);
}

// A round not complete four intervals after it committed is planned anew, with the members' positions then.
TEST_F(CraftRetentionRoundTest, AStaleRoundIsPlannedAnew) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/1};
    capped();
    auto const t0 = std::chrono::steady_clock::now();
    leader_round();
    auto const n = proposer_.proposed.size();
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{3})) << "under way";
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n);
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{5})) << "replanned, compacted already";
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const round = proposed_round(n);
    ASSERT_TRUE(round);
    EXPECT_EQ(round->through, 21);
    EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});
}

// A member named behind in a completed round that hasn't replied since is behind still: back, it would have replied. A
// smaller cap's next round names it behind again.
TEST_F(CraftRetentionRoundTest, AMemberBehindInACompletedRoundStaysBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);

    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0); // the cut at 8, the Sync at 22 the first at or above it
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(), 22);
    dev_->log_compaction_done(22, /*done=*/true);
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const round = proposed_round(n);
    ASSERT_TRUE(round);
    EXPECT_EQ(round->through, 22);
    EXPECT_EQ(round->cut, 8);
    EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});

    // Member 1 silent too, and never named behind: no round.
    proposer_.positions = {silent_at(1, 40), silent_at(2, 17)};
    RetentionSettings::set(/*slots=*/1, /*interval_s=*/0);
    EXPECT_FALSE(dev_->claim_log_compaction(std::chrono::steady_clock::now() + std::chrono::seconds{10}));
}

// A cut passes a member only for a snapshot to bring it back: with snapshots or the compaction off, it passes none.
TEST_F(CraftRetentionRoundTest, ACutPassesNoMemberWithSnapshotsOrTheCompactionOff) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    struct restore {
        bool snapshots{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        bool compaction{HB_DYNAMIC_CONFIG(craft_log_compaction_enabled)};
        ~restore() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = snapshots;
                s.craft_log_compaction_enabled = compaction;
            });
        }
    } const restore_settings;
    auto const set = [](bool snapshots, bool compaction) {
        HB_SETTINGS_FACTORY().modifiable_settings([snapshots, compaction](auto& s) {
            s.craft_snapshot_enabled = snapshots;
            s.craft_log_compaction_enabled = compaction;
        });
    };
    capped();
    set(/*snapshots=*/false, /*compaction=*/true);
    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(/*round=*/25, /*cut=*/9));
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->retention_cut(), 9);
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "snapshots off";
    set(/*snapshots=*/true, /*compaction=*/false);
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "the compaction off";
    set(/*snapshots=*/true, /*compaction=*/true);
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 6);
}

// A plan whose claim was dropped is claimed again only while no snapshot is pinned below it: the receiver goes on from
// the entry after the snapshot, which the log keeps until the pin goes.
TEST_F(CraftRetentionRoundTest, APlanClaimedAgainWaitsForASnapshotPinnedSince) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->drop_log_compaction(std::chrono::steady_clock::now());
    dev_->pin_retain(20 /* L */, 7 /* digest */, 3 /* W */);
    EXPECT_FALSE(dev_->claim_log_compaction()) << "a snapshot pinned below it since";
    dev_->unpin_retain(20, 7);
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/true);
}

// A leader elected mid-round takes a member named behind as still behind only on evidence: an index of its own
// leadership below `through`. One from before the election may be stale: the old leader may have sent it the Syncs.
TEST_F(CraftRetentionRoundTest, ALeaderElectedMidRoundCutsOnlyOnEvidenceAMemberIsStillBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->on_become_leader(); // an election, this member again: member 2's 17 is from before it
    proposer_.positions = {replied_at(1, 41), replied_at(2, 17)};
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "member 2's index isn't this leadership's";
    proposer_.positions = {replied_at(1, 41), replied_at(2, 18)};
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const cut = proposed_cut(n);
    ASSERT_TRUE(cut);
    EXPECT_EQ(cut->cut, 6);
}

// The leader always says it compacted before it cuts: elected mid-round, it may be one the round named behind, and it
// holds the Syncs now. Committing the round, it compacts for it.
TEST_F(CraftRetentionRoundTest, ALeaderSaysItCompactedBeforeItCuts) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(21, 6, {test_member_id(0)}));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(2), entry, 10));
    dev_->on_become_leader();
    proposer_.positions = {replied_at(1, 41), replied_at(2, 41)};
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty()) << "this member hasn't said it compacted";
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/true);
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    ASSERT_TRUE(proposed_ack(0));
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    auto const cut = proposed_cut(1);
    ASSERT_TRUE(cut);
    EXPECT_EQ(cut->cut, 6);
}

// A member named behind in a completed round that a snapshot brought past it says it compacted: it is no longer known
// behind, and while silent it keeps the next plan from being made.
TEST_F(CraftRetentionRoundTest, AMemberThatSaidItCompactedForACompletedRoundIsntKnownBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(2), entry, 10));
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 may be anywhere now";
}

// A newer round replaces the completed one before it completes: a member the completed round named behind stays known
// behind, so that a stale newer round is planned anew all the same.
TEST_F(CraftRetentionRoundTest, ACompletedRoundsMemberBehindOutlivesANewerRound) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/1};
    capped();
    auto const t0 = std::chrono::steady_clock::now();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    // Another leader's round, through the Sync at 22, which doesn't complete.
    commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 8, {test_member_id(2)}));
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/1);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{10}), 22) << "this member's part of it";
    dev_->log_compaction_done(22, /*done=*/true, t0 + std::chrono::seconds{10});
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{20})) << "replanned, compacted already";
    auto const n = proposer_.proposed.size();
    dev_->tend_retention(); // this member says it compacted for the newer round
    dev_->tend_retention(); // then proposes the plan
    ASSERT_GE(proposer_.proposed.size(), n + 2);
    bool replanned = false;
    for (auto i = n; i < proposer_.proposed.size(); ++i) {
        if (auto const round = proposed_round(i)) {
            replanned = true;
            EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});
        }
    }
    EXPECT_TRUE(replanned) << "member 2 is still known behind";
}

// After an election, a member that replies but whose index hasn't moved holds the plan: an index nudge moves it.
TEST_F(CraftRetentionRoundTest, AnUnmovedIndexHoldingThePlanIsNudged) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    proposer_.last_log = 22;
    dev_->on_become_leader();
    proposer_.positions = {replied_at(1, 23), replied_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction());
    EXPECT_TRUE(dev_->take_index_nudge());
}

// Past a cut, the reclaim still stops at this member's own durable commit, a snapshot receiver's W, the newest Sync and
// the cap, whichever is lowest.
TEST_F(CraftRetentionRoundTest, ACutStopsAtTheDurableFrontierAPinAndTheNewestSync) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 5);
    note_sync_mark(/*watermark=*/8, /*raft_idx=*/20);
    RetentionSettings const settings{/*slots=*/1, /*interval_s=*/0};
    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(/*round=*/25, /*cut=*/100));
    ASSERT_EQ(dev_->retention_cut(), 100);
    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 5) << "never past this member's own durable commit";

    dev_->pin_retain(100 /* L */, 7 /* digest */, 7 /* W */);
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 7) << "nor past a snapshot receiver's W";
    dev_->unpin_retain(100, 7);
    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 8) << "nor past the newest Sync";
    note_sync_mark(/*watermark=*/10, /*raft_idx=*/21);
    ASSERT_TRUE(keep_alive_with(*dev_, 0).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 9) << "nor past the cap: one slot kept below the tail at 10";
}

// A follower's compaction for a round counts as running while claimed, and as having run once done, a snapshot taken
// or not; dropped, it didn't run. It says it compacted only once a snapshot was taken.
TEST_F(CraftRetentionRoundTest, AFollowersRoundCompactionCountsAsRunWhileClaimed) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.leader = false;
    commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(21, 6, {test_member_id(2)}));
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    EXPECT_TRUE(dev_->log_compacted_past(20));
    EXPECT_FALSE(dev_->log_compacted_past(21));
    dev_->drop_log_compaction();
    EXPECT_FALSE(dev_->log_compacted_past(20)) << "dropped: it didn't run";
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/false);
    EXPECT_TRUE(dev_->log_compacted_past(20)) << "ran, no snapshot taken";
    dev_->tend_retention();
    EXPECT_TRUE(proposer_.proposed.empty()) << "not compacted: says nothing";
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
    dev_->log_compaction_done(21, /*done=*/true);
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(proposed_ack(0));
}

// With this log compacted for the next round already, nothing but the interval spaces the rounds: a round is planned
// at most once per interval.
TEST_F(CraftRetentionRoundTest, ARoundIsPlannedAtMostOncePerInterval) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/1};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    auto const t0 = std::chrono::steady_clock::now();
    dev_->log_compaction_done(22, /*done=*/true, t0 - std::chrono::seconds{10}); // compacted past the next round's
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/1);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    auto const n = proposer_.proposed.size();
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::milliseconds{500}));
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "within an interval of the last round";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{2})) << "planned, compacted for already";
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const round = proposed_round(n);
    ASSERT_TRUE(round);
    EXPECT_EQ(round->through, 22);
    EXPECT_EQ(round->behind, std::vector< craft::peer_id_t >{test_member_id(2)});
}

// A member a completed round named behind that pins a snapshot since is back, wherever its W: it is no longer known
// behind, and a plan made before isn't proposed.
TEST_F(CraftRetentionRoundTest, AMemberPinningASnapshotSinceACompletedRoundIsntKnownBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_EQ(dev_->claim_log_compaction(), 22) << "silent since the cut: known behind";
    dev_->log_compaction_done(22, /*done=*/true);
    commit_entry(CraftEntryType::RetainOwner, serialize_retain_owner(test_member_id(2), /*w=*/5));
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22)) << "a pin below the cut all the same";
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "member 2 may be anywhere now";
}

// A trusted index past `through` overrides the last completed round's: a member it named behind that is past the newer
// round's `through` now holds that round's cut until it says it compacted. Untrusted, the completed round's stands.
TEST_F(CraftRetentionRoundTest, ATrustedIndexOverridesTheLastCompletedRound) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    auto const newer =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 8, {test_member_id(2)}));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), newer, 10));
    EXPECT_EQ(dev_->claim_log_compaction(), 22);
    dev_->log_compaction_done(22, /*done=*/true);
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    ASSERT_TRUE(proposed_ack(n)) << "this member's part";

    proposer_.positions = {replied_at(1, 45), replied_at(2, 45)};
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n + 1) << "member 2 is past `through`: it holds the cut until it says so";
    proposer_.positions = {replied_at(1, 45), silent_at(2, 17)};
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 2);
    auto const cut = proposed_cut(n + 1);
    ASSERT_TRUE(cut);
    EXPECT_EQ(cut->cut, 8);
}

// A member named behind that pins a snapshot at or past the cut applied isn't recorded behind in the completed round,
// though its pin is released before the cut; nor is one that pinned before the round. The pin doesn't exempt it from
// saying it compacted: the snapshot may be from before `through`.
TEST_F(CraftRetentionRoundTest, AMemberPinningPastTheCutIsntRecordedBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    auto const pinned = commit_entry(CraftEntryType::RetainOwner, serialize_retain_owner(test_member_id(2), /*w=*/6));
    commit_entry(CraftEntryType::ReleaseOwner, serialize_release_owner(test_member_id(2), pinned));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    proposer_.positions = {replied_at(1, 40), replied_at(2, 40)};
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "past `through`, member 2 says it compacted first";
    proposer_.positions = {replied_at(1, 40), replied_at(2, 18)};
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 isn't recorded behind: it may be anywhere now";
}

// A pin committed before the round counts as one since.
TEST_F(CraftRetentionRoundTest, AMemberPinnedBeforeTheRoundIsntRecordedBehind) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    commit_entry(CraftEntryType::RetainOwner, serialize_retain_owner(test_member_id(2), /*w=*/6));
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 isn't recorded behind";
}

// The last completed round's record is the leadership's that cut: another member's may lack what cleared a member, and
// a new leadership, this member's own included, starts without one. A member silent since is then unplaced.
TEST_F(CraftRetentionRoundTest, TheRecordOfACompletedRoundIsTheLeadershipsOwn) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    EXPECT_TRUE(dev_->known_behind_for_test(test_member_id(2), 22));
    dev_->on_become_leader();
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22)) << "a new leadership";
    RetentionSettings::set(/*slots=*/2, /*interval_s=*/0);
    proposer_.positions = {replied_at(1, 40), silent_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "member 2 is unplaced";
}

// A follower applying the cut records nothing: once leading, it would exempt a member on a record that may lack what
// cleared it.
TEST_F(CraftRetentionRoundTest, AFollowerRecordsNoCompletedRound) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    proposer_.leader = false;
    auto const entry =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(21, 6, {test_member_id(2)}));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(0), entry, 10));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(entry, 6));
    ASSERT_EQ(dev_->retention_cut(), 6);
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22));
}

// Elected again, the notice not handled yet (on_become_leader() runs later, on a worker): the indexes recorded are the
// last leadership's, and no cut is proposed until it has run.
TEST_F(CraftRetentionRoundTest, ARoundWaitsForTheElectionNoticeToBeHandled) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->note_election();
    proposer_.positions = {replied_at(1, 41), replied_at(2, 18)};
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "the election isn't handled yet";
    dev_->on_become_leader();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "member 2's 18 is from before the election";
    proposer_.positions = {replied_at(1, 42), replied_at(2, 19)};
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    EXPECT_TRUE(proposed_cut(n));
}

// A member a completed round recorded behind that says it compacted for any round since, one a newer round replaced
// included, took part: it is no longer known behind.
TEST_F(CraftRetentionRoundTest, AnAckForAReplacedRoundClearsTheRecord) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    ASSERT_TRUE(dev_->known_behind_for_test(test_member_id(2), 22));
    auto const r2 = commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 8, {test_member_id(2)}));
    auto const r3 = commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 9, {test_member_id(2)}));
    ASSERT_EQ(dev_->retention_round_for_test(), r3);
    EXPECT_TRUE(dev_->known_behind_for_test(test_member_id(2), 22));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(2), r2, 10));
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22));
}

// A release that finds no pin (pruned, or released in an image a restart replays the log under) leaves its W unknown:
// the round under way doesn't record its owner behind.
TEST_F(CraftRetentionRoundTest, AReleaseWithNoPinKeepsTheOwnerUnrecorded) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::ReleaseOwner, serialize_release_owner(test_member_id(2), /*entry=*/5));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    proposer_.positions = {replied_at(1, 40), replied_at(2, 18)};
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6) << "member 2 still behind: the release doesn't exempt it";
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 21));
}

// A snapshot install forgets the last completed round's record, and a round it covers; a round after it is kept, and
// the member compacts for it and says so, as any member does.
TEST_F(CraftRetentionRoundTest, AnInstallDropsTheRecordAndACoveredRound) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry = leader_round();
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->tend_retention();
    ASSERT_EQ(dev_->retention_cut(), 6);
    auto const r2 = commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 8, {test_member_id(2)}));
    ASSERT_TRUE(dev_->known_behind_for_test(test_member_id(2), 22));
    proposer_.leader = false;
    auto const install = [this](int64_t idx) {
        auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, idx);
        ASSERT_TRUE(p) << p.error().message();
        craft_snapshot::snapshot_meta meta{.raft_idx = idx,
                                           .tuple = craft_snapshot::control_tuple{.data_watermark = -1}};
        ASSERT_TRUE(dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true));
    };
    install(r2 - 1);
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22)) << "the record is forgotten";
    EXPECT_EQ(dev_->retention_round_for_test(), r2) << "a round after the snapshot is kept";
    auto const n = proposer_.proposed.size();
    dev_->tend_retention();
    EXPECT_EQ(proposer_.proposed.size(), n) << "its log isn't compacted until NuRaft or the round does it";
    EXPECT_EQ(dev_->claim_log_compaction(), 22);
    dev_->log_compaction_done(22, /*done=*/true);
    dev_->tend_retention();
    ASSERT_EQ(proposer_.proposed.size(), n + 1);
    auto const ack = proposed_ack(n);
    ASSERT_TRUE(ack);
    EXPECT_EQ(ack->round, r2);

    auto const r3 = commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(22, 9, {test_member_id(2)}));
    install(r3);
    EXPECT_EQ(dev_->retention_round_for_test(), -1) << "a round the snapshot covers is dropped";
}

// A member elected before it applies an earlier leader's cut didn't place the members that cut passed: it records none.
TEST_F(CraftRetentionRoundTest, ALeaderRecordsOnlyACutItProposed) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    capped();
    auto const entry =
        commit_entry(CraftEntryType::CompactThrough, serialize_compact_through(21, 6, {test_member_id(2)}));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(0), entry, 10));
    commit_entry(CraftEntryType::LogCompacted, serialize_log_compacted(test_member_id(1), entry, 10));
    dev_->on_become_leader();
    commit_entry(CraftEntryType::RetentionCut, serialize_retention_cut(entry, 6));
    ASSERT_EQ(dev_->retention_cut(), 6);
    EXPECT_FALSE(dev_->known_behind_for_test(test_member_id(2), 22));
}

// Until an election's notice captures the members' indexes (one that found no device, at a reattach, leaves none), a
// leader plans no round: a late vote reply could make an old index look moved.
TEST_F(CraftRetentionRoundTest, NoRoundBeforeAnElectionsIndexesAreCaptured) {
    RetentionSettings const settings{/*slots=*/4, /*interval_s=*/0};
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 6);
    commit_sync(22, 10);
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    dev_->set_raft_proposer(&proposer_);
    proposer_.positions = {replied_at(1, 22), replied_at(2, 17)};
    EXPECT_FALSE(dev_->claim_log_compaction()) << "no election captured";
    dev_->on_become_leader();
    proposer_.positions = {replied_at(1, 23), replied_at(2, 18)};
    EXPECT_EQ(dev_->claim_log_compaction(), 21);
}

// ── a move's joiner and the reclaim (resync-plan step 1) ──

// Without the cap nothing compacts the log until a move asks: then the leader compacts it through its newest Sync,
// before the move adds its member, which then gets a snapshot. Not only past the reclaim: the reclaim goes on after
// the add, and a Sync the joiner would replay may name slots reclaimed by the time it asks. Once done the move goes
// on; a later move asks again, for the Syncs committed since.
// A member a move is adding gets its snapshot before the configuration naming it is in the log, so a pin round can't
// see it: the leader names it until the move is over or the member is in the configuration, and a round holds while
// one is outside the configuration it read. A new leadership keeps it: its move may have noted it already.
TEST_F(CraftRaftEntriesTest, AMembersJoiningIsNamedUntilItIsInTheConfigurationOrTheMoveIsOver) {
    auto const a = test_member_id(1);
    auto const b = test_member_id(2);
    auto const joiner = test_member_id(4);
    std::vector< craft::peer_id_t > const old_set{a, b};
    auto const now = [] { return std::chrono::steady_clock::now(); };

    EXPECT_FALSE(dev_->joining_outside(old_set, now()).has_value()) << "no move";
    dev_->note_joining(joiner);
    EXPECT_EQ(dev_->joining_outside(old_set, now()), joiner) << "added, not yet in the configuration";
    EXPECT_FALSE(dev_->joining_outside({a, b, joiner}, now()).has_value()) << "in the configuration: polled as one";
    EXPECT_FALSE(dev_->joining_outside(old_set, now()).has_value()) << "its join is done: no longer named";

    dev_->note_joining(joiner);
    dev_->on_become_leader();
    EXPECT_EQ(dev_->joining_outside(old_set, now()), joiner) << "noted before the leadership notice";
    dev_->forget_joiner(joiner);
    EXPECT_FALSE(dev_->joining_outside(old_set, now()).has_value()) << "the move is over";

    // Removed and added again while a pin round polled: the list it read before names the member, but the new move's
    // mark is newer than that read, so it isn't dropped, and the next read without the member still holds.
    auto const read_before = now();
    dev_->note_joining(joiner);
    EXPECT_FALSE(dev_->joining_outside({a, b, joiner}, read_before).has_value()) << "named by the older read";
    EXPECT_EQ(dev_->joining_outside(old_set, now()), joiner) << "the re-add's mark survived it";
}

TEST_F(CraftRaftEntriesTest, AMoveCompactsTheLogThroughItsNewestSyncBeforeItAddsItsMember) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 6);
    RetentionSettings const settings{/*slots=*/0, /*interval_s=*/60};
    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value());
    ASSERT_EQ(dev_->reclaimed_upto(), 6);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const joiner = test_member_id(4);

    EXPECT_FALSE(dev_->claim_log_compaction(t0).has_value()) << "no move asked";
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 21) << "the newest Sync";
    EXPECT_FALSE(dev_->claim_log_compaction(t0).has_value()) << "one claim at a time";
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner)) << "still running";
    dev_->log_compaction_done(21, /*done=*/false, t0);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner)) << "no snapshot was taken";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{59}).has_value()) << "an interval apart";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{60}), 21);
    dev_->log_compaction_done(21, /*done=*/true, t0 + std::chrono::seconds{60});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    EXPECT_TRUE(dev_->log_ready_for_joiner(test_member_id(5))) << "no Sync past the compaction";
    dev_->set_raft_proposer(nullptr);

    commit_sync(22, 10);
    proposer.positions = {replied_at(1, 22), replied_at(2, 22)};
    dev_->set_raft_proposer(&proposer);
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner)) << "done for it: the move isn't held again";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{120}).has_value()) << "nothing asked";
    EXPECT_FALSE(dev_->log_ready_for_joiner(test_member_id(6))) << "another move, past the new Sync";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{120}), 22);
    dev_->log_compaction_done(22, /*done=*/true, t0 + std::chrono::seconds{120});
    EXPECT_TRUE(dev_->log_ready_for_joiner(test_member_id(6)));
    dev_->set_raft_proposer(nullptr);
}

// The reclaim moves on after the move adds its member: a move that finds nothing reclaimed yet compacts too.
TEST_F(CraftRaftEntriesTest, AMoveCompactsBeforeAnyReclaimToo) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 6);
    ASSERT_LT(dev_->reclaimed_upto(), 0);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 20), replied_at(2, 20)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(dev_->log_ready_for_joiner(test_member_id(4)));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 20);
    dev_->log_compaction_done(20, /*done=*/true, t0);
    EXPECT_TRUE(dev_->log_ready_for_joiner(test_member_id(4)));
    dev_->set_raft_proposer(nullptr);
}

// A move that is over forgets its joiner, and so does a new leadership: the joiner added again, after Syncs the first
// compaction didn't reach, compacts again.
TEST_F(CraftRaftEntriesTest, AJoinerAddedAgainCompactsAgain) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 6);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 20), replied_at(2, 20)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 20);
    dev_->log_compaction_done(20, /*done=*/true, t0);
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);

    commit_sync(21, 8);
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    dev_->forget_joiner(test_member_id(5));
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner)) << "another member forgotten";
    dev_->forget_joiner(joiner);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner)) << "its move is over: added again, past Sync 21";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{60}), 21);
    dev_->log_compaction_done(21, /*done=*/true, t0 + std::chrono::seconds{60});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);

    commit_sync(22, 10);
    proposer.positions = {replied_at(1, 22), replied_at(2, 22)};
    dev_->set_raft_proposer(&proposer);
    dev_->on_become_leader();
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner)) << "a new leadership forgets it";
    dev_->set_raft_proposer(nullptr);
}

// A compaction's completion credits the joiner it was claimed for, under the leadership that claimed it: a move asking
// while it runs, after a newer Sync, compacts again; a new leadership meanwhile credits no one.
TEST_F(CraftRaftEntriesTest, ACompactionCreditsOnlyTheJoinerItWasClaimedFor) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 6);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 20), replied_at(2, 20)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const a = test_member_id(4);
    auto const b = test_member_id(5);
    EXPECT_FALSE(dev_->log_ready_for_joiner(a));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 20);
    dev_->set_raft_proposer(nullptr);

    commit_sync(21, 8);
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    EXPECT_FALSE(dev_->log_ready_for_joiner(b)) << "past Sync 21";
    dev_->log_compaction_done(20, /*done=*/true, t0);
    EXPECT_TRUE(dev_->log_ready_for_joiner(a)) << "the claim's joiner";
    EXPECT_FALSE(dev_->log_ready_for_joiner(b)) << "not through Sync 21";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{60}), 21) << "for b";
    dev_->on_become_leader();
    dev_->set_raft_proposer(nullptr);
    commit_sync(22, 10);
    proposer.positions = {replied_at(1, 22), replied_at(2, 22)};
    dev_->set_raft_proposer(&proposer);
    dev_->log_compaction_done(21, /*done=*/true, t0 + std::chrono::seconds{60});
    EXPECT_FALSE(dev_->log_ready_for_joiner(b)) << "claimed under the earlier leadership: not credited, past Sync 22";
    EXPECT_FALSE(dev_->log_ready_for_joiner(a)) << "the new leadership forgot it too";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{120}), 22);
    dev_->log_compaction_done(22, /*done=*/true, t0 + std::chrono::seconds{120});
    EXPECT_TRUE(dev_->log_ready_for_joiner(b)) << "claimed under this leadership";
    EXPECT_TRUE(dev_->log_ready_for_joiner(a)) << "no Sync past the compaction";
    dev_->set_raft_proposer(nullptr);
}

// The Syncs applied before a restart left no mark: a move after it compacts through the last entry applied then.
TEST_F(CraftRaftEntriesTest, AMoveAfterARestartCompactsThroughTheEntriesAppliedBeforeIt) {
    with_store();
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 6);
    auto const image = dev_->durable_state();
    ASSERT_EQ(image.last_applied_raft_idx, 21);

    restart(image, {});
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 21);
    dev_->log_compaction_done(21, /*done=*/true, t0);
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// A Sync the image held pending is queued again at the restart, and the log replay skips it, so it leaves no mark
// either: a move before the next Sync compacts through it too.
TEST_F(CraftRaftEntriesTest, AMoveAfterARestartCompactsThroughASyncTheImageHeldPending) {
    with_store();
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    auto image = dev_->durable_state();
    ASSERT_EQ(image.last_applied_raft_idx, 20);
    image.pending = {pending_sync(21, 3)};

    restart(image, {});
    ASSERT_FALSE(dev_->is_faulted());
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_EQ(dev_->claim_log_compaction(t0), 21) << "through the pending Sync, not only the last entry applied";
    dev_->log_compaction_done(21, /*done=*/true, t0);
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// A member behind the target that replied within the interval is replaying the log: the compaction waits for it. The
// joiner, also behind and replying once added, is not waited for.
TEST_F(CraftRaftEntriesTest, AMoveWaitsForAMemberReplayingTheLog) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 6);
    commit_sync(22, 10);
    RetentionSettings const settings{/*slots=*/0, /*interval_s=*/60};
    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value());
    MockCraftRaftProposer proposer;
    auto const joiner = test_member_id(4);
    proposer.positions = {replied_at(1, 22), replied_at(2, 17), replied_at(4, 0)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();

    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_FALSE(dev_->claim_log_compaction(t0).has_value()) << "member 2 is replaying";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{600}).has_value()) << "for as long as it does";
    proposer.positions = {replied_at(1, 22), replied_at(2, 22), replied_at(4, 0)};
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{601}), 22) << "past it, the joiner not waited for";
    dev_->log_compaction_done(22, /*done=*/true, t0 + std::chrono::seconds{601});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// Under steady writes the newest Sync moves at each try. A member replying a Sync behind it is waited for only up to
// the frontier the move began with; past it, the compaction goes through as far as that member, which then needs no
// snapshot.
TEST_F(CraftRaftEntriesTest, AMoveIsntHeldByAMemberASyncBehindUnderSteadyWrites) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 20), replied_at(2, 19)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_FALSE(dev_->claim_log_compaction(t0).has_value()) << "member 2 short of the frontier, Sync 20";
    dev_->set_raft_proposer(nullptr);

    commit_sync(21, 6);
    commit_sync(22, 8);
    proposer.positions = {replied_at(1, 22), replied_at(2, 21)};
    dev_->set_raft_proposer(&proposer);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner)) << "past Sync 22";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{1}), 21)
        << "member 2 past the frontier: through it, not waiting for Sync 22";
    dev_->log_compaction_done(21, /*done=*/true, t0 + std::chrono::seconds{1});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// An index of an earlier leadership doesn't count as past the frontier, though a late vote reply makes it look fresh:
// the member is waited for until an append from this leader moves it.
TEST_F(CraftRaftEntriesTest, AMovesFrontierCountsOnlyAnIndexOfThisLeadership) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 19), silent_at(2, 25)};
    proposer.last_log = 19;
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    dev_->on_become_leader();
    proposer.positions = {replied_at(1, 20), replied_at(2, 25)}; // member 1 takes appends, member 2's vote comes in
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{1}).has_value())
        << "member 2's 25 is of an earlier leadership: waited for";

    proposer.positions = {replied_at(1, 20), replied_at(2, 20)}; // an append from this leader moves it
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{2}), 20);
    dev_->log_compaction_done(20, /*done=*/true, t0 + std::chrono::seconds{2});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// The leadership notice may come after the members took nuraft's election entry: their indexes, recorded then, don't
// move on an idle partition, and count only once they do. The claim asks for an entry that moves them, once an
// interval at most.
TEST_F(CraftRaftEntriesTest, AMoveOnAnIdlePartitionAsksForAnEntryToMoveTheMembersIndexes) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 21), replied_at(2, 21)}; // past the election entry already
    proposer.last_log = 21;
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();
    dev_->on_become_leader();
    auto const joiner = test_member_id(4);
    EXPECT_FALSE(dev_->log_ready_for_joiner(joiner));
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{1}).has_value()) << "indexes not moved yet";
    EXPECT_TRUE(dev_->take_index_nudge());
    EXPECT_FALSE(dev_->take_index_nudge()) << "taken";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{2}).has_value());
    EXPECT_FALSE(dev_->take_index_nudge()) << "once an interval";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{62}).has_value());
    EXPECT_TRUE(dev_->take_index_nudge()) << "an interval later, again";

    proposer.positions = {replied_at(1, 22), replied_at(2, 22)}; // the entry moved them
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{63}), 20);
    EXPECT_FALSE(dev_->take_index_nudge());
    dev_->log_compaction_done(20, /*done=*/true, t0 + std::chrono::seconds{63});
    EXPECT_TRUE(dev_->log_ready_for_joiner(joiner));
    dev_->set_raft_proposer(nullptr);
}

// A member silent for the interval, once this member has led that long, isn't waited for: back, it is behind the log
// and gets a snapshot, which it needs anyway.
TEST_F(CraftRaftEntriesTest, AMoveDoesntWaitForASilentMemberPastTheInterval) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    commit_sync(20, 3);
    commit_sync(21, 6);
    commit_sync(22, 10);
    RetentionSettings const settings{/*slots=*/0, /*interval_s=*/60};
    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value());
    MockCraftRaftProposer proposer;
    proposer.positions = {replied_at(1, 22), silent_at(2, 17)};
    dev_->set_raft_proposer(&proposer);
    auto const t0 = std::chrono::steady_clock::now();

    EXPECT_FALSE(dev_->log_ready_for_joiner(test_member_id(4)));
    EXPECT_FALSE(dev_->claim_log_compaction(t0).has_value()) << "led for less than the interval";
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{59}).has_value());
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{60}), 22);
    dev_->drop_log_compaction(t0 + std::chrono::seconds{60});
    EXPECT_FALSE(dev_->claim_log_compaction(t0 + std::chrono::seconds{61}).has_value()) << "dropped: an interval later";
    EXPECT_EQ(dev_->claim_log_compaction(t0 + std::chrono::seconds{120}), 22);
    dev_->log_compaction_done(22, /*done=*/true, t0 + std::chrono::seconds{120});
    dev_->set_raft_proposer(nullptr);
}

// Each listener commit call is counted, with the RAFT index of the last one begun: a snapshot taken off the commit path
// checks that no call ran during its capture, and none had got past the snapshot's index (commit_calls()).
TEST_F(CraftRaftEntriesTest, ListenerCommitCallsAreCounted) {
    EXPECT_EQ(dev_->commit_calls(), (CraftReplDev::CommitCalls{.begun = 0, .ended = 0, .last_lsn = -1}));
    commit(7, make_header(CraftEntryType::ReleaseRetain), serialize_release_retain(40, 9));
    EXPECT_EQ(dev_->commit_calls(), (CraftReplDev::CommitCalls{.begun = 1, .ended = 1, .last_lsn = 7}));
}

// ── RetainFrom (resync.md 4.8) ──

std::vector< uint8_t > retain_header(CraftEntryType type) {
    CraftEntryHeader h{type};
    auto const* p = reinterpret_cast< uint8_t const* >(&h);
    return std::vector< uint8_t >(p, p + sizeof(h));
}

// A pin holds the reclaim floor at its W, whatever the client reports, until it is released.
TEST_F(CraftRaftEntriesTest, APinHoldsTheReclaimFloorUntilReleased) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    dev_->pin_retain(100 /* L */, 7 /* digest */, 4 /* W */);
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 4) << "a receiver replays everything above W";
    EXPECT_EQ(dev_->durable_state().retain_pins.size(), 1u);

    dev_->unpin_retain(100, 7);
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 10);
    EXPECT_TRUE(dev_->durable_state().retain_pins.empty());
}

// A pin that would keep more journal slots than craft_retain_max_slots is dropped: space is never traded for a
// transfer.
TEST_F(CraftRaftEntriesTest, APinPastItsSlotCapIsDropped) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(10, 0).has_value());
    auto const cap = HB_DYNAMIC_CONFIG(craft_retain_max_slots);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_retain_max_slots = 3; });
    dev_->pin_retain(100, 7, 2); // holds slots 3..10: 8 > 3
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 10);
    EXPECT_TRUE(dev_->retain_pins().empty());
    HB_SETTINGS_FACTORY().modifiable_settings([cap](auto& s) { s.craft_retain_max_slots = cap; });
}

// RetainFrom pins at commit (a member that had no device at pre-commit) and ReleaseRetain unpins; a RetainFrom rolled
// back unpins; both complete their proposals without the apply queue.
TEST_F(CraftRaftEntriesTest, RetainEntriesPinAndUnpin) {
    commit(50, retain_header(CraftEntryType::RetainFrom), serialize_retain_from(40, 9, 3));
    ASSERT_EQ(dev_->retain_pins().size(), 1u);
    EXPECT_EQ(dev_->retain_pins().front(), (CraftRetainPin{.raft_idx = 40, .digest = 9, .w = 3, .entry = 50}));
    commit(51, retain_header(CraftEntryType::RetainFrom), serialize_retain_from(40, 9, 3));
    EXPECT_EQ(dev_->retain_pins().size(), 1u) << "idempotent";
    commit(52, retain_header(CraftEntryType::ReleaseRetain), serialize_release_retain(40, 9));
    EXPECT_TRUE(dev_->retain_pins().empty());

    dev_->pin_retain(41, 1, 5, 53); // as pre-commit does
    auto const h = retain_header(CraftEntryType::RetainFrom);
    auto const k = serialize_retain_from(41, 1, 5);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_rollback(53, sisl::blob{h.data(), static_cast< uint32_t >(h.size())},
                                      sisl::blob{k.data(), static_cast< uint32_t >(k.size())}, ctx);
    EXPECT_TRUE(dev_->retain_pins().empty()) << "never committed: holds nothing";
}

// A member's own pin: taken by its first RetainOwner, a later one adds nothing while it holds; a ReleaseOwner naming an
// earlier entry leaves it, one naming its entry drops it, and a RetainOwner after that pins again. An appended
// RetainOwner holds its W until it commits or rolls back, and its rollback takes only its own; an owner leaving the
// group drops its pin.
TEST_F(CraftRaftEntriesTest, OwnerPinsTakeReleaseRollBackAndDrop) {
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const b = boost::uuids::string_generator()("b0010203-0405-0607-0809-0a0b0c0d0e0f");
    commit(60, retain_header(CraftEntryType::RetainOwner), serialize_retain_owner(a, 7));
    ASSERT_EQ(dev_->owner_pins(), (std::vector< CraftOwnerPin >{{.owner = a, .w = 7, .entry = 60}}));
    commit(61, retain_header(CraftEntryType::RetainOwner), serialize_retain_owner(a, 9));
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 9, .entry = 61})) << "a later one replaces it";
    commit(62, retain_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, 60));
    EXPECT_TRUE(dev_->owner_pin(a)) << "a release of an earlier entry leaves it";
    commit(63, retain_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, 61));
    EXPECT_FALSE(dev_->owner_pin(a));
    commit(64, retain_header(CraftEntryType::RetainOwner), serialize_retain_owner(a, 9));
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 9, .entry = 64})) << "pinned again";
    dev_->release_owner(a, 64, 65);

    dev_->pin_owner(a, 5, 70); // as pre-commit does
    dev_->pin_owner(a, 6, 71);
    auto const h = retain_header(CraftEntryType::RetainOwner);
    auto const k = serialize_retain_owner(a, 6);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_rollback(71, sisl::blob{h.data(), static_cast< uint32_t >(h.size())},
                                      sisl::blob{k.data(), static_cast< uint32_t >(k.size())}, ctx);
    EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 5, .entry = 70})) << "70's W still holds";
    dev_->release_owner(a, 70, 72);
    EXPECT_TRUE(dev_->owner_pin(a)) << "a release takes a committed pin only";
    dev_->raft_listener().on_rollback(70, sisl::blob{h.data(), static_cast< uint32_t >(h.size())},
                                      sisl::blob{k.data(), static_cast< uint32_t >(k.size())}, ctx);
    EXPECT_FALSE(dev_->owner_pin(a)) << "never committed: holds nothing";

    commit(80, retain_header(CraftEntryType::RetainOwner), serialize_retain_owner(b, 4));
    dev_->drop_owner_pin(b);
    EXPECT_TRUE(dev_->owner_pin(b)) << "the configuration unknown: kept";
    MockCraftRaftProposer proposer;
    proposer.members = 3; // b isn't one of them
    dev_->set_raft_proposer(&proposer);
    dev_->drop_owner_pin(b);
    EXPECT_TRUE(dev_->owner_pins().empty()) << "its owner left the group";
    dev_->set_raft_proposer(nullptr);
}

// A removal HomeStore's recovery replays, with the owner's rejoin after it: the configuration lists the owner again, so
// the pin its rejoin took, restored from the image, stays.
TEST_F(CraftRaftEntriesTest, AReplayedRemovalKeepsARejoinedOwnersPin) {
    MockCraftRaftProposer proposer;
    proposer.members = 3;
    dev_->set_raft_proposer(&proposer);
    auto const owner = test_member_id(2);
    commit(90, retain_header(CraftEntryType::RetainOwner), serialize_retain_owner(owner, 6)); // after its rejoin
    dev_->drop_owner_pin(owner);                                                              // removal 70, replayed
    EXPECT_EQ(dev_->owner_pin(owner), (CraftOwnerPin{.owner = owner, .w = 6, .entry = 90}));
    dev_->set_raft_proposer(nullptr);
}

// Which RetainOwner pins is decided at commit, in log order (the later of two): a member that appended (pre-committed)
// the later one first, or only the later one, holds the same pin as one that appended both in order, so the release its
// owner names takes it on every member. Appended, an entry holds its W on the reclaim floor and isn't in the image.
TEST_F(CraftRaftEntriesTest, OwnerPinsAreDecidedInLogOrder) {
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const h = retain_header(CraftEntryType::RetainOwner);
    int64_t base = 0; // each run's entries above the last's: a replay of one changes nothing
    auto const run = [&](std::vector< int64_t > const& appended) {
        base += 10;
        for (auto const e : appended)
            dev_->pin_owner(a, e - 65, base + e); // W 5 at 70, W 6 at 71
        if (!appended.empty()) {
            EXPECT_TRUE(dev_->owner_pin(a));
            EXPECT_FALSE(dev_->committed_owner_pin(a)) << "appended only: may still roll back";
            EXPECT_TRUE(dev_->durable_state().owner_pins.empty()) << "appended only: not in the image";
        }
        commit(base + 70, h, serialize_retain_owner(a, 5));
        commit(base + 71, h, serialize_retain_owner(a, 6));
        EXPECT_EQ(dev_->owner_pin(a), (CraftOwnerPin{.owner = a, .w = 6, .entry = base + 71}));
        EXPECT_EQ(dev_->durable_state().owner_pins, dev_->owner_pins());
        commit(base + 72, retain_header(CraftEntryType::ReleaseOwner), serialize_release_owner(a, base + 71));
        EXPECT_FALSE(dev_->owner_pin(a)) << "the release names the pin every member holds";
    };
    run({70, 71});
    run({71, 70});
    run({71});
    run({});
}

// An owner pin holds the reclaim floor at its W, whatever the client reports, until it is released, or until it holds
// more than craft_retain_max_slots journal slots: then it is dropped, as a transfer's pin is, and counted. One only
// appended is capped too.
TEST_F(CraftRaftEntriesTest, AnOwnerPinHoldsTheReclaimFloorUntilItsSlotCap) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    auto const a = boost::uuids::string_generator()("a0010203-0405-0607-0809-0a0b0c0d0e0f");
    auto const b = boost::uuids::string_generator()("b0010203-0405-0607-0809-0a0b0c0d0e0f");
    dev_->commit_owner_pin(a, 2 /* W */, 50);
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 2) << "within the cap: held";
    EXPECT_EQ(dev_->durable_state().owner_pins, dev_->owner_pins()) << "in the image";
    dev_->release_owner(a, 50, 55);
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 10) << "released: the reclaim goes on";

    auto const cap = HB_DYNAMIC_CONFIG(craft_retain_max_slots);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_retain_max_slots = 3; });
    dev_->commit_owner_pin(b, 2 /* W */, 60); // holds slots 3..10: 8 > 3
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_FALSE(dev_->owner_pin(b)) << "past the cap: dropped";
    EXPECT_TRUE(dev_->durable_state().owner_pins.empty()) << "and out of the image";
    EXPECT_EQ(dev_->metrics_sample().owner_pins_pruned, 1);

    // Only appended (its RetainOwner neither committed nor rolled back yet): capped alike.
    auto const c = boost::uuids::string_generator()("c0010203-0405-0607-0809-0a0b0c0d0e0f");
    dev_->pin_owner(c, 2 /* W */, 70);
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_FALSE(dev_->owner_pin(c)) << "appended past the cap: dropped";
    EXPECT_EQ(dev_->reclaimed_upto(), 10) << "nothing holds the floor";
    EXPECT_EQ(dev_->metrics_sample().owner_pins_pruned, 2);
    dev_->commit_owner_pin(c, 2, 70); // committing later: the pin it takes goes at the next prune
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    EXPECT_FALSE(dev_->owner_pin(c));
    EXPECT_EQ(dev_->metrics_sample().owner_pins_pruned, 3);
    HB_SETTINGS_FACTORY().modifiable_settings([cap](auto& s) { s.craft_retain_max_slots = cap; });
}

// A member still receiving whose own pin was dropped past the cap pins again at its commit, once that is past the W it
// lost: the slots above it are still worth holding.
TEST_F(CraftRaftEntriesTest, AnOwnerPinsAgainAfterItsPinIsDropped) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->mark_joiner()); // receiving until the client's swap point
    ASSERT_TRUE(dev_->snapshot_receiving());
    MockCraftRaftProposer proposer;
    dev_->set_raft_proposer(&proposer);
    auto const me = proposer.my_id();
    dev_->commit_owner_pin(me, 2 /* W */, 50);
    dev_->tend_own_pin();
    EXPECT_TRUE(proposer.proposed.empty()) << "pinned already";

    auto const cap = HB_DYNAMIC_CONFIG(craft_retain_max_slots);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_retain_max_slots = 3; });
    ASSERT_TRUE(keep_alive_with(*dev_, 20).has_value());
    ASSERT_FALSE(dev_->owner_pin(me)) << "past the cap: dropped";
    dev_->tend_own_pin();
    ASSERT_EQ(proposer.proposed.size(), 1u);
    auto const& [hdr, key] = proposer.proposed.front();
    EXPECT_EQ(craft_entry_type(sisl::blob{hdr.data(), static_cast< uint32_t >(hdr.size())}),
              CraftEntryType::RetainOwner);
    auto const r = parse_retain_owner(sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
    ASSERT_TRUE(r);
    EXPECT_EQ(r->owner, me);
    EXPECT_EQ(r->w, dev_->commit_lsn()) << "at its commit, past the W it lost";
    HB_SETTINGS_FACTORY().modifiable_settings([cap](auto& s) { s.craft_retain_max_slots = cap; });
    dev_->set_raft_proposer(nullptr);
}

// A RetainFrom's pin, taken at pre-commit, may be saved by a checkpoint before the entry rolls back. The rollback saves
// its removal at once: a restart restores the pins of the saved image, and the rolled-back entry won't release one.
TEST_F(CraftRaftEntriesTest, ARolledBackPinIsSavedGone) {
    auto* store = with_store();
    dev_->pin_retain(41, 1, 5, 53); // as pre-commit does
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()));
    ASSERT_TRUE(store->saved);
    ASSERT_EQ(store->saved->retain_pins.size(), 1u) << "saved by a checkpoint";
    auto const h = retain_header(CraftEntryType::RetainFrom);
    auto const k = serialize_retain_from(41, 1, 5);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_rollback(53, sisl::blob{h.data(), static_cast< uint32_t >(h.size())},
                                      sisl::blob{k.data(), static_cast< uint32_t >(k.size())}, ctx);
    EXPECT_TRUE(store->saved->retain_pins.empty()) << "the removal is saved";
}

// A snapshot pinned again by a newer round (a RetainFrom later in the log) keeps that pin through an older round's
// ReleaseRetain, whichever reaches this member first: the release takes only the pins taken before it. A rollback takes
// only its own entry's.
TEST_F(CraftRaftEntriesTest, AReleaseTakesOnlyThePinsTakenBeforeIt) {
    dev_->pin_retain(40, 9, 3, 70); // the newer round's pre-commit, ahead of the older release's commit
    commit(60, retain_header(CraftEntryType::ReleaseRetain), serialize_release_retain(40, 9));
    ASSERT_EQ(dev_->retain_pins().size(), 1u) << "an older round's release took a newer pin";
    EXPECT_EQ(dev_->retain_pins().front().entry, 70);

    auto const h = retain_header(CraftEntryType::RetainFrom);
    auto const k = serialize_retain_from(40, 9, 3);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_rollback(65, sisl::blob{h.data(), static_cast< uint32_t >(h.size())},
                                      sisl::blob{k.data(), static_cast< uint32_t >(k.size())}, ctx);
    EXPECT_EQ(dev_->retain_pins().size(), 1u) << "another entry's rollback took the pin";

    dev_->pin_retain(40, 9, 3, 50); // an older entry's pin comes late: the newer one stays
    EXPECT_EQ(dev_->retain_pins().front().entry, 70);
    commit(80, retain_header(CraftEntryType::ReleaseRetain), serialize_release_retain(40, 9));
    EXPECT_TRUE(dev_->retain_pins().empty()) << "released after it in the log";
}

// The pins in the durable image are held again after a restart.
TEST_F(CraftRaftEntriesTest, PinsSurviveARestart) {
    auto image = sample_state();
    image.retain_pins = {CraftRetainPin{.raft_idx = 40, .digest = 9, .w = 1}};
    restart(std::move(image), page_slots({2, 3})); // completes inline
    ASSERT_FALSE(dev_->is_recovering());
    ASSERT_EQ(dev_->retain_pins().size(), 1u);
    EXPECT_EQ(dev_->retain_pins().front().w, 1);
}

// Without a state store the journal is the only copy: never reclaimed.
TEST_F(CraftRaftEntriesTest, NoReclaimWithoutAStore) {
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2}, /*zeros=*/true);
    dev_->seed_lsns(2, {});
    ASSERT_TRUE(do_apply(2, 0).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 2).has_value());
    EXPECT_EQ(journal_->reclaim_calls, 0);
}

// The floor follows the frontier as persisted: one recorded in memory but not written yet doesn't count, until a later
// persist writes it -- which then reclaims.
TEST_F(CraftRaftEntriesTest, ReclaimWaitsForTheFrontierToBePersisted) {
    auto* store = with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {});
    store->fail_persist = true;
    ASSERT_TRUE(do_apply(5, 0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 5);
    ASSERT_TRUE(keep_alive_with(*dev_, 4).has_value());
    EXPECT_EQ(journal_->reclaim_calls, 0);

    store->fail_persist = false;
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->save_state()).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 4);
}

// A Sync's verdicts let the commit, a checkpoint and the client's committed prefix pass the slots they void while its
// apply waits in the queue; the apply then frees their blocks, read from the slots' journal records. Till then the
// reclaim stays below them.
TEST_F(CraftRaftEntriesTest, ReclaimWaitsForTheFreesOfAQueuedSync) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 3}, /*zeros=*/true);
    journal_->slots[2] = page_slot(2); // blocks the Sync frees
    dev_->seed_lsns(3, {});
    dev_->pause_apply();
    commit(5, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(3, 0, {2}));
    auto const c = homeblocks::detail::sync_get(dev_->commit_with(
        3, [](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
        [](lba_t, lba_t, std::vector< homestore::blk_id >&) { return ok(); }));
    ASSERT_TRUE(c.has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 3) << "the checkpoint the commit fires";
    ASSERT_TRUE(keep_alive_with(*dev_, 3).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "reclaimed a slot the queued Sync still frees";

    dev_->resume_apply();
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_EQ(dev_->reclaimed_upto(), 3);
}

// So does one queued again at a restart, past whose voided slots the restored frontier may be.
TEST_F(CraftRaftEntriesTest, ReclaimWaitsForTheFreesOfASyncQueuedAgainAtARestart) {
    auto image = sample_state();
    image.durable_commit_lsn = 3; // past slot 2, which the queued Sync voided
    image.empty_lsns = {2};
    image.sync_watermark = 3;
    image.pending = {pending_sync(10, 3, {2})};
    auto* store = with_store();
    store->saved = std::move(image);
    journal_->slots = page_slots({0, 1, 3}, /*zeros=*/true);
    journal_->slots[2] = page_slot(2); // blocks the Sync frees
    dev_->pause_apply();
    dev_->trigger_on_restart();
    ASSERT_FALSE(dev_->is_faulted());
    ASSERT_TRUE(keep_alive_with(*dev_, 3).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "reclaimed a slot the queued Sync still frees";

    dev_->resume_apply();
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_EQ(dev_->reclaimed_upto(), 3);
}

// A write an Empty verdict voids while it is journalled frees the blocks it holds: the verdict lets the commit and the
// reclaim pass the slot, so its journal record may be gone by the time the free runs.
TEST_F(CraftRaftEntriesTest, VoidedWriteFreesTheBlocksItHolds) {
    auto* store = with_store();
    journal_->on_write = [&](int64_t lsn) {
        dev_->seed_empty({lsn});
        store->hold = true; // the free waits behind the verdict's persist
    };
    std::optional< std::error_condition > failed;
    homeblocks::detail::detach(
        [](CraftReplDev& dev, std::optional< std::error_condition >& failed) -> sisl::async::task< void > {
            std::vector< uint8_t > buf(k_page_size, 1);
            sisl::sg_list data;
            data.size = k_page_size;
            data.iovs.push_back(iovec{buf.data(), buf.size()});
            auto const r = co_await dev.write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = -1},
                                              /*dlsn=*/0, /*addr=*/0, /*len=*/k_page_size, std::move(data));
            failed = r ? std::error_condition{} : r.error();
        }(*dev_, failed));
    ASSERT_FALSE(failed.has_value()) << "freed before the verdict was durable";
    journal_->slots.erase(0); // reclaimed meanwhile
    store->gate.complete(true);
    ASSERT_TRUE(failed.has_value());
    EXPECT_EQ(*failed, make_error_condition(volume_error::EMPTY_SLOT));
    EXPECT_EQ(journal_->free_data_calls, 1);
}

// ── stop (destroy, shutdown) ──

// A shutdown's stop waits out the apply in progress and leaves the queued entries unapplied, also those committed
// after it: HomeStore's last checkpoint saves them as pending, for the restart to apply.
TEST_F(CraftRaftEntriesTest, StopForAShutdownKeepsTheQueuedEntries) {
    auto* store = with_store();
    store->hold = true; // the first login's write-ahead persist waits at the gate
    commit(1, make_header(CraftEntryType::InternalLogin), make_internal_login_key(1, 1));
    commit(2, make_header(CraftEntryType::InternalLogin), make_internal_login_key(2, 2));
    bool stopped = false;
    homeblocks::detail::detach([](CraftReplDev& dev, bool& stopped) -> sisl::async::task< void > {
        (void)co_await dev.stop(true /* keep_queued */);
        stopped = true;
    }(*dev_, stopped));
    EXPECT_FALSE(stopped) << "the apply in progress wasn't waited out";
    store->gate.complete(true);
    EXPECT_TRUE(stopped);
    EXPECT_EQ(dev_->term(), 1u) << "a queued entry applied";

    commit(3, make_header(CraftEntryType::InternalLogin), make_internal_login_key(3, 3));
    EXPECT_EQ(dev_->term(), 1u) << "an entry committed after the stop applied";
    ASSERT_TRUE(homeblocks::detail::sync_get(persist()).has_value());
    std::vector< int64_t > pending;
    for (auto const& e : store->saved->pending)
        pending.push_back(e.raft_idx);
    EXPECT_EQ(pending, (std::vector< int64_t >{2, 3}));

    (void)homeblocks::detail::sync_get(dev_->stop_apply()); // empties the queue for the teardown's invariant check
}

// A stop waits out the journal reclaim in progress, and no reclaim runs after it.
TEST_F(CraftRaftEntriesTest, StopEndsTheJournalReclaim) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    journal_->hold_reclaim = true;
    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value()); // its reclaim to 6 waits at the gate
    ASSERT_EQ(journal_->reclaim_calls, 1);

    bool stopped = false;
    homeblocks::detail::detach([](CraftReplDev& dev, bool& stopped) -> sisl::async::task< void > {
        (void)co_await dev.stop(false /* keep_queued */);
        stopped = true;
    }(*dev_, stopped));
    EXPECT_FALSE(stopped) << "the reclaim in progress wasn't waited out";
    journal_->reclaim_gate.complete(true);
    EXPECT_TRUE(stopped);
    EXPECT_EQ(dev_->reclaimed_upto(), 6);

    ASSERT_TRUE(keep_alive_with(*dev_, 10).has_value());
    EXPECT_EQ(journal_->reclaim_calls, 1) << "a reclaim ran after the stop";
}

// A pin can't stop a reclaim that captured its floor before the pin came: until that reclaim ends, its target counts as
// reclaimed, both to this member's RetainFrom validation and to a fetch of a slot it will drop.
TEST_F(CraftRaftEntriesTest, AReclaimRunningPastAPinFailsItsValidation) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, /*zeros=*/true);
    dev_->seed_lsns(10, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/10, /*client_token=*/0).has_value());
    journal_->hold_reclaim = true;
    ASSERT_TRUE(keep_alive_with(*dev_, 6).has_value()); // its reclaim to 6 waits at the gate
    ASSERT_EQ(journal_->reclaim_calls, 1);

    dev_->pin_retain(100 /* L */, 7 /* digest */, 2 /* W */);
    auto const held = homeblocks::detail::sync_get(dev_->sources_hold_above(2, {}, 1000));
    ASSERT_TRUE(held.has_value());
    EXPECT_FALSE(*held) << "the running reclaim drops slot 3";
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({3})).has_value());
    dev_->seed_empty({3});
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({3})).has_value())
        << "an Empty slot being reclaimed is refused too: its answer would read as evidence of the floor";

    journal_->reclaim_gate.complete(true);
    EXPECT_EQ(dev_->reclaimed_upto(), 6);
    dev_->unpin_retain(100, 7);
}

// A partition faults with its reclaim floor raised and a checkpoint to retry: HomeBlocks' sweep neither reclaims its
// journal nor retries the checkpoint, and its shutdown forces none. The journal stays as the fault left it.
TEST_F(CraftRaftEntriesTest, AFaultedPartitionNeitherReclaimsNorCheckpoints) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 3);
    trigger_.flushed = false; // coalesced: the sweep would force it again
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->durable_state().durable_commit_lsn, 3);

    // The write raises the floor (to the persisted frontier, 3), then its journal write times out.
    journal_->fail_on_write = 6;
    journal_->write_error = std::errc::timed_out;
    auto const w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{.term = 0, .commit_lsn = -1, .all_committed_lsn = 5}, /*dlsn=*/6, /*addr=*/0,
                    /*len=*/k_page_size, sisl::sg_list{}));
    ASSERT_FALSE(w.has_value());
    ASSERT_TRUE(dev_->is_faulted());

    int const triggers = trigger_.call_count;
    dev_->expire_overdue();
    EXPECT_EQ(journal_->reclaim_calls, 0) << "the sweep reclaimed the journal";
    EXPECT_EQ(trigger_.call_count, triggers) << "the sweep retried the checkpoint";
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->stop(true /* keep_queued */)).has_value());
    EXPECT_EQ(trigger_.call_count, triggers) << "the shutdown forced a checkpoint";
}

// A backend that can't reclaim is asked once; a failed reclaim is tried again on the next trigger.
TEST_F(CraftRaftEntriesTest, ReclaimStopsWhenUnsupportedAndRetriesAfterAFailure) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 3}, /*zeros=*/true);
    dev_->seed_lsns(3, {});
    ASSERT_TRUE(do_apply(3, 0).has_value());

    journal_->fail_reclaim = true;
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), -1);
    journal_->fail_reclaim = false;
    ASSERT_TRUE(keep_alive_with(*dev_, 1).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1);

    journal_->reclaim_unsupported = true;
    int const calls = journal_->reclaim_calls;
    ASSERT_TRUE(keep_alive_with(*dev_, 2).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 3).has_value());
    EXPECT_EQ(journal_->reclaim_calls, calls + 1);
    EXPECT_EQ(dev_->reclaimed_upto(), 1);
}

// A peer's fetch of a reclaimed slot fails the whole batch: it was held here, and reporting it as not held could let a
// leader verdict a committed slot Empty. An Empty verdict there fails it too, so an answer always shows the slot is
// above the journal floor (a RetainFrom validation relies on it). Slots above the reclaim point are still served.
TEST_F(CraftRaftEntriesTest, FetchOfAReclaimedSlotFailsTheBatch) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {3});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 4).has_value());
    ASSERT_EQ(dev_->reclaimed_upto(), 4);

    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({2, 5})).has_value());
    auto const above = homeblocks::detail::sync_get(dev_->fetch_data({5}));
    ASSERT_TRUE(above.has_value());
    EXPECT_EQ(above->size(), 1u);
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({3})).has_value()) << "Empty, but reclaimed";
}

// ── catch-up runner: retry with backoff, ranged fetch (docs/craft/resync.md §4.3) ──────────────────────
//
// Catch-up runs off the apply queue. A pass that makes no progress is retried no earlier than its backoff, by
// HomeBlocks' 1 s timer (expire_overdue() -> retry_catch_up()), not by a timer of its own; these tests sweep it at
// chosen times.

result< FetchRangeResult > range_error() { return std::unexpected(std::make_error_condition(std::errc::io_error)); }

JournalSlot zero_slot(int64_t lsn) {
    return JournalSlot{.lsn = lsn,
                       .all_zeros = true,
                       .lba_off_bytes = static_cast< lba_t >(lsn) * k_page_size,
                       .len_bytes = k_page_size};
}

// A failed pass leaves a retry due a backoff later. The sweep runs it only once that time has come, and the retry
// fills the slot.
TEST_F(CraftRaftEntriesTest, CatchUpRetryIsSweptOnceItsBackoffHasPassed) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {range_error(), FetchRangeResult{.slots = {zero_slot(3)}}};
    auto const before = std::chrono::steady_clock::now();

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 1u);
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value());
    EXPECT_GE(*at - before, CraftReplDev::k_catch_up_min_backoff);
    EXPECT_FALSE(dev_->catch_up_running()); // waits as a time, not as a suspended runner
    EXPECT_TRUE(dev_->is_missing(3));

    retry_catch_up_at(*at - std::chrono::milliseconds{1});
    EXPECT_EQ(fetcher_.range_requests.size(), 1u) << "retried before its backoff";

    retry_catch_up_at(*at);
    EXPECT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
}

// expire_overdue() is what sweeps it.
TEST_F(CraftRaftEntriesTest, CatchUpRetryRunsFromTheTimerSweep) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {range_error(), FetchRangeResult{.slots = {zero_slot(3)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());

    dev_->end_catch_up_backoff();
    dev_->expire_overdue();

    EXPECT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(dev_->commit_lsn(), 3);
}

// Passes without progress back off from 100 ms, doubling to the 5 s cap; after k_catch_up_max_failed_passes the runner
// stops, with no retry pending, and the next SyncRSCommitLSN starts it again with a fresh budget.
TEST_F(CraftRaftEntriesTest, CatchUpBacksOffToTheCapThenStopsUntilTheNextSync) {
    dev_->set_peer_fetcher(&fetcher_);
    fetcher_.should_fail = true; // the default fetch_range delegates to the failing fetch_data
    dev_->seed_lsns(/*last_append=*/2, {});

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    std::vector< std::chrono::milliseconds > backoffs;
    while (auto const at = dev_->catch_up_retry_at()) {
        backoffs.push_back(next_catch_up_backoff());
        auto const before = std::chrono::steady_clock::now();
        retry_catch_up_at(*at);
        if (auto const next = dev_->catch_up_retry_at()) {
            EXPECT_GE(*next - before, backoffs.back()) << "retry " << backoffs.size() << " came early";
        }
    }

    EXPECT_EQ(fetcher_.range_requests.size(), static_cast< size_t >(CraftReplDev::k_catch_up_max_failed_passes));
    ASSERT_EQ(backoffs.size(), static_cast< size_t >(CraftReplDev::k_catch_up_max_failed_passes - 1));
    EXPECT_EQ(backoffs[0], CraftReplDev::k_catch_up_min_backoff * 2); // the second retry's: the first one's was 100 ms
    EXPECT_EQ(backoffs[1], CraftReplDev::k_catch_up_min_backoff * 4);
    EXPECT_EQ(backoffs.back(), CraftReplDev::k_catch_up_max_backoff); // capped
    EXPECT_FALSE(dev_->catch_up_running());
    dev_->end_catch_up_backoff();
    dev_->expire_overdue();
    EXPECT_EQ(fetcher_.range_requests.size(), static_cast< size_t >(CraftReplDev::k_catch_up_max_failed_passes))
        << "the timer restarted a runner that gave up";

    fetcher_.should_fail = false;
    fetcher_.response = {zero_slot(3)};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    EXPECT_EQ(fetcher_.range_requests.size(), static_cast< size_t >(CraftReplDev::k_catch_up_max_failed_passes) + 1);
    EXPECT_EQ(dev_->commit_lsn(), 3);
}

// A Sync applied during a backoff only raises the target: the pending retry takes it, so Syncs that keep committing
// while a peer is down don't cut the backoff short.
TEST_F(CraftRaftEntriesTest, ASyncDuringABackoffWaitsForTheRetry) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {range_error()};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value());

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_EQ(dev_->catch_up_retry_at(), at);

    retry_catch_up_at(*at);
    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{3, 5}}));
}

// draw_off_caller() declines only a message run inline, on the caller's thread before the delivery returns. One queued
// on the caller's own reactor (iomgr does so for another fiber of it) runs the task later: declining it would drop the
// runner while spawn() reported it started.
TEST(DrawOffCaller, AnInlineDeliveryIsDeclinedWithoutRunningTheTask) {
    int runs = 0;
    auto const task = std::make_shared< std::function< void() > >([&runs] { ++runs; });
    auto const inline_deliver = [](auto const& msg) {
        msg();
        return 1;
    };
    EXPECT_EQ(draw_off_caller(inline_deliver, task), SpawnDraw::ran_inline);
    EXPECT_EQ(runs, 0);
}

TEST(DrawOffCaller, ADeliveryQueuedOnTheCallersThreadRunsTheTask) {
    int runs = 0;
    auto const task = std::make_shared< std::function< void() > >([&runs] { ++runs; });
    std::vector< std::function< void() > > queue; // this thread's reactor queue, drained after the caller returns
    auto const queued_deliver = [&queue](auto const& msg) {
        queue.emplace_back(msg);
        return 1;
    };
    EXPECT_EQ(draw_off_caller(queued_deliver, task), SpawnDraw::delivered);
    EXPECT_EQ(runs, 0);
    for (auto& m : queue)
        m();
    EXPECT_EQ(runs, 1);
}

TEST(DrawOffCaller, ADeliveryToAnotherThreadRunsTheTask) {
    std::atomic< int > runs{0};
    auto const task = std::make_shared< std::function< void() > >([&runs] { ++runs; });
    std::thread other;
    auto const other_deliver = [&other](auto const& msg) {
        other = std::thread{msg};
        return 1;
    };
    EXPECT_EQ(draw_off_caller(other_deliver, task), SpawnDraw::delivered);
    other.join();
    EXPECT_EQ(runs.load(), 1);
}

TEST(DrawOffCaller, ADeliveryNobodyTookIsReported) {
    auto const task = std::make_shared< std::function< void() > >([] {});
    EXPECT_EQ(draw_off_caller([](auto const&) { return 0; }, task), SpawnDraw::not_taken);
}

// A runner the backend can't start off the caller's reactor isn't run there: a retry is due at once, without costing a
// failed pass, and the next sweep starts it.
TEST_F(CraftRaftEntriesTest, ARunnerTheBackendCantStartIsStartedByTheSweep) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3)}}};
    journal_->refused_spawns = 1;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());

    EXPECT_TRUE(fetcher_.range_requests.empty());
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value());
    EXPECT_EQ(next_catch_up_backoff(), CraftReplDev::k_catch_up_min_backoff);

    retry_catch_up_at(*at);

    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_EQ(dev_->commit_lsn(), 3);
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
}

// A snapshot install holds the catch-up runner: pausing the apply queue doesn't stop it, because it runs off the queue,
// and it would install fetched slots into a journal the install replaces. A retry due during the install waits, and
// runs once the install completes.
TEST_F(CraftRaftEntriesTest, ASnapshotInstallHoldsCatchUpUntilItCompletes) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.range_script = {range_error(), FetchRangeResult{.slots = {zero_slot(3), zero_slot(4)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value());

    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    retry_catch_up_at(*at);
    EXPECT_EQ(fetcher_.range_requests.size(), 1u) << "held: no pass during the install";

    // Control only: the snapshot's W is below this member's commit_lsn.
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100, .tuple = craft_snapshot::control_tuple{.data_watermark = 0, .sync_watermark = 4}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/0, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    auto const due = dev_->catch_up_retry_at();
    ASSERT_TRUE(due.has_value()) << "the retry is still due";
    retry_catch_up_at(*due);

    EXPECT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(dev_->commit_lsn(), 4);
}

// The snapshot carries the donor's logout: a member that missed the InternalLogout must not admit the logged-out client
// again.
TEST_F(CraftRaftEntriesTest, ASnapshotInstallTakesTheDonorsLogout) {
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    craft_snapshot::snapshot_meta meta{
        .raft_idx = 100,
        .tuple = craft_snapshot::control_tuple{
            .session_term = 5, .client_token = 9, .fence_term = 5, .logged_out_term = 5, .data_watermark = -1}};
    auto const st = dev_->complete_snapshot_install(meta, /*w_hi=*/-1, *p, /*control_only=*/true);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->logged_out_term(), 5u);
    EXPECT_TRUE(dev_->logged_out());
}

// Progress resets the backoff: a pass that fills some slots goes again at once for the rest.
TEST_F(CraftRaftEntriesTest, CatchUpProgressGoesAgainAtOnce) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {range_error(), FetchRangeResult{.slots = {zero_slot(3)}},
                             FetchRangeResult{.slots = {zero_slot(4)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    ASSERT_EQ(next_catch_up_backoff(), CraftReplDev::k_catch_up_min_backoff * 2);

    retry_catch_up_at(*dev_->catch_up_retry_at());

    EXPECT_EQ(fetcher_.range_requests.size(), 3u); // [3, 4], then [4, 4] straight after the progress
    EXPECT_EQ(dev_->commit_lsn(), 4);
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
    EXPECT_EQ(next_catch_up_backoff(), CraftReplDev::k_catch_up_min_backoff);
}

// A slow peer holds back no apply: the Sync's proposal completes and a login queued behind it applies while its
// catch-up is still waiting for the peer, which then fills the slots in the login's session.
TEST_F(CraftRaftEntriesTest, ASlowPeerDoesNotHoldTheApplyQueue) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.response = {zero_slot(3), zero_slot(4), zero_slot(5)};
    commit(1, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(5, 0, {}));
    auto const login_ctx = make_test_proposal_ctx();
    auto login_hdr = make_header(CraftEntryType::InternalLogin);
    auto login_key = make_internal_login_key(/*client_token=*/7, /*term=*/5, /*rs_commit_lsn=*/5);
    dev_->raft_listener().on_commit(2, as_blob(login_hdr), as_blob(login_key), {}, login_ctx);

    EXPECT_TRUE(dev_->catch_up_running());
    auto const login = take_test_proposal_outcome(login_ctx);
    ASSERT_TRUE(login.has_value());
    EXPECT_TRUE(login->has_value());
    EXPECT_EQ(dev_->term(), 5u);
    EXPECT_EQ(dev_->commit_lsn(), 2);

    fetcher_.range_gate.complete(true);

    EXPECT_FALSE(dev_->catch_up_running());
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), 5);
}

// A Sync that raises the target while a pass is failing isn't lost when that pass gives up: the runner goes on for it
// with a fresh budget.
TEST_F(CraftRaftEntriesTest, CatchUpKeepsATargetRaisedDuringAFailedPass) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.range_script = {range_error(), range_error()};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value()); // the apply doesn't wait for the peer
    ASSERT_EQ(fetcher_.range_requests.size(), 1u);
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/6, /*client_token=*/0).has_value());
    EXPECT_EQ(fetcher_.range_requests.size(), 1u); // the active runner owns the raised target

    fetcher_.range_gate.complete(true);

    // The raised target gets a fresh failed-pass budget, but its fetch waits out the backoff, not reset either: a
    // peer that is down isn't asked again at once each time a Sync commits.
    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_EQ(failed_catch_up_passes(), 1);
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value());
    EXPECT_EQ(next_catch_up_backoff(), CraftReplDev::k_catch_up_min_backoff * 2);

    retry_catch_up_at(*at);

    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{3, 6}}));
    EXPECT_EQ(failed_catch_up_passes(), 2);
    EXPECT_EQ(next_catch_up_backoff(), CraftReplDev::k_catch_up_min_backoff * 4);
}

// stop_apply() waits for a runner in progress, and a retry pending when it stops never runs.
TEST_F(CraftRaftEntriesTest, StopWaitsForTheCatchUpRunnerAndDropsAPendingRetry) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.range_script = {range_error()};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    bool stopped = false;
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool& done) -> async_status {
        auto r = co_await dev->stop_apply();
        done = true;
        co_return r;
    }(dev_, stopped));
    EXPECT_FALSE(stopped) << "stopped with the runner still fetching";

    fetcher_.range_gate.complete(true);

    EXPECT_TRUE(stopped);
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
    retry_catch_up_at(std::chrono::steady_clock::now() + std::chrono::hours{1});
    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
}

// A faulted partition retries nothing.
TEST_F(CraftRaftEntriesTest, AFaultedPartitionDoesNotRetryCatchUp) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {range_error()};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());

    fault();
    retry_catch_up_at(std::chrono::steady_clock::now() + std::chrono::hours{1});

    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_FALSE(dev_->catch_up_running());
}

// A transport that throws costs a pass, not the runner: it is retried like a failed fetch, and the partition stays up.
TEST_F(CraftRaftEntriesTest, CatchUpPassThatThrowsIsRetried) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.should_throw = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    EXPECT_FALSE(dev_->is_faulted());
    EXPECT_FALSE(dev_->catch_up_running());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());

    fetcher_.should_throw = false;
    fetcher_.response = {zero_slot(3)};
    retry_catch_up_at(*dev_->catch_up_retry_at());
    EXPECT_EQ(dev_->commit_lsn(), 3);
}

// A fill whose journal write times out faults the partition, as write() does, and ends the runner.
// The apply that started the runner then fails, and indexes nothing: not even the fill made before the fault, because
// the index must stay as the fault left it.
TEST_F(CraftRaftEntriesTest, CatchUpFillThatTimesOutFaults) {
    std::vector< lba_t > unmapped;
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&unmapped](lba_t s, lba_t e, std::vector< homestore::blk_id >&) {
                             for (lba_t l = s; l <= e; ++l)
                                 unmapped.push_back(l);
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.response = {zero_slot(3), zero_slot(4)};
    journal_->fail_on_write = 4;
    journal_->write_error = std::errc::timed_out;

    auto const r = do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_TRUE(unmapped.empty()) << "the fill made before the fault was indexed";
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_FALSE(dev_->catch_up_running());
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
}

// The responder's continuation (`next`) is followed until the request is covered.
TEST_F(CraftRaftEntriesTest, CatchUpFollowsTheContinuation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3)}, .next = 4},
                             FetchRangeResult{.slots = {zero_slot(4), zero_slot(5)}, .next = -1}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[0], (std::vector< LsnRange >{{3, 5}}));
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{4, 5}}));
    EXPECT_EQ(dev_->commit_lsn(), 5);
}

// Each request is bounded by the slot limit.
TEST_F(CraftRaftEntriesTest, CatchUpChunksRequestsByMaxSlots) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_catch_up_chunk(/*max_bytes=*/1 << 20, /*max_slots=*/2);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3), zero_slot(4)}},
                             FetchRangeResult{.slots = {zero_slot(5), zero_slot(6)}},
                             FetchRangeResult{.slots = {zero_slot(7)}}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/7, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 3u);
    EXPECT_EQ(fetcher_.range_requests[0], (std::vector< LsnRange >{{3, 4}}));
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{5, 6}}));
    EXPECT_EQ(fetcher_.range_requests[2], (std::vector< LsnRange >{{7, 7}}));
    EXPECT_EQ(dev_->commit_lsn(), 7);
}

// Non-contiguous missing slots become separate ranges in one request.
TEST_F(CraftRaftEntriesTest, CatchUpSendsMissingSlotsAsRanges) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/8, {2, 3, 6});
    fetcher_.response = {zero_slot(2), zero_slot(3), zero_slot(6)};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/8, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_EQ(fetcher_.range_requests[0], (std::vector< LsnRange >{{2, 3}, {6, 6}}));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// A response with a slot at or after its own `next` is rejected whole.
TEST_F(CraftRaftEntriesTest, CatchUpRejectsResponsePastItsContinuation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3), zero_slot(5)}, .next = 4}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());

    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->catch_up_retry_at().has_value()); // an ordinary failed pass
}

// A responder that reports no progress (an empty response, its continuation at the start) isn't looped on.
TEST_F(CraftRaftEntriesTest, CatchUpAbandonsABatchThatMakesNoProgress) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {}, .next = 3}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());

    EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->catch_up_retry_at().has_value());
}

// Slots a responder reports reclaimed are left for baseline recovery: no retry and no backoff for them, while the
// recoverable part of the range continues.
TEST_F(CraftRaftEntriesTest, CatchUpLeavesReclaimedSlotsForBaseline) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {}, .next = -1, .reclaimed_below = 5},
                             FetchRangeResult{.slots = {zero_slot(5), zero_slot(6)}, .next = -1}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/6, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{5, 6}}));
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
    EXPECT_FALSE(dev_->catch_up_running());
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_missing(4));
    EXPECT_FALSE(dev_->is_missing(5));
    EXPECT_FALSE(dev_->is_missing(6));
}

// A responder's floor below every slot still missing strands nothing: the slots under it were filled while the
// request was out.
TEST_F(CraftRaftEntriesTest, CatchUpIgnoresAFloorBelowItsOwnHoles) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.on_range = [this] { dev_->seed_commit_lsn(4); };
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(5), zero_slot(6)}, .next = -1, .reclaimed_below = 5}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/6, /*client_token=*/0).has_value());

    EXPECT_EQ(dev_->metrics_sample().catch_up_reclaimed_below, -1);
    EXPECT_FALSE(dev_->is_missing(5));
    EXPECT_FALSE(dev_->is_missing(6));
}

// A response that fails validation changes nothing, not even the retention floor it reports: the slots stay in the
// retry's request.
TEST_F(CraftRaftEntriesTest, CatchUpIgnoresTheRetentionFloorOfARejectedResponse) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    // Slot 5 lies past `next` = 4: invalid, so its reclaimed_below must not be recorded.
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3), zero_slot(5)}, .next = 4, .reclaimed_below = 6},
                             FetchRangeResult{.slots = {zero_slot(3), zero_slot(4), zero_slot(5)}, .next = -1}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value()); // an ordinary failed pass
    retry_catch_up_at(*dev_->catch_up_retry_at());

    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{3, 5}}));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// A retention floor above the request (past one beyond its last dLSN) is rejected with the response: recorded, it would
// set aside for a baseline missing slots this request never asked about.
TEST_F(CraftRaftEntriesTest, CatchUpRejectsARetentionFloorAboveTheRequest) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {}, .next = -1, .reclaimed_below = 7},
                             FetchRangeResult{.slots = {}, .next = -1, .reclaimed_below = -2},
                             FetchRangeResult{.slots = {zero_slot(3), zero_slot(4), zero_slot(5)}, .next = -1}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    for (int i = 0; i < 2; ++i) {
        auto const at = dev_->catch_up_retry_at();
        ASSERT_TRUE(at.has_value()) << "response " << i << " wasn't rejected as an ordinary failed pass";
        retry_catch_up_at(*at);
    }

    ASSERT_EQ(fetcher_.range_requests.size(), 3u);
    EXPECT_EQ(fetcher_.range_requests[2], (std::vector< LsnRange >{{3, 5}}));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// A zero slot limit is clamped to one, so catch-up still makes progress instead of building empty requests forever.
TEST_F(CraftRaftEntriesTest, CatchUpClampsAZeroSlotLimit) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_catch_up_chunk(/*max_bytes=*/0, /*max_slots=*/0);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3)}, .next = -1},
                             FetchRangeResult{.slots = {zero_slot(4)}, .next = -1}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());

    ASSERT_EQ(fetcher_.range_requests.size(), 2u);
    EXPECT_EQ(fetcher_.range_requests[0], (std::vector< LsnRange >{{3, 3}}));
    EXPECT_EQ(fetcher_.range_requests[1], (std::vector< LsnRange >{{4, 4}}));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// A slot an in-flight client write still owns isn't resolved: counted as progress, a peer that keeps returning it would
// drive the runner around with no backoff. Once the write is done, the slot counts as resolved.
TEST_F(CraftRaftEntriesTest, CatchUpSlotOwnedByAClientWriteIsNotProgress) {
    dev_->seed_lsns(/*last_append=*/5, {3});
    dev_->seed_in_flight(3);

    auto r = install(zero_slot(3));
    ASSERT_TRUE(r.has_value());
    EXPECT_FALSE(*r);
    EXPECT_FALSE(journal_->has_slot(3));

    dev_->release_in_flight(3);
    r = install(zero_slot(3));
    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(*r);
    EXPECT_FALSE(dev_->is_missing(3));
}

// The callee: a ranged fetch serves around the journal reclaim point instead of failing, and reports it, so the
// requester keeps the rest of its request and leaves the reclaimed part to a baseline.
TEST_F(CraftRaftEntriesTest, FetchRangeReportsTheReclaimPointAndServesAboveIt) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {3});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 4).has_value());
    ASSERT_EQ(dev_->reclaimed_upto(), 4);

    auto const r = homeblocks::detail::sync_get(dev_->fetch_range({{2, 5}}, /*max_bytes=*/1 << 20));

    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(r->slots.size(), 1u);
    EXPECT_EQ(r->slots[0].lsn, 5);
    EXPECT_EQ(r->next, -1);
    EXPECT_EQ(r->reclaimed_below, 5);
}

// The reported floor is capped at one past the request: a requester rejects a floor above its request, so a request
// wholly below a reclaim point further on would otherwise fail every time and never reach the slots above it.
TEST_F(CraftRaftEntriesTest, FetchRangeCapsTheReportedReclaimPointAtTheRequest) {
    with_store();
    dev_->set_checkpoint_trigger(std::ref(trigger_));
    dev_->set_checkpoint_lsn_interval(1);
    journal_->slots = page_slots({0, 1, 2, 4, 5}, /*zeros=*/true);
    dev_->seed_lsns(5, {3});
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0, /*empty_slots=*/{3}).has_value());
    ASSERT_TRUE(keep_alive_with(*dev_, 4).has_value());
    ASSERT_EQ(dev_->reclaimed_upto(), 4);

    auto const r = homeblocks::detail::sync_get(dev_->fetch_range({{1, 2}}, /*max_bytes=*/1 << 20));

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->slots.empty());
    EXPECT_EQ(r->next, -1);
    EXPECT_EQ(r->reclaimed_below, 3);
}

// A partition that faults during the scan serves nothing, not even the prefix read before the fault: its slots are no
// longer evidence, as fetch_data() refuses them.
TEST_F(CraftRaftEntriesTest, FetchRangeFailsIfThePartitionFaultsDuringTheScan) {
    journal_->slots = page_slots({2, 3, 4}, /*zeros=*/true);
    dev_->seed_lsns(4, {});
    journal_->hold_read = true; // the read of slot 2
    std::optional< result< FetchRangeResult > > r;
    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, std::optional< result< FetchRangeResult > >& out) -> async_status {
            out = co_await dev->fetch_range({{2, 4}}, /*max_bytes=*/1 << 20);
            co_return ok();
        }(dev_, r));
    ASSERT_FALSE(r.has_value());

    fault();
    journal_->read_gate.complete(true);

    ASSERT_TRUE(r.has_value());
    ASSERT_FALSE(r->has_value());
    EXPECT_EQ(r->error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// ── review of d360f8d ──

// A `next` outside the request is rejected with the rest of the response, its retention floor included: trimming the
// request to it would skip slots, and the floor would exclude them from this run's retries.
TEST_F(CraftRaftEntriesTest, CatchUpRejectsAContinuationOutsideTheRequest) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.range_script = {FetchRangeResult{.slots = {}, .next = 2, .reclaimed_below = 6},
                             FetchRangeResult{.slots = {}, .next = 9, .reclaimed_below = 6},
                             FetchRangeResult{.slots = {}, .next = -5},
                             FetchRangeResult{.slots = {zero_slot(3), zero_slot(4), zero_slot(5)}}};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    for (int i = 0; i < 3; ++i) {
        auto const at = dev_->catch_up_retry_at();
        ASSERT_TRUE(at.has_value()) << "response " << i << " wasn't rejected as an ordinary failed pass";
        retry_catch_up_at(*at);
    }

    ASSERT_EQ(fetcher_.range_requests.size(), 4u);
    for (auto const& req : fetcher_.range_requests)
        EXPECT_EQ(req, (std::vector< LsnRange >{{3, 5}}));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// A fetched slot's payload is what the requester journals: the bytes reach alloc_write_data().
TEST_F(CraftRaftEntriesTest, CatchUpJournalsTheFetchedPayload) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    std::vector< uint8_t > payload(k_page_size, 'q');
    JournalSlot slot = page_slot(3);
    slot.data = sisl::sg_list{.size = k_page_size, .iovs = {iovec{payload.data(), k_page_size}}};
    seal_payload(slot);
    fetcher_.response = {slot};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());

    ASSERT_EQ(journal_->stored.size(), 1u);
    EXPECT_EQ(journal_->stored[0], std::vector< uint8_t >(k_page_size, 'q'));
    EXPECT_TRUE(journal_->has_slot(3));
}

// ── serving a slot's bytes (resync.md §4.3, "Payload transfer") ──

// A journalled data slot is served with its bytes, read through its own record's blocks: while the record is in the
// journal, its superseded blocks are held, so they are still its own.
TEST_F(CraftRaftEntriesTest, AFetchServesADataSlotsBytes) {
    with_store();
    journal_->slots = page_slots({0, 1});
    dev_->seed_lsns(1, {});
    journal_->read_fill = 'z';

    auto const f = homeblocks::detail::sync_get(dev_->fetch_data({1}));
    ASSERT_TRUE(f.has_value()) << f.error().message();
    ASSERT_EQ(f->size(), 1u);
    auto const& slot = f->front();
    ASSERT_EQ(slot.data.size, k_page_size);
    ASSERT_TRUE(slot.owned_data);
    EXPECT_EQ(*slot.owned_data, std::vector< uint8_t >(k_page_size, 'z'));
}

// Its bytes aren't served where its blocks may belong to another slot: without a store (superseded blocks go at once),
// at or below where holding started (older code freed them earlier), or once the slot stops being servable during the
// read (an Empty verdict, here), as every free of its blocks follows that.
TEST_F(CraftRaftEntriesTest, AFetchServesNoBytesWhereTheBlocksMayBeAnotherSlots) {
    // A journal record holds no bytes (read_slot() never returns any): only fill_payload() can add them.
    auto const records = [] {
        auto slots = page_slots({0, 1, 2});
        for (auto& [_, slot] : slots)
            slot.data = {};
        return slots;
    };
    journal_->slots = records();
    dev_->seed_lsns(2, {});
    journal_->read_fill = 'z';
    auto const served = [this](int64_t lsn) {
        auto const f = homeblocks::detail::sync_get(dev_->fetch_data({lsn}));
        EXPECT_TRUE(f.has_value());
        EXPECT_EQ(f->size(), 1u);
        return f->front().data.size != 0;
    };
    EXPECT_FALSE(served(1)) << "without a store";

    auto image = sample_state();
    image.empty_lsns.clear();
    image.sync_watermark = -1;
    image.durable_commit_lsn = -1;
    image.hold_superseded_from = 1;
    restart(image, records()); // a fresh journal mock
    journal_->read_fill = 'z';
    EXPECT_FALSE(served(1)) << "at or below hold_superseded_from";
    EXPECT_TRUE(served(2));

    journal_->on_read = [this] { dev_->mark_empty_for_test(2); };
    EXPECT_FALSE(served(2)) << "verdicted Empty during the read";
}

// The requester checks a fetched data slot's bytes against its checksums: bytes that don't match are left out, the
// slot stays missing.
TEST_F(CraftRaftEntriesTest, CatchUpRefusesBytesThatDontMatchTheirChecksums) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    std::vector< uint8_t > payload(k_page_size, 'q');
    JournalSlot slot = page_slot(3);
    slot.data = sisl::sg_list{.size = k_page_size, .iovs = {iovec{payload.data(), k_page_size}}};
    seal_payload(slot);
    payload[17] = 'r'; // changed after its checksums were taken
    fetcher_.response = {slot};

    (void)do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    EXPECT_TRUE(journal_->stored.empty());
    EXPECT_FALSE(journal_->has_slot(3));
}

// A fetched data slot without its payload (a responder that serves only the journal record, as fetch_data() does for
// a slot whose blocks may be another's, or a short one) is refused: never journalled, left missing, and commit_lsn
// stops below it.
TEST_F(CraftRaftEntriesTest, CatchUpRefusesADataSlotWithoutItsPayload) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.send_payload = false; // a responder that serves the journal record only
    JournalSlot bare = page_slot(3);
    bare.data = sisl::sg_list{};
    std::vector< uint8_t > half(k_page_size / 2, 'q');
    JournalSlot shortened = page_slot(4);
    shortened.data = sisl::sg_list{.size = k_page_size / 2, .iovs = {iovec{half.data(), k_page_size / 2}}};
    fetcher_.response = {bare, shortened};

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());

    EXPECT_TRUE(journal_->stored.empty());
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_EQ(dev_->missing_count(), 2u);
    EXPECT_EQ(dev_->commit_lsn(), 2);
}

// Anything an index callback throws, not only a std::exception, faults the partition and ends the runner: one that
// escaped would leave catch_up_running_ set, so no catch-up would start again and stop() would wait forever.
TEST_F(CraftRaftEntriesTest, CatchUpAdvanceThatThrowsANonStandardExceptionFaults) {
    auto const throws = [](auto&&...) -> status { throw 42; };
    dev_->use_test_index(throws, throws);
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.response = {zero_slot(3)};

    auto const r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    EXPECT_FALSE(r.has_value());
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_FALSE(dev_->catch_up_running());
    bool stopped = false;
    homeblocks::detail::detach([](CraftReplDev& dev, bool& stopped) -> sisl::async::task< void > {
        (void)co_await dev.stop_apply();
        stopped = true;
    }(*dev_, stopped));
    EXPECT_TRUE(stopped);
}

// A stop during a fetch lets no further request start, neither the next batch nor a continuation.
TEST_F(CraftRaftEntriesTest, StopDuringACatchUpPassStartsNoFurtherRequest) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_catch_up_chunk(/*max_bytes=*/1 << 20, /*max_slots=*/1);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3)}}, FetchRangeResult{.slots = {zero_slot(4)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    bool stopped = false;
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool& done) -> async_status {
        auto r = co_await dev->stop_apply();
        done = true;
        co_return r;
    }(dev_, stopped));
    ASSERT_FALSE(stopped);

    fetcher_.range_gate.complete(true);

    EXPECT_TRUE(stopped);
    EXPECT_EQ(fetcher_.range_requests.size(), 1u) << "a request started after the stop";
    EXPECT_TRUE(dev_->is_missing(4));
}

// A stop while a response is in flight installs none of the batch it returns: a batch can be thousands of slots, each a
// journal write, and the stop must not wait for them.
TEST_F(CraftRaftEntriesTest, StopDuringAFetchInstallsNoneOfItsBatch) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3), zero_slot(4)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    bool stopped = false;
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool& done) -> async_status {
        auto r = co_await dev->stop_apply();
        done = true;
        co_return r;
    }(dev_, stopped));
    ASSERT_FALSE(stopped);

    fetcher_.range_gate.complete(true);

    EXPECT_TRUE(stopped);
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_missing(4));
}

// A fault during a fill's journal write (a login whose persist failed, say) leaves the slot missing and unpublished,
// though journalled: a faulted partition's state stays as the fault left it.
TEST_F(CraftRaftEntriesTest, CatchUpFillFaultedDuringItsJournalWriteIsNotPublished) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.response = {zero_slot(3)};
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 3) fault();
    };

    auto const r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    EXPECT_FALSE(r.has_value());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(dev_->catch_up_running());
}

// A target raised during a backoff gets a fresh failed-pass budget, as one raised during a pass does, but not a shorter
// backoff: the runner doesn't give up on the new target after a single further failure.
TEST_F(CraftRaftEntriesTest, ATargetRaisedDuringABackoffGetsAFreshBudget) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.should_fail = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
    for (int i = 1; i < CraftReplDev::k_catch_up_max_failed_passes - 1; ++i) {
        auto const at = dev_->catch_up_retry_at();
        ASSERT_TRUE(at.has_value()) << "pass " << i;
        retry_catch_up_at(*at);
    }
    ASSERT_EQ(failed_catch_up_passes(), CraftReplDev::k_catch_up_max_failed_passes - 1);
    auto const due = dev_->catch_up_retry_at();
    ASSERT_TRUE(due.has_value());

    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());

    EXPECT_EQ(failed_catch_up_passes(), 0);
    EXPECT_EQ(dev_->catch_up_retry_at(), due) << "the backoff was shortened";
    retry_catch_up_at(*due);
    EXPECT_TRUE(dev_->catch_up_retry_at().has_value()) << "gave up on the raised target after one failure";
}

// An install that throws faults the partition instead of being retried as a failed fetch: it may have stopped after
// its journal write or part way through publishing the slot.
TEST_F(CraftRaftEntriesTest, CatchUpInstallThatThrowsFaults) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.response = {zero_slot(3)};
    journal_->on_write = [](int64_t) { throw std::runtime_error("write_slot threw"); };

    auto const r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    journal_->on_write = nullptr;
    EXPECT_FALSE(r.has_value());
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_FALSE(dev_->catch_up_running());
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value()) << "retried as a transport failure";
}

// A fetch that outlasts a fault installs nothing it returns, data or Empty.
TEST_F(CraftRaftEntriesTest, AFetchThatOutlastsAFaultInstallsNothing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.hold_range = true;
    fetcher_.range_script = {FetchRangeResult{.slots = {JournalSlot{.lsn = 3, .is_empty = true}, zero_slot(4)}}};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());

    fault();
    fetcher_.range_gate.complete(true);

    EXPECT_FALSE(dev_->is_empty_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_TRUE(dev_->is_missing(4));
    EXPECT_FALSE(dev_->catch_up_running());
}

// The reclaim truncates the journal before it publishes its new point, so a read can fail out of range while the
// published point is still below the slot. The callee then doesn't skip to that older point, which would rewind its
// scan and serve slots twice: it ends the response at the slot, keeping what it served, and fails only with nothing
// served yet.
TEST_F(CraftRaftEntriesTest, FetchRangeStopsAtAReadReclaimedBeyondThePublishedPoint) {
    journal_->slots = page_slots({0, 1, 2, 3}, /*zeros=*/true);
    dev_->seed_lsns(3, {});
    journal_->fail_read = 2;
    journal_->read_error = std::errc::result_out_of_range;
    ASSERT_EQ(dev_->reclaimed_upto(), -1);

    auto const r = homeblocks::detail::sync_get(dev_->fetch_range({{0, 3}}, /*max_bytes=*/1 << 20));

    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(r->slots.size(), 2u);
    EXPECT_EQ(r->slots[0].lsn, 0);
    EXPECT_EQ(r->slots[1].lsn, 1);
    EXPECT_EQ(r->next, 2);
    EXPECT_EQ(r->reclaimed_below, -1);

    auto const from_it = homeblocks::detail::sync_get(dev_->fetch_range({{2, 3}}, /*max_bytes=*/1 << 20));
    ASSERT_FALSE(from_it.has_value());
    EXPECT_EQ(from_it.error(), std::errc::result_out_of_range);
}

// Both stop paths refuse catch-up before they wait for the apply in progress: HomeBlocks' timer keeps sweeping during
// a shutdown, and must not start a pending retry then.
TEST_F(CraftRaftEntriesTest, StopRefusesAPendingCatchUpRetryBeforeWaitingForTheApply) {
    for (bool const keep_queued : {false, true}) {
        SCOPED_TRACE(keep_queued ? "stop(keep_queued)" : "stop_apply()");
        SetUp();
        dev_->set_peer_fetcher(&fetcher_);
        fetcher_.range_requests.clear();
        fetcher_.range_script = {range_error()};
        dev_->seed_lsns(/*last_append=*/2, {});
        ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0).has_value());
        ASSERT_TRUE(dev_->catch_up_retry_at().has_value());
        auto held = hold_commits();
        commit(1, make_header(CraftEntryType::SyncRSCommitLSN), make_sync_rs_commit_lsn_key(5, 0, {}));
        bool stopped = false;
        homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool keep, bool& done) -> async_status {
            status r = ok();
            if (keep) {
                r = co_await dev->stop(true);
            } else {
                r = co_await dev->stop_apply();
            }
            done = true;
            co_return r;
        }(dev_, keep_queued, stopped));
        ASSERT_FALSE(stopped) << "didn't wait for the apply";

        EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
        retry_catch_up_at(std::chrono::steady_clock::now() + std::chrono::hours{1});
        EXPECT_EQ(fetcher_.range_requests.size(), 1u) << "a retry started during the stop";

        held.reset();
        EXPECT_TRUE(stopped);
        EXPECT_EQ(fetcher_.range_requests.size(), 1u);
    }
}

// ── review of c7ec361 ──

// ── review of 25804d3 ──

// A Sync's apply waiting for commit_mu_ checks for a fault again once it has it: catch-up can fault the partition
// during the wait, and the apply then indexes nothing and fails.
TEST_F(CraftRaftEntriesTest, SyncAdvanceRechecksAFaultOnceItHasTheCommitMutex) {
    int index_calls = 0;
    auto const counting = [&index_calls](auto&&...) -> status {
        ++index_calls;
        return ok();
    };
    dev_->use_test_index(counting, counting);
    journal_->slots = page_slots({0, 1, 2, 3}, /*zeros=*/true);
    dev_->seed_lsns(3, {});
    auto held = hold_commits();
    auto const ctx = make_test_proposal_ctx();
    auto header = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    dev_->raft_listener().on_commit(1, as_blob(header), as_blob(key), {}, ctx);
    ASSERT_FALSE(take_test_proposal_outcome(ctx).has_value()); // waiting for commit_mu_

    fault();
    held.reset();

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(index_calls, 0);
    EXPECT_EQ(dev_->commit_lsn(), -1);
}

// A fault during a fill's block allocation stops it before its journal write, and its blocks are freed, still
// unreferenced.
TEST_F(CraftRaftEntriesTest, CatchUpFillStopsAtAFaultDuringItsAllocation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    fetcher_.response = {page_slot(3)};
    journal_->on_alloc = [this] { fault(); };

    auto const r = do_apply(/*rs_commit_lsn=*/3, /*client_token=*/0);

    journal_->on_alloc = nullptr;
    EXPECT_FALSE(r.has_value());
    EXPECT_TRUE(dev_->is_faulted());
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_FALSE(dev_->catch_up_running());
}

// The runner ends only after an advance made once no hole is left: the advance after a pass can stop short (here an
// index write fails once), and nothing else would retry it.
TEST_F(CraftRaftEntriesTest, CatchUpRunnerAdvancesOnceMoreAfterThePassesEnd) {
    int failures = 1;
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&failures](lba_t s, lba_t, std::vector< homestore::blk_id >&) -> status {
                             if (s == 4 && failures > 0) {
                                 --failures;
                                 return std::unexpected(std::make_error_condition(std::errc::io_error));
                             }
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.should_fail = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());
    fetcher_.should_fail = false;
    fetcher_.response = {zero_slot(3), zero_slot(4)};

    retry_catch_up_at(*dev_->catch_up_retry_at()); // the runner alone: no apply advances after it

    EXPECT_EQ(failures, 0);
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), 4);
    EXPECT_FALSE(dev_->catch_up_running());
}

// The final advance stops at a hole (here slot 4, below the responder's retention), and the hole is filled while the
// advance still holds commit_mu_: a write publishing it then skips its own piggybacked commit, the mutex being busy.
// The runner sees the slot past commit_lsn is no longer missing and advances again, rather than ending with commit_lsn
// stuck below a slot nothing else would commit. The fill is made from the checkpoint trigger, which the advance fires
// before it releases commit_mu_.
TEST_F(CraftRaftEntriesTest, CatchUpRunnerAdvancesAgainPastAHoleFilledDuringItsAdvance) {
    int failures = 0;
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&failures](lba_t s, lba_t, std::vector< homestore::blk_id >&) -> status {
                             if (s == 3 && failures > 0) {
                                 --failures;
                                 return std::unexpected(std::make_error_condition(std::errc::io_error));
                             }
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.should_fail = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/5, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());

    // The retry: slots 3 and 5 are served and 4 is past retention. The pass's own advance fails at 3, so the final
    // advance is the one that commits 3 and stops at 4; its checkpoint trigger fills 4.
    fetcher_.should_fail = false;
    fetcher_.range_script = {FetchRangeResult{.slots = {zero_slot(3), zero_slot(5)}, .next = -1, .reclaimed_below = 5}};
    failures = 1;
    int filled = 0;
    dev_->set_checkpoint_lsn_interval(1);
    dev_->set_checkpoint_trigger([this, &filled](bool) -> async_result< bool > {
        if (dev_->commit_lsn() == 3 && filled++ == 0) { // the final advance, stopped at 4
            auto const r = install(zero_slot(4));
            EXPECT_TRUE(r && *r);
        }
        co_return false;
    });

    retry_catch_up_at(*dev_->catch_up_retry_at()); // the runner alone: no apply advances after it

    EXPECT_EQ(failures, 0);
    EXPECT_EQ(filled, 1);
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), 5);
    EXPECT_FALSE(dev_->catch_up_running());
}

// ── review of ab461da ──

// A Sync's commit run checks for a fault after each wait: here the catch-up runner faults the partition while the run
// is reading a slot, and the run then indexes nothing more and the apply fails.
TEST_F(CraftRaftEntriesTest, SyncCommitRunStopsAtAFaultDuringASlotRead) {
    int index_calls = 0;
    auto const counting = [&index_calls](auto&&...) -> status {
        ++index_calls;
        return ok();
    };
    dev_->use_test_index(counting, counting);
    journal_->slots = page_slots({0, 1, 2, 3}, /*zeros=*/true);
    dev_->seed_lsns(3, {});
    journal_->hold_read = true;
    auto const ctx = make_test_proposal_ctx();
    auto header = make_header(CraftEntryType::SyncRSCommitLSN);
    auto key = make_sync_rs_commit_lsn_key(/*rs_commit_lsn=*/3, /*client_token=*/0, /*empty_slots=*/{});
    dev_->raft_listener().on_commit(1, as_blob(header), as_blob(key), {}, ctx);
    ASSERT_FALSE(take_test_proposal_outcome(ctx).has_value()); // reading slot 0

    fault();
    journal_->read_gate.complete(true);

    auto const outcome = take_test_proposal_outcome(ctx);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_FALSE(outcome->has_value());
    EXPECT_EQ(outcome->error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(index_calls, 0);
    EXPECT_EQ(dev_->commit_lsn(), -1);
}

// An index failure with nothing left to fetch isn't a hole left for a baseline: the runner backs off and retries it,
// rather than end with commit_lsn below the target until the next Sync.
TEST_F(CraftRaftEntriesTest, CatchUpRetriesAnIndexFailureWithNothingLeftToFetch) {
    int failures = 2; // the advance after the pass, then the final one
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&failures](lba_t s, lba_t, std::vector< homestore::blk_id >&) -> status {
                             if (s == 4 && failures > 0) {
                                 --failures;
                                 return std::unexpected(std::make_error_condition(std::errc::io_error));
                             }
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.should_fail = true;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value());
    fetcher_.should_fail = false;
    fetcher_.response = {zero_slot(3), zero_slot(4)};

    retry_catch_up_at(*dev_->catch_up_retry_at());

    EXPECT_EQ(failures, 0);
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), 3);
    ASSERT_TRUE(dev_->catch_up_retry_at().has_value()) << "an index failure ended the runner with no retry";
    EXPECT_FALSE(dev_->catch_up_running());

    retry_catch_up_at(*dev_->catch_up_retry_at());

    EXPECT_EQ(dev_->commit_lsn(), 4);
    EXPECT_FALSE(dev_->catch_up_retry_at().has_value());
}

// ── review of a14b09b ──

// Indexing work a runner gave up on (every slot fetched, but the index kept failing for the whole failed-pass budget)
// starts a runner again at the next Sync, like a missing slot, so its retries continue once the index recovers.
TEST_F(CraftRaftEntriesTest, ASyncRestartsARunnerForIndexingItGaveUpOn) {
    bool broken = true;
    int failures = 0; // more failures once `broken` is cleared
    dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) { return ok(); },
                         [&](lba_t s, lba_t, std::vector< homestore::blk_id >&) -> status {
                             if (s == 4 && (broken || failures > 0)) {
                                 if (!broken) --failures;
                                 return std::unexpected(std::make_error_condition(std::errc::io_error));
                             }
                             return ok();
                         });
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(/*last_append=*/2, {});
    dev_->seed_commit_lsn(2);
    fetcher_.response = {zero_slot(3), zero_slot(4)};
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    while (auto const at = dev_->catch_up_retry_at())
        retry_catch_up_at(*at);
    ASSERT_EQ(dev_->missing_count(), 0u);
    ASSERT_EQ(dev_->commit_lsn(), 3);
    ASSERT_FALSE(dev_->catch_up_running());

    // The index recovers after two more failures: the new runner's final advance and the apply's own.
    broken = false;
    failures = 2;
    ASSERT_TRUE(do_apply(/*rs_commit_lsn=*/4, /*client_token=*/0).has_value());
    ASSERT_EQ(dev_->commit_lsn(), 3);
    auto const at = dev_->catch_up_retry_at();
    ASSERT_TRUE(at.has_value()) << "the Sync started no runner for the indexing";
    retry_catch_up_at(*at);
    EXPECT_EQ(dev_->commit_lsn(), 4);
}

// A restart reads the reclaim point back from the journal, and the floor's frontier from the durable state.
TEST_F(CraftRaftEntriesTest, RestartReadsTheReclaimPoint) {
    auto* store = with_store();
    store->saved = sample_state(); // durable commit frontier 1
    journal_->slots = page_slots({1, 2, 3}, /*zeros=*/true);
    journal_->reclaimed = 0;
    dev_->trigger_on_restart();
    ASSERT_FALSE(dev_->is_faulted());
    EXPECT_EQ(dev_->reclaimed_upto(), 0);

    ASSERT_TRUE(keep_alive_with(*dev_, 5).has_value());
    EXPECT_EQ(dev_->reclaimed_upto(), 1) << "the restored frontier caps the floor";
}

} // namespace
} // namespace homeblocks

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, logging);
    // This light suite never starts iomgr, so the watchdog's real recurring timer must stay
    // disabled -- same reasoning as every other light CRAFT test binary.
    HB_SETTINGS_FACTORY().load_json("{\"craft_watchdog_timeout_ms\": 0}");
    return RUN_ALL_TESTS();
}
