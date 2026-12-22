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

// Unit tests for CraftReplDev::pre_resolve_slots (S5 leader pre-resolution / SDSTOR-22907), and for
// append() (the SyncRSCommitLSN proposer built on it, SDSTOR-22908) under CraftAppendTest at the end.
//
// Verifies:
//   - candidates are the union of missing_lsns_ <= upto AND the range past last_append_lsn up to upto (a
//     client Resolve or a login rs_commit_lsn can name an upto this leader never itself appended)
//   - no candidates -> {} without ever calling the quorum fetcher
//   - an unwired peer_fetcher_ fails closed (error), never a silent partial result
//   - a quorum member reporting is_empty=true wins that slot even if another member still has data for it,
//     regardless of which member's response is aggregated first
//   - a slot no responding member reports data or Empty for is quorum-lacks-evidence, minted fresh as Empty
//   - a slot some member has data for is written into the local journal and erased from missing_lsns_
//   - an outright fetch_from_quorum failure propagates the error with zero local mutation
//   - a member's response naming an unrequested/duplicate LSN discards only that member's reply
//   - a local write_slot failure leaves the slot unresolved (out of both the return value and missing_lsns_)
//
// This TU defines SISL_LOGGING_DEF for the homeblocks module because it compiles craft_repl_dev.cpp
// directly (same pattern as test_craft_raft_entries.cpp).

#include <gtest/gtest.h>
#include <homestore/crc.hpp>
#include <array>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include "craft/craft_repl_dev.hpp"
#include "home_blks_config.hpp"
#include "coro_helpers.hpp"
#include "mock_journal_backend.hpp"

SISL_LOGGING_DEF(HOMEBLOCKS_LOG_MODS)
SISL_OPTIONS_ENABLE(logging)
SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)

namespace homeblocks {
namespace {

static constexpr uint32_t k_page_size = 4096;

// ── journal mock ──────────────────────────────────────────────────────────────
//
// Backed by a std::map so tests can inspect exactly which LSNs got persisted. fail_on_write optionally
// injects an I/O error for a specific LSN. alloc_write_data is a dumb stub (default multi_blk_id) --
// pre_resolve_slots's tests never inspect the allocated blkid's value, same posture as
// test_craft_raft_entries.cpp's own mock.

class MockCraftJournalBackend : public CraftJournalBackend {
public:
    std::map< int64_t, JournalSlot > slots;
    std::optional< int64_t > fail_on_write;
    bool fail_alloc{false};
    int free_data_calls{0};
    std::function< void(int64_t) > on_write; // runs inside write_slot, to change the term mid-await
    std::function< void() > on_alloc;        // runs inside alloc_write_data, same purpose

    async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const&, lba_count_t) override {
        if (on_alloc) on_alloc();
        if (fail_alloc) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        co_return homestore::multi_blk_id{};
    }

    async_status write_slot(int64_t lsn, uint64_t /* term */, lba_t lba, lba_count_t len, homestore::multi_blk_id blkid,
                            bool all_zeros, std::vector< homestore::csum_t > const& csums) override {
        if (on_write) on_write(lsn);
        if (fail_on_write && *fail_on_write == lsn)
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        slots[lsn] = JournalSlot{
            .lsn = lsn, .all_zeros = all_zeros, .lba_off_bytes = lba, .len_bytes = len, .blkid = blkid, .csums = csums};
        co_return ok();
    }

    async_result< JournalSlot > read_slot(int64_t lsn) override { return mock_read_slot(*this, lsn); }
    async_status free_data(homestore::multi_blk_id) override {
        ++free_data_calls;
        co_return ok();
    }
    async_status free_slot(int64_t lsn) override { return mock_free_slot(*this, lsn); }
    async_status read_data(homestore::multi_blk_id, sisl::sg_list&) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }

    bool has_slot(int64_t lsn) const { return slots.count(lsn) > 0; }
};

// ── peer fetcher mock ─────────────────────────────────────────────────────────
//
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

// Records the LSN list fetch_from_quorum was last called with; returns a programmable response (one
// QuorumSlotResponse per simulated responding member; an untagged reply is tagged test_member_id(i + 1) unless
// tag_untagged is false) or an injected error. fetch_data isn't exercised
// by this file (see test_craft_raft_entries.cpp) -- CraftPeerFetcher bundles both because
// pre_resolve_slots's quorum broadcast and apply_sync_rs_commit_lsn's single-peer catch-up are wired
// through the same production channel (CraftConnector, S9).

class MockCraftQuorumFetcher : public CraftPeerFetcher {
public:
    std::vector< int64_t > last_requested;
    uint32_t last_timeout_ms{0};
    int call_count{0};
    std::vector< QuorumSlotResponse > response;
    bool should_fail{false};
    // false: pass replies with no member id through as-is, as a buggy transport would.
    bool tag_untagged{true};
    std::function< void() > on_fetch; // runs inside the fetch, to change leader/term mid-await

    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t /* term */, bool /* is_login */) override {
        co_return RsCommitLsnReply{};
    }

    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >&, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }

    // When set, the next fetch_from_quorum() (a round's pre-resolution) waits for quorum_gate: the round is held
    // mid-flight.
    bool hold_quorum_fetch{false};
    sisl::async::value_awaitable< bool > quorum_gate;

    bool send_payload{true}; // data slots in replies carry their bytes (attach_payload())
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t > lsns,
                                                                        uint32_t timeout_ms) override {
        ++call_count;
        last_requested = lsns;
        last_timeout_ms = timeout_ms;
        if (std::exchange(hold_quorum_fetch, false)) co_await quorum_gate;
        if (on_fetch) on_fetch();
        if (should_fail) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        auto tagged = response; // an untagged reply is the i-th distinct member
        for (size_t i = 0; i < tagged.size(); ++i)
            if (tag_untagged && tagged[i].member.is_nil()) tagged[i].member = test_member_id(i + 1);
        if (send_payload)
            for (auto& reply : tagged)
                for (auto& slot : reply.slots)
                    attach_payload(slot);
        co_return tagged;
    }

    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t, bool, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }

    // A joiner's settling poll (settle_joiner_without_session()): these replies, after on_poll.
    std::vector< QuorumLsnResponse > poll_replies;
    std::function< void() > on_poll;
    int follower_polls{0};
    async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns_as_follower(uint64_t, uint32_t) override {
        ++follower_polls;
        if (on_poll) on_poll();
        co_return poll_replies;
    }
};

// Member i's settling-poll reply: at session `term`, its last append at `last_append`.
QuorumLsnResponse poll_reply(uint32_t i, uint64_t term, int64_t last_append, uint64_t fence = 0) {
    QuorumLsnResponse r;
    r.member = test_member_id(i);
    r.reply.term = term;
    r.reply.fence_term = fence;
    r.reply.lsns = craft::lsn_pair{.commit_lsn = last_append, .last_append_lsn = last_append};
    return r;
}

} // namespace

// craft_repl_dev.hpp friends this exact type (homeblocks::CraftPreResolutionTest) so it can call the
// private pre_resolve_slots directly -- it must NOT sit in the anonymous namespace above, or it would be
// a distinct, unrelated type from the friend's perspective.

// ── test fixture ─────────────────────────────────────────────────────────────

class CraftPreResolutionTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr);
        dev_->set_raft_proposer(&proposer_);
    }
    void TearDown() override { EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{}); }

    // pre_resolve_slots is private and only this fixture is a friend (TEST_F bodies are subclasses, which
    // don't inherit friendship), so tests reach it through these helpers.
    auto do_pre_resolve(int64_t upto, uint64_t term) {
        return homeblocks::detail::sync_get(dev_->pre_resolve_slots(upto, term));
    }
    // Runs within the device's current session, as a well-behaved caller does.
    auto do_pre_resolve(int64_t upto) { return do_pre_resolve(upto, dev_->term()); }
    // The watermark mutex, which a login holds from its poll through its InternalLogin.
    AsyncMutex& watermark_mu() { return dev_->watermark_mu_; }
    // Saves the durable image now, as the next checkpoint would.
    auto persist() { return homeblocks::detail::sync_get(dev_->persist_state()); }
    // The session as a login applied it: `token` 0 is the leader's stand-in's.
    void set_session(uint64_t term, uint64_t token) {
        std::lock_guard lk{dev_->state_mu_};
        dev_->state_.term = term;
        dev_->state_.client_token = token;
        // The login that opened the session fenced at its term, as a committed login does.
        dev_->login_fence_term_ = std::max(dev_->login_fence_term_, term);
    }
    void set_logged_out(uint64_t term) {
        std::lock_guard lk{dev_->state_mu_};
        dev_->logged_out_term_ = term;
    }
    // A login committed here, waiting to apply.
    void raise_login_fence(uint64_t term) {
        std::lock_guard lk{dev_->state_mu_};
        dev_->login_fence_term_ = term;
    }
    // One settling attempt; whether the joiner is still pending after it.
    bool settle_leaves_pending() {
        homeblocks::detail::sync_get(dev_->settle_joiner_without_session(/*timeout_ms=*/100));
        return dev_->pending_joiner();
    }

    // Replaces dev_ with one whose durable state goes to the returned store, over a fresh journal mock, wired as
    // SetUp() (and CraftAppendTest's) wire theirs.
    MockCraftStateStore* with_store() {
        auto store = std::make_unique< MockCraftStateStore >();
        auto* raw = store.get();
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr, std::move(store));
        dev_->set_raft_proposer(&proposer_);
        dev_->set_peer_fetcher(&fetcher_);
        return raw;
    }

    MockCraftJournalBackend* journal_{nullptr};
    MockCraftQuorumFetcher fetcher_;
    MockCraftRaftProposer proposer_;
    std::shared_ptr< CraftReplDev > dev_;
};

namespace {

// ── no candidates ─────────────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, NoUnresolvedSlotsReturnsEmptyWithoutCallingFetcher) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {});

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(fetcher_.call_count, 0);
}

// ── unwired fetcher fails closed ──────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, NullQuorumFetcherReturnsError) {
    dev_->seed_lsns(0, {}); // peer_fetcher_ never set

    auto r = do_pre_resolve(/*upto=*/3);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
    EXPECT_EQ(dev_->missing_count(), 0u);
}

// ── candidate computation ─────────────────────────────────────────────────────

// A missing_lsns_ entry above upto must never be requested or touched.
TEST_F(CraftPreResolutionTest, KnownGapCandidatesStrictlyFilteredToUpto) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(10, {3, 7});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{3}));
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(7)); // above upto -- untouched
}

// upto can exceed this leader's own last_append_lsn (a client Resolve naming a dLSN this leader never
// received, or a login rs_commit_lsn that is the quorum's max) -- those slots were never opened as a gap
// in missing_lsns_, but must still be requested.
TEST_F(CraftPreResolutionTest, CandidatesExtendPastOwnAppendFrontierUpToUpto) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(3, {});
    fetcher_.response = {QuorumSlotResponse{.slots = {
                                                JournalSlot{.lsn = 4, .is_empty = true},
                                                JournalSlot{.lsn = 5, .is_empty = true},
                                                JournalSlot{.lsn = 6, .is_empty = true},
                                            }}};

    auto r = do_pre_resolve(/*upto=*/6);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{4, 5, 6}));
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{4, 5, 6}));
    EXPECT_EQ(dev_->last_append_lsn(), 3); // unchanged -- Empty verdicts are recorded by apply, not here
}

// set_peer_fetch_timeout_ms() threads the configured deadline through to fetch_from_quorum verbatim.
TEST_F(CraftPreResolutionTest, PassesConfiguredTimeoutToQuorumFetcher) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_peer_fetch_timeout_ms(1234);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(fetcher_.last_timeout_ms, 1234u);
}

// Guard shape mirrors write()'s own k_max_ooo_gap check (test_craft_write.cpp's GapCapFenceposts):
// upto too far ahead of last_append_lsn is rejected (value_too_large) before ever calling the
// fetcher, and upto near INT64_MAX trips the overflow-safe guard (invalid_argument) first.
TEST_F(CraftPreResolutionTest, UptoGapCapFenceposts) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});

    auto r1 = do_pre_resolve(/*upto=*/2'000'000);
    ASSERT_FALSE(r1.has_value());
    EXPECT_EQ(r1.error(), std::make_error_condition(std::errc::value_too_large));
    EXPECT_EQ(fetcher_.call_count, 0);

    auto r2 = do_pre_resolve(/*upto=*/INT64_MAX);
    ASSERT_FALSE(r2.has_value());
    EXPECT_EQ(r2.error(), std::make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ(fetcher_.call_count, 0);
}

// ── outright fetch failure ────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, FetchFromQuorumFailsPropagatesErrorNoLocalMutation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(0, {});
    fetcher_.should_fail = true;

    auto r = do_pre_resolve(/*upto=*/2);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_FALSE(journal_->has_slot(1));
}

// fetch_from_quorum can succeed with a genuinely empty response (CraftPeerFetcher's own contract: "a
// non-responding member is simply absent from the result") -- zero responding members must fail closed,
// not be treated the same as "some members responded, none had evidence" (which mints Empty below).
TEST_F(CraftPreResolutionTest, ZeroRespondingMembersReturnsErrorNoLocalMutation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {}; // succeeds, but literally zero members responded

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
    EXPECT_TRUE(dev_->is_missing(3)); // untouched
    EXPECT_FALSE(journal_->has_slot(3));
}

// A non-empty response where every single member's reply is malformed is just as untrustworthy as
// zero responding members -- must also fail closed, not fall through to mint Empty verdicts for
// candidates nobody actually vouched for.
TEST_F(CraftPreResolutionTest, AllMembersMalformedReturnsErrorNoLocalMutation) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 99, .is_empty = true}}}, // names an unrequested lsn
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
    EXPECT_TRUE(dev_->is_missing(3)); // untouched
    EXPECT_FALSE(journal_->has_slot(3));
}

// ── data resolution ────────────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, SinglePresentDataSlotWrittenAndErasedFromMissing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// A data slot a quorum reply carries without its bytes (a responder serving only the journal record) isn't filled:
// never journalled, and left unresolved rather than Empty, because a member holds it.
TEST_F(CraftPreResolutionTest, DataSlotWithoutItsPayloadIsLeftUnresolved) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.send_payload = false;
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

TEST_F(CraftPreResolutionTest, SinglePresentZeroWriteSlotWrittenAndErasedFromMissing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .all_zeros = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// ── Empty verdicts ─────────────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, SlotInheritedEmptyFromOneRespondingPeer) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    // Empty verdict stays leader-preliminary until this leader's own proposal commits -- local state is
    // apply_sync_rs_commit_lsn's job, not this one's.
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(dev_->is_empty_slot(3));
    EXPECT_FALSE(journal_->has_slot(3));
}

TEST_F(CraftPreResolutionTest, QuorumLacksEvidenceMintsNewEmptyVerdict) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {}}}; // one responding member, nothing for lsn 3

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(journal_->has_slot(3));
}

TEST_F(CraftPreResolutionTest, DataFromOnlyOnePeerAmongMultipleStillUsed) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {}}, // doesn't have it
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}},
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// The ticket's core motivating scenario: a lagging member still holds stale data for a slot the quorum
// already declared Empty -- Empty must win, not the data. Order matters here: data is aggregated FIRST,
// Empty SECOND, so this exercises the purge-on-Empty path (see EmptyBeatsDataAcrossPeersReverseOrder
// below for the opposite order, exercising the insert-guard path instead).
TEST_F(CraftPreResolutionTest, EmptyBeatsDataAcrossPeers) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{
            .slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}, // lagging, stale data
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}},
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

// Same scenario, opposite member order: Empty arrives FIRST, stale data SECOND. Empty must still win --
// this is what the insert-guard (not just the purge-on-Empty) protects, since aggregation makes no
// ordering guarantee across quorum members.
TEST_F(CraftPreResolutionTest, EmptyBeatsDataAcrossPeersReverseOrder) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}},
        QuorumSlotResponse{
            .slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}, // lagging, stale data
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

TEST_F(CraftPreResolutionTest, DuplicateEmptyVerdictsAcrossPeersDeduped) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}},
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}},
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
}

// ── mixed batch ────────────────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, MixedBatchAggregatesEachCandidateIndependentlyInAscendingOrder) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(2, {}); // candidates {3,4,5} all come from the beyond-frontier loop
    fetcher_.response = {
        QuorumSlotResponse{.slots = {
                               JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}, // data
                               JournalSlot{.lsn = 4, .is_empty = true},                             // inherited empty
                               // lsn 5: omitted entirely -- quorum-lacks-evidence
                           }}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{4, 5}));
    EXPECT_TRUE(journal_->has_slot(3));
}

// ── per-peer response validation ──────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, PerPeerUnrequestedOrDuplicateLsnDiscardsOnlyThatPeersResponse) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        // Member A's reply names lsn 99, never requested -- its ENTIRE reply (including the otherwise-valid
        // data for lsn 3) is discarded.
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 99, .is_empty = true}}},
        // Member B's reply is clean and still counts.
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 4, .is_empty = true}}},
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3, 4})); // 3 -> quorum-lacks-evidence, 4 -> inherited empty
    EXPECT_FALSE(journal_->has_slot(3)); // A's data was discarded along with the rest of its reply
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_missing(4));
}

// ── local write failure ───────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, WriteSlotFailureLeavesLsnMissingNotInEmptySlots) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    journal_->fail_on_write = 3;

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty()); // not verdicted Empty -- a quorum member DID have data for it
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(journal_->free_data_calls, 1); // the successful alloc_write_data is freed back, not leaked
}

// Distinct from the write_slot-failure path above: when alloc_write_data itself fails,
// blkid_allocated stays false, so the cleanup path must NOT fire free_data (there was never a real
// allocation to free).
TEST_F(CraftPreResolutionTest, AllocWriteDataFailureLeavesLsnMissingNotInEmptySlots) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    journal_->fail_alloc = true;

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty()); // not verdicted Empty -- a quorum member DID have data for it
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(journal_->free_data_calls, 0); // alloc never succeeded -- nothing to free
}

// ── leadership / term ─────────────────────────────────────────────────────────

TEST_F(CraftPreResolutionTest, NullRaftProposerReturnsError) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->set_raft_proposer(nullptr);
    dev_->seed_lsns(5, {3});

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
    EXPECT_EQ(fetcher_.call_count, 0);
}

TEST_F(CraftPreResolutionTest, FollowerReturnsNotLeaderWithoutFetching) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.leader = false;
    dev_->seed_lsns(5, {3});

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_EQ(fetcher_.call_count, 0);
}

TEST_F(CraftPreResolutionTest, LeadershipLostDuringFetchWritesNothing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    fetcher_.on_fetch = [this] { proposer_.leader = false; };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

TEST_F(CraftPreResolutionTest, TermChangedDuringFetchWritesNothing) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_term(1);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    fetcher_.on_fetch = [this] { dev_->seed_term(2); };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

// Term bumps while slot 3's blocks are being allocated: nothing journalled, the allocation is freed.
TEST_F(CraftPreResolutionTest, TermChangedBeforeSlotWriteFreesBlocksAndStops) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_term(1);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 4, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    journal_->on_alloc = [this] { dev_->seed_term(2); };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_EQ(journal_->free_data_calls, 1);
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_missing(4));
}

// The round's session is fenced during slot 3's write_slot (seed_term() stands in for a login committing with a
// watermark at or above 3): the fill is kept and published, like a write() caught the same way, and the round stops
// before slot 4.
TEST_F(CraftPreResolutionTest, TermChangedDuringSlotWriteKeepsTheSlotAndStops) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_term(1);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 4, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 3) dev_->seed_term(2);
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(journal_->has_slot(4));
    EXPECT_EQ(journal_->free_data_calls, 0);
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_TRUE(dev_->is_missing(4));
}

// A slot whose allocation fails after the term moved is skipped, but the round must not go on to claim the next
// slot in the new session: the claim would turn away that session's own write to it.
TEST_F(CraftPreResolutionTest, TermChangedDuringFailedAllocStopsBeforeNextClaim) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_term(1);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 10, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 4, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};
    journal_->fail_alloc = true;
    int allocs = 0;
    journal_->on_alloc = [&] {
        ++allocs;
        dev_->seed_term(2);
    };

    auto r = do_pre_resolve(/*upto=*/5, /*term=*/1);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(allocs, 1); // slot 4 was never claimed
}

// Filling a slot above the frontier would open a gap; at the missing_lsns_ cap it's left unresolved, as write()
// rejects it. Filling an existing gap is still allowed, so the set can drain.
TEST_F(CraftPreResolutionTest, MissingCapLeavesGapOpeningFillUnresolved) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {2, 3});
    dev_->set_max_missing_lsns(1); // still at the cap once 3 is filled
    fetcher_.response = {QuorumSlotResponse{
        .slots = {JournalSlot{.lsn = 3, .all_zeros = true, .lba_off_bytes = 0, .len_bytes = k_page_size},
                  JournalSlot{.lsn = 8, .all_zeros = true, .lba_off_bytes = 0, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/8);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{8}));
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(journal_->has_slot(8));
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_EQ(dev_->missing_count(), 1u); // just 2: no gap opened for 6..7
}

// An Empty verdict applied while a fill's journal write is in flight finds the slot still missing, so it neither
// frees nor retires anything. The fill must see the verdict: no overlay entry, and its blocks freed.
TEST_F(CraftPreResolutionTest, FillVoidedByEmptyDuringWriteIsNotPublished) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {QuorumSlotResponse{
        .slots = {JournalSlot{.lsn = 3, .all_zeros = true, .lba_off_bytes = 0, .len_bytes = k_page_size},
                  JournalSlot{.lsn = 4, .lba_off_bytes = k_page_size, .len_bytes = k_page_size, .csums = {7}}}}};
    // Each slot is voted Empty while its own write is in flight.
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 3) dev_->seed_empty({3});
        if (lsn == 4) dev_->seed_empty({3, 4});
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->unresolved.empty());
    EXPECT_EQ(dev_->overlay_lsn_for(0), -1); // slot 3 was never published
    EXPECT_EQ(journal_->free_data_calls, 1); // slot 4's blocks were freed
    EXPECT_EQ(dev_->last_append_lsn(), 5);
}

// With a state store the voided fill's blocks are freed only once the verdict is durable: if it can't be made durable
// they leak, rather than be freed a second time by a restart replaying the Sync.
TEST_F(CraftPreResolutionTest, FillVoidedDuringWriteLeaksIfTheVerdictCantBeMadeDurable) {
    with_store()->fail_persist = true;
    dev_->seed_lsns(5, {4});
    fetcher_.response = {QuorumSlotResponse{
        .slots = {JournalSlot{.lsn = 4, .lba_off_bytes = k_page_size, .len_bytes = k_page_size, .csums = {7}}}}};
    journal_->on_write = [this](int64_t lsn) {
        if (lsn == 4) dev_->seed_empty({4});
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->overlay_lsn_for(1), -1);
    EXPECT_EQ(journal_->free_data_calls, 0);
}

// ── membership-aware quorum ───────────────────────────────────────────────────

// N=5: self + 1 responder = 2 < quorum 3 -- not enough evidence to mint Empty.
TEST_F(CraftPreResolutionTest, FiveMembersOneResponderLeavesSlotUnresolved) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(3));
}

// N=5: self + 2 responders = quorum 3.
TEST_F(CraftPreResolutionTest, FiveMembersTwoRespondersMintsEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}, QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(r->unresolved.empty());
}

// A malformed reply doesn't count toward quorum: N=5, two responders but one discarded.
TEST_F(CraftPreResolutionTest, MalformedResponderDoesNotCountTowardQuorum) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}, QuorumSlotResponse{.slots = {JournalSlot{.lsn = 99, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
}

// An Empty a responder already holds from a prior verdict needs no quorum count.
TEST_F(CraftPreResolutionTest, InheritedEmptyAcceptedBelowQuorum) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(r->unresolved.empty());
}

// Data needs only one holder, quorum or not.
TEST_F(CraftPreResolutionTest, DataFromSingleHolderWrittenBelowQuorum) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_TRUE(r->unresolved.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// ── distinct voters (SDSTOR-26635) ────────────────────────────────────────────
//
// Replies are tagged with their member: only voters other than this leader (test_member_id(0)) count toward
// quorum, each once. A learner's reply or a member's repeat is still used as evidence, just not counted.

// N=5: two replies from one member are one voter -- self + 1 < quorum 3.
TEST_F(CraftPreResolutionTest, RepliesFromOneMemberCountOnce) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.member = test_member_id(1)},
                         QuorumSlotResponse{.member = test_member_id(1)}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(3));
}

// A repeat's content merges with the member's first reply: self + members 1 and 2 make quorum 3 (slot 4, which no
// reply holds, is voted Empty), but member 1's second reply holds slot 3, so it's filled rather than voted Empty.
TEST_F(CraftPreResolutionTest, RepeatHoldingSlotKeepsItFromEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 5;
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.member = test_member_id(1)},
        QuorumSlotResponse{.member = test_member_id(1),
                           .slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}},
        QuorumSlotResponse{.member = test_member_id(2)},
    };

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{4}));
    EXPECT_TRUE(r->unresolved.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// N=3: the leader's own reply is dropped, leaving no usable reply -- fails closed like zero responders.
TEST_F(CraftPreResolutionTest, OwnReplyIsDiscarded) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.member = test_member_id(0)}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(journal_->has_slot(3));
}

// N=3: a learner lacking the slot isn't a vote -- self alone < quorum 2.
TEST_F(CraftPreResolutionTest, LearnerLackDoesNotCount) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.member = test_member_id(7)}}; // not among voters 0..2

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
}

// A learner's data is still real evidence: it fills the slot.
TEST_F(CraftPreResolutionTest, LearnerDataStillFills) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{
        .member = test_member_id(7), .slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->unresolved.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// An unknown voter list (members = 0) fails closed: no fresh Empty, however many reply.
TEST_F(CraftPreResolutionTest, UnknownMembershipMintsNoEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.members = 0;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}, QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
}

// A leader missing from its own voter list fails closed too, even though voters 1 and 2 both lack the slot.
TEST_F(CraftPreResolutionTest, LeaderOutsideVoterListMintsNoEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    proposer_.self = test_member_id(9); // voters are 0..2
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}, QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
}

// N=3: a reply with no member id isn't a vote -- self alone < quorum 2.
TEST_F(CraftPreResolutionTest, UntaggedReplyLackDoesNotCount) {
    dev_->set_peer_fetcher(&fetcher_);
    fetcher_.tag_untagged = false;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
}

// An untagged reply's evidence is still used: its data fills slot 3 and its Empty for slot 4 is inherited.
TEST_F(CraftPreResolutionTest, UntaggedReplyEvidenceIsStillUsed) {
    dev_->set_peer_fetcher(&fetcher_);
    fetcher_.tag_untagged = false;
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 4, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{4}));
    EXPECT_TRUE(r->unresolved.empty());
    EXPECT_TRUE(journal_->has_slot(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// ── slots with a write in flight (H1) ─────────────────────────────────────────

// A slot whose write() is still in flight is that write's to finish: pre-resolution neither journals a peer's
// copy over it nor votes it Empty.
TEST_F(CraftPreResolutionTest, InFlightSlotWithPeerDataIsUnresolvedAndNotWritten) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    dev_->seed_in_flight(3);
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
}

TEST_F(CraftPreResolutionTest, InFlightSlotLackedByQuorumIsUnresolvedNotEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    dev_->seed_in_flight(3);
    fetcher_.response = {QuorumSlotResponse{}}; // self + 1 responder lack 3: a quorum of 3

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(3));
}

// A slot pre-resolution fills gets an overlay entry like a write()'s slot: commit is stalled below it at the
// unresolved slot 3, so the overlay is the only place a read can find it (E/Q).
TEST_F(CraftPreResolutionTest, FilledSlotAboveUnresolvedSlotIsInOverlay) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4, {3});
    dev_->seed_in_flight(3);
    fetcher_.response = {QuorumSlotResponse{
        .slots = {
            JournalSlot{.lsn = 5, .all_zeros = true, .lba_off_bytes = 2 * k_page_size, .len_bytes = k_page_size}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_TRUE(journal_->has_slot(5));
    EXPECT_EQ(dev_->overlay_lsn_for(2), 5);
}

// A write() that finishes during the quorum fetch means this leader now holds the slot, so the round must not
// count it as lacking the slot and vote it Empty.
TEST_F(CraftPreResolutionTest, SlotWrittenDuringFetchIsNotVotedEmpty) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    // The leader's own write to 3 lands mid-fetch.
    fetcher_.on_fetch = [this] { dev_->seed_lsns(5, {}); };
    // Self + 1 responder lacking 3 would be a quorum of 3.
    fetcher_.response = {QuorumSlotResponse{}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_TRUE(r->unresolved.empty());
}

// A responder's Empty was already committed, so it wins even over a write() still in flight here: the round
// reports it instead of leaving the slot unresolved.
TEST_F(CraftPreResolutionTest, InheritedEmptyWinsOverInFlightWrite) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(5, {3});
    dev_->seed_in_flight(3);
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true}}}};

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(r->unresolved.empty());
}

// ── append() (SDSTOR-22908) ────────────────────────────────────────────────────
//
// append() is pre-resolution plus a SyncRSCommitLSN proposal, so it reuses this file's fixture. Proposals
// loop back through the device's own CraftRaftListener::on_commit, so each committed entry is really applied.

class CraftAppendTest : public CraftPreResolutionTest {
protected:
    void SetUp() override {
        CraftPreResolutionTest::SetUp();
        dev_->set_peer_fetcher(&fetcher_);
        fetcher_.response = {QuorumSlotResponse{}}; // one responder holding nothing
        proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) { loop_back(proposer_, *dev_, h, k); };
    }

    auto do_append(int64_t sync_to, uint64_t token = 0) {
        return homeblocks::detail::sync_get(dev_->append(sync_to, token, dev_->term()));
    }

    // Holds every commit advance until the lock is released: a Sync's apply waits in its own, so the entries committed
    // behind it stay queued. (Its catch-up runs off the queue, so a held fetch no longer holds it.)
    AsyncMutex::Lock hold_commits() {
        auto lock = dev_->commit_mutex().try_lock();
        EXPECT_TRUE(lock.has_value());
        return std::move(*lock);
    }

    // One-block data write at dlsn (write() CRCs the payload, so it needs a real buffer). commit_lsn is the
    // client's piggybacked resolved prefix (-1 = not sent).
    auto do_write(int64_t dlsn, uint64_t term = 0, int64_t commit_lsn = -1) {
        static std::array< uint8_t, k_page_size > buf{};
        sisl::sg_list data;
        data.size = k_page_size;
        data.iovs.push_back(iovec{buf.data(), buf.size()});
        return homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{term, commit_lsn, -1}, dlsn, 0, k_page_size, std::move(data)));
    }

    auto do_resolve(int64_t upto, uint64_t term = 0) {
        return homeblocks::detail::sync_get(dev_->request_resolution(craft::client_hdr{term, -1, -1}, upto));
    }

    // Commit an entry on this member as RAFT would, with no proposal of its own.
    void commit_entry(CraftEntryType type, std::vector< uint8_t > const& key) {
        std::vector< uint8_t > header(sizeof(CraftEntryHeader));
        reinterpret_cast< CraftEntryHeader* >(header.data())->type = type;
        cintrusive< homestore::repl_req_ctx > ctx{};
        dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                        sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    }
    // A Sync from this member's current session.
    void commit_sync(int64_t rs_commit_lsn, std::vector< int64_t > const& empty_slots = {}) {
        std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(empty_slots.size()));
        serialize_sync_rs_commit_lsn(key.data(), rs_commit_lsn, /*client_token=*/0, dev_->term(), empty_slots);
        commit_entry(CraftEntryType::SyncRSCommitLSN, key);
    }
    // At this member's last_append, where a login's poll would settle: never below a committed Sync's watermark.
    void commit_login(uint64_t term) { commit_login(term, dev_->last_append_lsn()); }
    void commit_login(uint64_t term, int64_t rs_commit_lsn) {
        std::vector< uint8_t > key(sizeof(InternalLoginPayload));
        serialize_internal_login(key.data(), /*client_token=*/7, term, rs_commit_lsn);
        commit_entry(CraftEntryType::InternalLogin, key);
    }
    void commit_logout(uint64_t term) {
        std::vector< uint8_t > key(sizeof(InternalLogoutPayload));
        serialize_internal_logout(key.data(), /*client_token=*/7, term);
        commit_entry(CraftEntryType::InternalLogout, key);
    }
};

// ── preconditions ─────────────────────────────────────────────────────────────

TEST_F(CraftAppendTest, UnwiredProposerReturnsNotSupported) {
    dev_->set_raft_proposer(nullptr);

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
}

TEST_F(CraftAppendTest, FollowerReturnsNotLeaderWithoutFetchingOrProposing) {
    proposer_.leader = false;
    dev_->seed_lsns(5, {3});

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
}

TEST_F(CraftAppendTest, NegativeSyncToRejected) {
    auto r = do_append(-1);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
}

// A caller validated term 1, then InternalLogin moved the session to 2: the round must fail rather than
// adopt the new term, and must not claim the single-flight gate on its way out.
TEST_F(CraftAppendTest, CallerTermReplacedByLoginIsRejected) {
    dev_->seed_term(2);
    dev_->seed_lsns(5, {3});

    auto r = homeblocks::detail::sync_get(dev_->append(5, 0, /*term=*/1));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_TRUE(do_append(5).has_value()); // the gate was never claimed: a current-session round proceeds
}

// The entry commits, but InternalLogin replaces the caller's session before append() resumes: the reply belongs to
// that session, so it's STALE_TERM, while the watermark still moves since the entry did commit.
TEST_F(CraftAppendTest, LoginDuringProposalFailsWithStaleTerm) {
    dev_->seed_term(1);
    dev_->seed_lsns(5, {});
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        loop_back(proposer_, *dev_, h, k);
        dev_->seed_term(2);
    };

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), 5);
}

// The entry carries the session it was proposed in, so a login committed ahead of it can reject it.
TEST_F(CraftAppendTest, AppendProposesTheCallersSessionTerm) {
    dev_->seed_term(2);
    dev_->seed_lsns(5, {});

    auto r = do_append(5);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_EQ(decode(proposer_.proposed[0]).term, 2u);
}

// Unlike a login that commits behind the round's Sync (above), one that commits ahead of it replaces the session the
// Sync was proposed in: the Sync is rejected, and the watermark doesn't move.
TEST_F(CraftAppendTest, LoginCommittedAheadOfTheRoundsSyncRejectsIt) {
    dev_->seed_lsns(5, {});
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        commit_login(/*term=*/1);
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), -1);
    EXPECT_EQ(dev_->term(), 1u);
}

// An allocation failure lets pre-resolution return without noticing the term moved; with nothing to propose,
// append() must still not answer for the replaced session.
TEST_F(CraftAppendTest, TermChangeBeforeSkippedProposalFailsWithStaleTerm) {
    dev_->seed_term(1);
    dev_->seed_lsns(5, {0});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 0, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};
    journal_->fail_alloc = true;
    journal_->on_alloc = [this] { dev_->seed_term(2); };

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_TRUE(proposer_.proposed.empty());
}

// Pre-resolution returns normally after a failed allocation that moved the term, and the round still has a verdict
// to propose: append() re-checks the term just before proposing and fails STALE_TERM, proposing nothing.
TEST_F(CraftAppendTest, TermChangeBeforeProposalFailsWithStaleTerm) {
    dev_->seed_term(1);
    dev_->seed_lsns(5, {3, 4});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .is_empty = true},
                                     JournalSlot{.lsn = 4, .lba_off_bytes = 10, .len_bytes = k_page_size}}}};
    journal_->fail_alloc = true;
    journal_->on_alloc = [this] { dev_->seed_term(2); };

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_TRUE(proposer_.proposed.empty());
}

TEST_F(CraftPreResolutionTest, CallerTermReplacedByLoginIsRejected) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_term(2);
    dev_->seed_lsns(5, {3});

    auto r = do_pre_resolve(5, /*term=*/1);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(dev_->is_missing(3));
}

// ── proposing ─────────────────────────────────────────────────────────────────

TEST_F(CraftAppendTest, ProposesWatermarkTokenAndVerdictsThenApplies) {
    dev_->seed_lsns(5, {3}); // 3 lacked by self + the one responder: quorum of 3

    auto r = do_append(5, /*token=*/42);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 5);
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const e = decode(proposer_.proposed[0]);
    EXPECT_EQ(e.type, CraftEntryType::SyncRSCommitLSN);
    EXPECT_EQ(e.rs_commit_lsn, 5);
    EXPECT_EQ(e.client_token, 42u);
    EXPECT_EQ(e.empty_slots, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_empty_slot(3));
    EXPECT_EQ(dev_->commit_lsn(), 5);
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), 5);
}

// N=5, one responder: slot 3 can't be verdicted, so the watermark stops just below it.
TEST_F(CraftAppendTest, ClampsBelowFirstUnresolvedSlot) {
    proposer_.members = 5;
    dev_->seed_lsns(6, {3});

    auto r = do_append(6);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 2);
    EXPECT_TRUE(r->empty_slots.empty());
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_EQ(decode(proposer_.proposed[0]).rs_commit_lsn, 2);
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_TRUE(dev_->is_missing(3));
}

TEST_F(CraftAppendTest, UnresolvedFirstSlotProposesNothing) {
    proposer_.members = 5;
    dev_->seed_lsns(5, {0});

    auto r = do_append(5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, -1);
    EXPECT_TRUE(proposer_.proposed.empty());
}

TEST_F(CraftAppendTest, AlreadyProposedWatermarkSkipsRaftRound) {
    dev_->seed_lsns(5, {});

    ASSERT_TRUE(do_append(5).has_value());
    auto r = do_append(5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 5);
    EXPECT_EQ(proposer_.proposed.size(), 1u);
}

// The reply carries earlier rounds' verdicts too, so a client that lost a reply still learns them.
TEST_F(CraftAppendTest, ReplyIncludesEarlierRoundsVerdicts) {
    dev_->seed_lsns(5, {3});
    ASSERT_TRUE(do_append(5).has_value());

    auto r = do_append(7); // 6 and 7 are beyond the frontier and held by nobody

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 7);
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3, 6, 7}));
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[1]).empty_slots, (std::vector< int64_t >{6, 7}));
}

// Slots pre-resolution fills above the frontier are recorded like write()'s, so applying the entry doesn't
// mark them missing again: commit reaches the watermark without a second fetch or write (C2a).
TEST_F(CraftAppendTest, FilledSlotsAboveFrontierCommitWithoutRefetch) {
    dev_->seed_lsns(5, {});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 6, .lba_off_bytes = 0, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 7, .lba_off_bytes = 0, .len_bytes = k_page_size}}}};
    std::map< int64_t, int > writes;
    journal_->on_write = [&](int64_t lsn) { ++writes[lsn]; };

    auto r = do_append(7);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 7);
    EXPECT_EQ(dev_->last_append_lsn(), 7);
    EXPECT_EQ(dev_->missing_count(), 0u);
    EXPECT_EQ(dev_->commit_lsn(), 7);
    EXPECT_EQ(writes[6], 1);
    EXPECT_EQ(writes[7], 1);
}

// N=5, one responder: 3 stays unresolved while 6 and 7 are filled. A later round asks only about 3; it never
// fetches and writes 6 and 7 again, leaking the earlier copies' blocks (H2).
TEST_F(CraftAppendTest, UnresolvedHoleDoesNotRewriteFilledSlots) {
    proposer_.members = 5;
    dev_->seed_lsns(5, {3});
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 6, .lba_off_bytes = 0, .len_bytes = k_page_size},
                                     JournalSlot{.lsn = 7, .lba_off_bytes = 0, .len_bytes = k_page_size}}}};
    std::map< int64_t, int > writes;
    journal_->on_write = [&](int64_t lsn) { ++writes[lsn]; };

    auto first = do_append(7);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->resolved_upto, 2);

    fetcher_.response = {QuorumSlotResponse{}}; // a responder answers only for the slots it's asked about
    auto second = do_append(7);

    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(fetcher_.last_requested, (std::vector< int64_t >{3}));
    EXPECT_EQ(writes[6], 1);
    EXPECT_EQ(writes[7], 1);
}

// A committed SyncRSCommitLSN(5) settled 4 and 5 as present, but this node's catch-up failed so it still lacks
// them. A later round where a quorum lacks them must not vote them Empty: the earlier entry already settled
// them (C2b).
TEST_F(CraftAppendTest, NoFreshEmptyAtOrBelowAppliedWatermark) {
    dev_->seed_lsns(3, {});
    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = CraftEntryType::SyncRSCommitLSN;
    std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(0));
    serialize_sync_rs_commit_lsn(key.data(), /*rs_commit_lsn=*/5, /*client_token=*/0, /*term=*/0, {});
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                    sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    ASSERT_TRUE(dev_->is_missing(4)); // catch-up failed: the mock's fetch_data is unsupported
    ASSERT_TRUE(dev_->is_missing(5));

    auto r = do_append(5); // the one responder lacks 4 and 5 too: self + 1 is a quorum of 3

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->resolved_upto, 3);
    for (auto const& entry : proposer_.proposed)
        EXPECT_TRUE(decode(entry).empty_slots.empty());
    EXPECT_FALSE(dev_->is_empty_slot(4));
    EXPECT_TRUE(dev_->is_missing(4));
    EXPECT_TRUE(dev_->is_missing(5));
}

// The same floor holds while that Sync is still waiting in the apply queue: it settled its slots as present when it
// committed, so a round must not vote them Empty before the queue reaches it. Sync(3)'s apply is held, Sync(5) is
// queued behind it, and the responder lacks 3..5 (self + 1 is a quorum of 3).
TEST_F(CraftAppendTest, NoFreshEmptyAtOrBelowQueuedWatermark) {
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    commit_sync(3); // held in its commit advance
    commit_sync(5); // queued behind it

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3, 4, 5}));

    held.reset();
}

// A verdict voting slot 0 Empty applies while write(0) is inside write_slot. The write must not be acked (every
// replica discards the slot), and its blocks are freed once: apply skipped them, since the slot was still missing.
TEST_F(CraftAppendTest, WriteVotedEmptyWhileInFlightIsRejectedAndFreed) {
    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = CraftEntryType::SyncRSCommitLSN;
    std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(1));
    serialize_sync_rs_commit_lsn(key.data(), /*rs_commit_lsn=*/0, /*client_token=*/0, /*term=*/0, {0});
    journal_->on_write = [&](int64_t lsn) {
        if (lsn != 0) return;
        cintrusive< homestore::repl_req_ctx > ctx{};
        dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                        sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    };

    auto w = do_write(0);

    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));
    EXPECT_TRUE(dev_->is_empty_slot(0));
    EXPECT_FALSE(dev_->is_missing(0));
    EXPECT_EQ(journal_->free_data_calls, 1);
}

// With a state store the write's blocks are freed once the verdict is durable -- or leak if it can't be made durable,
// rather than be freed a second time by a restart replaying the Sync.
TEST_F(CraftAppendTest, WriteVotedEmptyWhileInFlightIsFreedOnlyOnceTheVerdictIsDurable) {
    for (bool const durable : {true, false}) {
        auto* store = with_store();
        store->fail_persist = !durable;
        std::vector< uint8_t > header(sizeof(CraftEntryHeader));
        reinterpret_cast< CraftEntryHeader* >(header.data())->type = CraftEntryType::SyncRSCommitLSN;
        std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(1));
        serialize_sync_rs_commit_lsn(key.data(), /*rs_commit_lsn=*/0, /*client_token=*/0, /*term=*/0, {0});
        journal_->on_write = [&](int64_t lsn) {
            if (lsn != 0) return;
            cintrusive< homestore::repl_req_ctx > ctx{};
            dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                            sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
        };

        auto w = do_write(0);

        ASSERT_FALSE(w.has_value());
        EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));
        EXPECT_EQ(journal_->free_data_calls, durable ? 1 : 0) << "durable=" << durable;
        if (durable) {
            ASSERT_TRUE(store->saved.has_value());
            EXPECT_EQ(store->saved->empty_lsns, (std::set< int64_t >{0}));
        }
        EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{});
    }
}

// ── failures ──────────────────────────────────────────────────────────────────

TEST_F(CraftAppendTest, PreResolutionFailurePropagatesWithoutProposal) {
    dev_->seed_lsns(5, {3});
    fetcher_.should_fail = true;

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_TRUE(proposer_.proposed.empty());
}

// Leadership lost after pre-resolution (here, while it journals a fetched slot) -- caught right before proposing.
TEST_F(CraftAppendTest, LeadershipLostBeforeProposeReturnsNotLeader) {
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 0, .len_bytes = 4096}}}};
    journal_->on_write = [this](int64_t) { proposer_.leader = false; };

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), -1);
}

// A failed proposal propagates, doesn't advance the watermark, and releases the single-flight gate.
TEST_F(CraftAppendTest, ProposeFailurePropagatesAndReleasesGate) {
    dev_->seed_lsns(5, {});
    proposer_.fail = true;

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), -1);

    proposer_.fail = false;
    EXPECT_TRUE(do_append(5).has_value());
}

// A proposal that misses its deadline reports timed_out ("outcome unknown"), leaves the watermark alone, and releases
// the single-flight gate: the next round proposes the same watermark again rather than skipping it.
TEST_F(CraftAppendTest, ProposeTimeoutReleasesGateAndNextRoundReproposes) {
    dev_->seed_lsns(5, {});
    proposer_.time_out = true;

    auto r = do_append(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(proposer_.proposed.size(), 1u); // it did reach the log
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), -1);

    proposer_.time_out = false;
    ASSERT_TRUE(do_append(5).has_value());
    EXPECT_EQ(proposer_.proposed.size(), 2u); // re-proposed, not skipped
    EXPECT_EQ(dev_->last_proposed_sync_lsn(), 5);
}

// A timed-out entry may still commit. Two rounds time out carrying the same Empty verdict (the leader still lacks
// slot 3 when the second one resolves), then both commit in log order. The second verdict lands at or below the
// commit point the first one advanced, which must not fault the partition: the slot is already Empty.
TEST_F(CraftAppendTest, TimedOutVerdictCommittingLateThenReproposedIsHarmless) {
    dev_->seed_lsns(5, {3}); // 3 lacked by self + the one responder: quorum of 3
    proposer_.time_out = true;
    ASSERT_FALSE(do_append(5).has_value());
    ASSERT_FALSE(do_append(5).has_value()); // re-proposed before the first entry applied
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[0]).empty_slots, (std::vector< int64_t >{3}));
    EXPECT_EQ(decode(proposer_.proposed[1]).empty_slots, (std::vector< int64_t >{3}));

    for (auto& [header, key] : proposer_.proposed) // both commit, in log order
        proposer_.on_commit(sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                            sisl::blob{key.data(), static_cast< uint32_t >(key.size())});

    EXPECT_FALSE(dev_->is_faulted());
    EXPECT_TRUE(dev_->is_empty_slot(3));
    EXPECT_EQ(dev_->commit_lsn(), 5);
}

// A second append() while one is in flight (here, issued from inside the first one's commit) is rejected.
TEST_F(CraftAppendTest, ConcurrentAppendRejected) {
    dev_->seed_lsns(5, {});
    std::optional< result< craft::resolution_result > > nested; // set inside on_commit
    auto const loopback = proposer_.on_commit;
    proposer_.on_commit = [&](sisl::blob const& h, sisl::blob const& k) {
        nested = homeblocks::detail::sync_get(dev_->append(5, 0, dev_->term()));
        loopback(h, k);
    };

    auto r = do_append(5);

    ASSERT_TRUE(r.has_value());
    ASSERT_TRUE(nested.has_value());
    ASSERT_FALSE(nested->has_value());
    EXPECT_EQ(nested->error(), std::make_error_condition(std::errc::operation_in_progress));
}

// ── periodic trigger (write()) ────────────────────────────────────────────────

// Each write piggybacks the previous slot as commit_lsn (one write in flight), so every periodic round
// syncs to the client's confirmed prefix, one behind the leader's last_append_lsn.
TEST_F(CraftAppendTest, PeriodicTriggerFiresEveryIntervalOnLeader) {
    dev_->set_sync_lsn_interval(4);

    for (int64_t dlsn = 0; dlsn <= 2; ++dlsn)
        ASSERT_TRUE(do_write(dlsn, 0, /*commit_lsn=*/dlsn - 1).has_value());
    EXPECT_TRUE(proposer_.proposed.empty());

    ASSERT_TRUE(do_write(3, 0, /*commit_lsn=*/2).has_value()); // 4 LSNs appended since the last attempt
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_EQ(decode(proposer_.proposed[0]).rs_commit_lsn, 2); // the client's prefix, not last_append (3)
    EXPECT_EQ(dev_->commit_lsn(), 2);

    for (int64_t dlsn = 4; dlsn <= 7; ++dlsn)
        ASSERT_TRUE(do_write(dlsn, 0, /*commit_lsn=*/dlsn - 1).has_value());
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[1]).rs_commit_lsn, 6);
}

// The C1 race: slot 3 is still in flight (a gap below the leader's last_append_lsn) when the round runs.
// The client's commit_lsn (2) stops below it, so the round never examines 3 and can't vote it Empty.
TEST_F(CraftAppendTest, PeriodicTriggerNeverReachesPastClientCommit) {
    dev_->set_sync_lsn_interval(4);

    for (int64_t dlsn = 0; dlsn <= 2; ++dlsn)
        ASSERT_TRUE(do_write(dlsn, 0, /*commit_lsn=*/dlsn - 1).has_value());
    ASSERT_TRUE(do_write(4, 0, /*commit_lsn=*/2).has_value()); // 3 still in flight

    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const e = decode(proposer_.proposed[0]);
    EXPECT_EQ(e.rs_commit_lsn, 2);
    EXPECT_TRUE(e.empty_slots.empty());
    EXPECT_EQ(fetcher_.call_count, 0); // slot 3 was never a candidate
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_FALSE(dev_->is_empty_slot(3));
}

// A client that hasn't sent a commit_lsn yet has confirmed nothing: the cadence fires, but nothing is proposed.
TEST_F(CraftAppendTest, PeriodicTriggerProposesNothingWithoutClientCommit) {
    dev_->set_sync_lsn_interval(4);

    for (int64_t dlsn = 0; dlsn <= 7; ++dlsn)
        ASSERT_TRUE(do_write(dlsn).has_value());

    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(fetcher_.call_count, 0);
}

TEST_F(CraftAppendTest, PeriodicTriggerNeverFiresOnFollower) {
    dev_->set_sync_lsn_interval(4);
    proposer_.leader = false;

    for (int64_t dlsn = 0; dlsn <= 7; ++dlsn)
        ASSERT_TRUE(do_write(dlsn).has_value());

    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(fetcher_.call_count, 0);
}

// A lagging leader: the client confirmed slot 1, but this leader missed it and can't fetch it (N=5, one
// responder), so the proposed watermark stays below the hole. The next periodic attempt still waits a full
// interval rather than retrying on every write.
TEST_F(CraftAppendTest, PeriodicTriggerThrottledWhileHoleUnresolved) {
    dev_->set_sync_lsn_interval(4);
    proposer_.members = 5;

    ASSERT_TRUE(do_write(0).has_value());
    ASSERT_TRUE(do_write(2, 0, /*commit_lsn=*/0).has_value()); // 1 is a hole on this leader
    ASSERT_TRUE(do_write(3, 0, /*commit_lsn=*/2).has_value()); // the client has resolved 1 and 2
    EXPECT_EQ(fetcher_.call_count, 1);
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_EQ(decode(proposer_.proposed[0]).rs_commit_lsn, 0); // clamped below the hole

    for (int64_t dlsn = 4; dlsn <= 6; ++dlsn)
        ASSERT_TRUE(do_write(dlsn, 0, /*commit_lsn=*/dlsn - 1).has_value());
    EXPECT_EQ(fetcher_.call_count, 1);

    ASSERT_TRUE(do_write(7, 0, /*commit_lsn=*/6).has_value());
    EXPECT_EQ(fetcher_.call_count, 2);
    EXPECT_EQ(proposer_.proposed.size(), 1u); // still clamped at 0: nothing new to propose
}

// truncate() rolls the append frontier back below the periodic baseline: the baseline must follow it down, or
// periodic rounds stay off until writes climb back past where it was.
TEST_F(CraftAppendTest, TruncateClampsPeriodicBaseline) {
    dev_->set_sync_lsn_interval(4);
    // Nothing confirmed by the client, so two attempts move the baseline to 7 without proposing.
    for (int64_t dlsn = 0; dlsn <= 7; ++dlsn)
        ASSERT_TRUE(do_write(dlsn).has_value());
    ASSERT_TRUE(proposer_.proposed.empty());

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->truncate(1)).has_value());

    for (int64_t dlsn = 2; dlsn <= 5; ++dlsn)
        ASSERT_TRUE(do_write(dlsn, 0, /*commit_lsn=*/dlsn - 1).has_value());
    ASSERT_EQ(proposer_.proposed.size(), 1u); // 4 past the clamped baseline (1)
    EXPECT_EQ(decode(proposer_.proposed[0]).rs_commit_lsn, 4);
}

// The piggybacked commit_lsn never regresses on a stale/reordered message, ignores the "not sent" -1, and
// starts over when InternalLogin opens a new session.
TEST_F(CraftAppendTest, ClientCommitLsnIsMaxMonotonicAndResetByLogin) {
    EXPECT_EQ(dev_->client_commit_lsn(), -1);

    ASSERT_TRUE(do_write(0, 0, /*commit_lsn=*/-1).has_value());
    EXPECT_EQ(dev_->client_commit_lsn(), -1);
    ASSERT_TRUE(do_write(4, 0, /*commit_lsn=*/3).has_value());
    EXPECT_EQ(dev_->client_commit_lsn(), 3);
    ASSERT_TRUE(do_write(5, 0, /*commit_lsn=*/1).has_value()); // reordered: older prefix
    EXPECT_EQ(dev_->client_commit_lsn(), 3);

    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = CraftEntryType::InternalLogin;
    std::vector< uint8_t > key(sizeof(InternalLoginPayload));
    // At this member's last_append, where a login's poll would settle: commit_lsn is 0, so -1 would fault.
    serialize_internal_login(key.data(), /*client_token=*/9, /*term=*/2, /*rs_commit_lsn=*/5);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                    sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    EXPECT_EQ(dev_->client_commit_lsn(), -1);
}

// ── client-requested (request_resolution) ─────────────────────────────────────

TEST_F(CraftAppendTest, ResolveOnFollowerReturnsNotLeader) {
    proposer_.leader = false;

    auto r = do_resolve(5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
}

TEST_F(CraftAppendTest, ResolveWithStaleTermRejected) {
    dev_->seed_term(3);
    dev_->seed_lsns(5, {3});

    auto r = do_resolve(5, /*term=*/2);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(fetcher_.call_count, 0);
}

TEST_F(CraftAppendTest, ResolveNegativeUptoRejected) {
    auto r = do_resolve(-1);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
}

// The failed-write flow: the round voids slot 3, and a late write into it is then rejected.
TEST_F(CraftAppendTest, ResolveVerdictsEmptyAndLateWriteIsRejected) {
    dev_->seed_lsns(5, {3});

    auto r = do_resolve(5);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->resolved_upto, 5);
    EXPECT_EQ(r->empty_slots, (std::vector< int64_t >{3}));

    auto w = do_write(3);
    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), make_error_condition(volume_error::EMPTY_SLOT));
}

// The proposed entry carries the session's client_token, set by the last InternalLogin.
TEST_F(CraftAppendTest, ResolveProposesSessionClientToken) {
    std::vector< uint8_t > header(sizeof(CraftEntryHeader));
    reinterpret_cast< CraftEntryHeader* >(header.data())->type = CraftEntryType::InternalLogin;
    std::vector< uint8_t > key(sizeof(InternalLoginPayload));
    serialize_internal_login(key.data(), /*client_token=*/99, /*term=*/4, /*rs_commit_lsn=*/-1);
    cintrusive< homestore::repl_req_ctx > ctx{};
    dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                    sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    dev_->seed_lsns(5, {});

    auto r = do_resolve(5, /*term=*/4);

    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_EQ(decode(proposer_.proposed[0]).client_token, 99u);
}

// A round's fills journal slots: the install barrier waits for a round in progress (here, held in its quorum fetch,
// where a fill would come from), and admits none behind it.
TEST_F(CraftAppendTest, TheInstallBarrierWaitsForARoundAndAdmitsNone) {
    dev_->seed_lsns(5, {3});
    fetcher_.hold_quorum_fetch = true;
    bool round_done = false;
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, bool& done) -> async_status {
        (void)co_await dev->append(/*sync_to=*/5, /*client_token=*/0, /*term=*/0);
        done = true;
        co_return ok();
    }(dev_, round_done));
    ASSERT_FALSE(round_done); // held in its quorum fetch

    auto const held = dev_->begin_snapshot_install(std::chrono::milliseconds{200}, 100);
    ASSERT_FALSE(held) << "the barrier went up over a round in progress";
    EXPECT_EQ(held.error(), std::errc::timed_out);
    EXPECT_FALSE(dev_->snapshot_installing()) << "lowered again";

    fetcher_.quorum_gate.complete(true);
    ASSERT_TRUE(round_done);
    auto const p = dev_->begin_snapshot_install(std::chrono::seconds{1}, 100);
    ASSERT_TRUE(p) << p.error().message();
    auto const behind = homeblocks::detail::sync_get(dev_->append(/*sync_to=*/5, /*client_token=*/0, /*term=*/0));
    ASSERT_FALSE(behind);
    EXPECT_EQ(behind.error(), make_error_condition(volume_error::OFFLINE)) << "no round behind the barrier";
}

// A Resolve that arrives while a round is running waits its turn, rather than failing operation_in_progress and
// leaving the client's failed slot unresolved until its next failed write.
TEST_F(CraftAppendTest, ResolveWaitsForARunningRound) {
    dev_->seed_lsns(5, {3});
    fetcher_.hold_quorum_fetch = true;
    bool round_done = false, resolve_done = false;
    std::error_condition round_outcome, resolve_outcome;
    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, bool& done, std::error_condition& outcome) -> async_status {
            auto r = co_await dev->append(/*sync_to=*/5, /*client_token=*/0, /*term=*/0);
            outcome = r ? std::error_condition{} : r.error();
            done = true;
            co_return ok();
        }(dev_, round_done, round_outcome));
    ASSERT_FALSE(round_done); // held in its quorum fetch

    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, bool& done, std::error_condition& outcome) -> async_status {
            auto r = co_await dev->request_resolution(craft::client_hdr{0, -1, -1}, /*upto=*/5);
            outcome = r ? std::error_condition{} : r.error();
            done = true;
            co_return ok();
        }(dev_, resolve_done, resolve_outcome));
    EXPECT_FALSE(resolve_done); // waits for the round

    fetcher_.quorum_gate.complete(true);

    ASSERT_TRUE(round_done);
    EXPECT_EQ(round_outcome, std::error_condition{});
    ASSERT_TRUE(resolve_done);
    EXPECT_EQ(resolve_outcome, std::error_condition{}) << resolve_outcome.message();
}

// A Resolve that waited re-checks before it runs: the round it waited out may have changed things. Here this member
// lost its leadership meanwhile, so it neither fetches nor proposes.
TEST_F(CraftAppendTest, ResolveRechecksAfterWaiting) {
    dev_->seed_lsns(5, {3});
    std::optional< AsyncMutex::Lock > holder = homeblocks::detail::sync_get(watermark_mu().lock());
    bool done = false;
    std::error_condition outcome;
    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, bool& done, std::error_condition& outcome) -> async_status {
            auto r = co_await dev->request_resolution(craft::client_hdr{0, -1, -1}, /*upto=*/5);
            outcome = r ? std::error_condition{} : r.error();
            done = true;
            co_return ok();
        }(dev_, done, outcome));
    ASSERT_FALSE(done);

    proposer_.leader = false;
    holder.reset();

    ASSERT_TRUE(done);
    EXPECT_EQ(outcome, craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
}

// ── the watermark mutex against a login (SDSTOR-22891) ─────────────────────────

// While a login holds the watermark, no round runs: append() fails operation_in_progress, and the periodic trigger
// skips.
TEST_F(CraftAppendTest, RoundsDontRunWhileALoginHoldsTheWatermark) {
    dev_->seed_lsns(5, {3});
    dev_->set_sync_lsn_interval(1);
    auto login = homeblocks::detail::sync_get(watermark_mu().lock());

    auto r = do_append(5);
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::operation_in_progress));
    ASSERT_TRUE(do_write(6, 0, /*commit_lsn=*/5).has_value()); // would trigger a periodic round
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
}

// A login that arrives during a round waits it out, then holds the watermark.
TEST_F(CraftAppendTest, LoginWaitsOutARunningRound) {
    dev_->seed_lsns(5, {3});
    fetcher_.hold_quorum_fetch = true;
    bool round_done = false;
    std::error_condition round_outcome;
    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, bool& done, std::error_condition& outcome) -> async_status {
            auto r = co_await dev->append(/*sync_to=*/5, /*client_token=*/0, /*term=*/0);
            outcome = r ? std::error_condition{} : r.error();
            done = true;
            co_return ok();
        }(dev_, round_done, round_outcome));
    std::optional< AsyncMutex::Lock > login;
    homeblocks::detail::detach(
        [](AsyncMutex& mu, std::optional< AsyncMutex::Lock >& held) -> sisl::async::task< void > {
            held = co_await mu.lock();
        }(watermark_mu(), login));
    EXPECT_FALSE(login.has_value()); // the round holds it

    fetcher_.quorum_gate.complete(true);

    ASSERT_TRUE(round_done);
    EXPECT_EQ(round_outcome, std::error_condition{});
    ASSERT_TRUE(login.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 5); // the round's Sync landed before the login holds the watermark
}

// ── a committed login fences the old session (SDSTOR-26655) ───────────────────
//
// Each test holds a Sync(5) apply in its commit advance (slots 3..5 are missing), so an InternalLogin committed behind
// it stays queued: its fence is up, but the device's term is still the old session's.

// An old-session round is rejected from the login's commit, before it fetches or proposes anything.
TEST_F(CraftAppendTest, QueuedLoginFencesOldSessionRounds) {
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    commit_sync(5);  // held in its commit advance
    commit_login(5); // queued behind it
    ASSERT_EQ(dev_->term(), 0u);
    auto const stale = craft::make_error_condition(craft::craft_error::STALE_TERM);

    auto a = do_append(5);
    ASSERT_FALSE(a.has_value());
    EXPECT_EQ(a.error(), stale);
    auto r = do_resolve(5, /*term=*/0);
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale);
    auto p = do_pre_resolve(/*upto=*/5);
    ASSERT_FALSE(p.has_value());
    EXPECT_EQ(p.error(), stale);
    EXPECT_EQ(fetcher_.call_count, 0);
    EXPECT_TRUE(proposer_.proposed.empty());

    held.reset();
}

// A round already past its first check when the login commits stops at the next one, writing nothing.
TEST_F(CraftAppendTest, LoginCommittedDuringFetchStopsOldSessionRound) {
    dev_->seed_lsns(2, {});
    auto held = hold_commits();
    commit_sync(5); // held in its commit advance
    fetcher_.response = {
        QuorumSlotResponse{.slots = {JournalSlot{.lsn = 3, .lba_off_bytes = 1, .len_bytes = k_page_size}}}};
    fetcher_.on_fetch = [this] { commit_login(5); }; // queued behind the Sync

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(journal_->has_slot(3));
    EXPECT_TRUE(dev_->is_missing(3));
    EXPECT_EQ(dev_->term(), 0u); // stopped by the fence, not by the login's apply

    fetcher_.on_fetch = nullptr;
    held.reset();
}

// ── a fence landing between a write's post-flight check and its ack (SDSTOR-22889) ──
//
// In production the window is the piggybacked commit(); here it's the periodic round write(3) triggers, whose fetch
// raises the fence. Slot 1 is a hole, so the round fetches. Either way the slot stays published; only the ack goes.

// A login poll quiesces the write's term.
TEST_F(CraftAppendTest, WriteQuiescedBeforeItsAckIsNotAcked) {
    dev_->set_sync_lsn_interval(4);
    ASSERT_TRUE(do_write(0, 0).has_value());
    ASSERT_TRUE(do_write(2, 0).has_value());
    fetcher_.on_fetch = [this] {
        ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    };

    auto w = do_write(3, 0, /*commit_lsn=*/2);

    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_TRUE(journal_->has_slot(3));
    fetcher_.on_fetch = nullptr;
}

// A login commits, ending the write's session.
TEST_F(CraftAppendTest, WriteWhoseSessionEndsBeforeItsAckIsNotAcked) {
    dev_->set_sync_lsn_interval(4);
    ASSERT_TRUE(do_write(0, 0).has_value());
    ASSERT_TRUE(do_write(2, 0).has_value());
    fetcher_.on_fetch = [this] { commit_login(5); };

    auto w = do_write(3, 0, /*commit_lsn=*/2);

    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_TRUE(journal_->has_slot(3));
    fetcher_.on_fetch = nullptr;
}

// ── fence matrix (SDSTOR-26655, SDSTOR-22889, SDSTOR-22892) ───────────────────
//
// What each entry point does while a fence is up, and once it has settled. Each cell raises one fence and calls one
// entry point, then settles the fence and calls it again. A new fence or entry point adds its cells here, so a change
// to what a fence covers, or when, fails a cell.
//
// Start: slots 0..2 appended, session term 0. The fences:
//   queued_sync   SyncRSCommitLSN(rs=5, Empty={4}), committed with the apply queue paused; settles when it applies
//   queued_login  InternalLogin(term=5), committed with the apply queue paused; settles when it applies
//   quiesce       a login poll (GetRSCommitLSN, is_login) at term 0; settles when the login's InternalLogin applies
//   plain_poll    a watchdog poll (GetRSCommitLSN, not is_login), which fences nothing
//   stale_login   InternalLogin(term=0), not newer than the session, committed with the apply queue paused; its apply
//                 ignores it, so it fences nothing
//   truncating_login  InternalLogin(term=5, rs=1), below this member's last_append, committed with the apply queue
//                 paused: it also drops slot 2 at commit; settles when it applies
//   logout        InternalLogout of session 5 (installed first, so the session term isn't 0); settles when a
//                 replacement login (term 6) installs. Its cells call as session 5, and their "new term" is 6.
// Outcomes that aren't errors are tested on their own: the voided slot's overlay entry
// (QueuedSyncVerdictStopsServingVoidedSlotAtCommit) and the queued watermark (NoFreshEmptyAtOrBelowQueuedWatermark).
// A cell that proposes (resolve, append) tests the entry point's checks up to its proposal: with the apply queue
// paused, the mock returns the proposal once its entry commits. That a proposal waits for its apply is tested in
// test_craft_raft_entries.cpp (InternalLoginWaitsForSuspendedSyncApply).

constexpr uint64_t k_new_term{5}; // the login's term

enum class Fence { queued_sync, queued_login, quiesce, plain_poll, stale_login, truncating_login, logout };
enum class Call { write, write_voided_slot, write_new_term, read, keep_alive, resolve, append, pre_resolve };

struct FenceCell {
    char const* name;
    Fence fence;
    Call call;
    std::error_condition while_fenced; // {} = accepted
    std::error_condition once_settled;
};
void PrintTo(FenceCell const& cell, std::ostream* os) { *os << cell.name; }

std::vector< FenceCell > fence_cells() {
    auto const stale = craft::make_error_condition(craft::craft_error::STALE_TERM);
    auto const empty_slot = make_error_condition(volume_error::EMPTY_SLOT);
    auto const no_index = std::make_error_condition(std::errc::not_supported); // read() got past its term check
    return {
        // A Sync doesn't fence the session; its verdicts fence the slots they void.
        {"Sync_Write", Fence::queued_sync, Call::write, {}, {}},
        {"Sync_WriteVoidedSlot", Fence::queued_sync, Call::write_voided_slot, empty_slot, empty_slot},
        // A login fences the old session's writes, reads and leader rounds at commit: unlike a quiesce, it can't be
        // undone, and its truncation may drop an LBA's newest version until the apply. keep_alive isn't fenced: like
        // the new term's writes, it changes over when the login applies.
        {"Login_Write", Fence::queued_login, Call::write, stale, stale},
        {"Login_WriteNewTerm", Fence::queued_login, Call::write_new_term, stale, {}},
        {"Login_Read", Fence::queued_login, Call::read, stale, stale},
        {"Login_KeepAlive", Fence::queued_login, Call::keep_alive, {}, stale},
        {"Login_Resolve", Fence::queued_login, Call::resolve, stale, stale},
        {"Login_Append", Fence::queued_login, Call::append, stale, stale},
        {"Login_PreResolve", Fence::queued_login, Call::pre_resolve, stale, stale},
        // A quiesce fences the old session's writes only. The rest of its IO, and its leader rounds, go on until the
        // login applies.
        {"Quiesce_Write", Fence::quiesce, Call::write, stale, stale},
        {"Quiesce_WriteNewTerm", Fence::quiesce, Call::write_new_term, stale, {}},
        {"Quiesce_Read", Fence::quiesce, Call::read, no_index, stale},
        {"Quiesce_KeepAlive", Fence::quiesce, Call::keep_alive, {}, stale},
        {"Quiesce_Resolve", Fence::quiesce, Call::resolve, {}, stale},
        {"Quiesce_Append", Fence::quiesce, Call::append, {}, stale},
        {"Quiesce_PreResolve", Fence::quiesce, Call::pre_resolve, {}, stale},
        // A watchdog poll never quiesces.
        {"Poll_Write", Fence::plain_poll, Call::write, {}, {}},
        // A login that isn't newer neither fences the session at commit nor replaces it at apply. The entry points
        // can't see the token it leaves alone: test_craft_raft_entries.cpp checks that.
        {"StaleLogin_Write", Fence::stale_login, Call::write, {}, {}},
        {"StaleLogin_Read", Fence::stale_login, Call::read, no_index, no_index},
        {"StaleLogin_KeepAlive", Fence::stale_login, Call::keep_alive, {}, {}},
        {"StaleLogin_Resolve", Fence::stale_login, Call::resolve, {}, {}},
        {"StaleLogin_Append", Fence::stale_login, Call::append, {}, {}},
        {"StaleLogin_PreResolve", Fence::stale_login, Call::pre_resolve, {}, {}},
        // A login that also truncates this member fences exactly as one that doesn't.
        {"TruncatingLogin_Write", Fence::truncating_login, Call::write, stale, stale},
        {"TruncatingLogin_WriteNewTerm", Fence::truncating_login, Call::write_new_term, stale, {}},
        {"TruncatingLogin_Read", Fence::truncating_login, Call::read, stale, stale},
        {"TruncatingLogin_KeepAlive", Fence::truncating_login, Call::keep_alive, {}, stale},
        {"TruncatingLogin_PreResolve", Fence::truncating_login, Call::pre_resolve, stale, stale},
        // A logout ends the session for everything its client sends, keep_alive included, because no client owns the
        // volume after it. A replacement login's own resolution of that session (pre_resolve) is still allowed,
        // because it is what settles the ended session for the next one. Once that login installs, the old session
        // is replaced as by any login.
        {"Logout_Write", Fence::logout, Call::write, stale, stale},
        {"Logout_WriteNewTerm", Fence::logout, Call::write_new_term, stale, {}},
        {"Logout_Read", Fence::logout, Call::read, stale, stale},
        {"Logout_KeepAlive", Fence::logout, Call::keep_alive, stale, stale},
        {"Logout_Resolve", Fence::logout, Call::resolve, stale, stale},
        {"Logout_Append", Fence::logout, Call::append, stale, stale},
        {"Logout_PreResolve", Fence::logout, Call::pre_resolve, {}, stale},
    };
}

class CraftFenceMatrixTest : public CraftAppendTest, public ::testing::WithParamInterface< FenceCell > {
protected:
    void raise_fence() {
        switch (GetParam().fence) {
        case Fence::queued_sync:
            dev_->pause_apply();
            commit_sync(/*rs_commit_lsn=*/5, /*empty_slots=*/{4});
            break;
        case Fence::queued_login:
            dev_->pause_apply();
            commit_login(k_new_term);
            break;
        case Fence::stale_login:
            dev_->pause_apply();
            commit_login(/*term=*/0);
            break;
        case Fence::truncating_login:
            dev_->pause_apply();
            commit_login(k_new_term, /*rs_commit_lsn=*/1);
            EXPECT_EQ(dev_->last_append_lsn(), 1); // slot 2 dropped at commit
            break;
        case Fence::logout:
            commit_login(k_new_term);
            ASSERT_EQ(dev_->term(), k_new_term);
            commit_logout(k_new_term);
            ASSERT_TRUE(dev_->logged_out());
            break;
        case Fence::quiesce:
        case Fence::plain_poll:
            ASSERT_TRUE(homeblocks::detail::sync_get(
                            dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/GetParam().fence == Fence::quiesce))
                            .has_value());
            if (GetParam().fence == Fence::quiesce) { ASSERT_EQ(dev_->fence_term(), 1u); }
            break;
        }
    }

    void settle_fence() {
        switch (GetParam().fence) {
        case Fence::queued_sync:
        case Fence::queued_login:
        case Fence::stale_login:
        case Fence::truncating_login:
            dev_->resume_apply();
            break;
        case Fence::quiesce:
            commit_login(k_new_term);
            break;
        case Fence::plain_poll:
            break;
        case Fence::logout:
            commit_login(k_new_term + 1);
            break;
        }
    }

    // The cell's entry point, called by the old session (term 0) unless it says otherwise. Phase 0 runs while the
    // fence is up, phase 1 once it has settled; each phase writes its own dlsn.
    std::error_condition call(int phase) {
        auto const outcome = [](auto const& r) { return r ? std::error_condition{} : r.error(); };
        // The session the cell's calls come from, and the next one: a logout needs a real session to end.
        uint64_t const old_term = GetParam().fence == Fence::logout ? k_new_term : 0;
        uint64_t const new_term = GetParam().fence == Fence::logout ? k_new_term + 1 : k_new_term;
        craft::client_hdr const old_session{old_term, -1, -1};
        switch (GetParam().call) {
        case Call::write:
            return outcome(do_write(/*dlsn=*/8 + phase, old_term));
        case Call::write_voided_slot:
            return outcome(do_write(/*dlsn=*/4, old_term));
        case Call::write_new_term:
            return outcome(do_write(/*dlsn=*/8 + phase, new_term));
        case Call::read: {
            static std::array< uint8_t, k_page_size > buf{};
            sisl::sg_list dest;
            dest.size = k_page_size;
            dest.iovs.push_back(iovec{buf.data(), buf.size()});
            return outcome(homeblocks::detail::sync_get(
                dev_->read(old_session, /*read_lsn=*/2, /*addr=*/0, k_page_size, std::move(dest))));
        }
        case Call::keep_alive:
            return outcome(homeblocks::detail::sync_get(dev_->keep_alive(old_session)));
        case Call::resolve:
            return outcome(do_resolve(/*upto=*/5, old_term));
        case Call::append:
            return outcome(homeblocks::detail::sync_get(dev_->append(/*sync_to=*/5, /*client_token=*/0, old_term)));
        case Call::pre_resolve:
            return outcome(do_pre_resolve(/*upto=*/5, old_term));
        }
        return std::make_error_condition(std::errc::invalid_argument);
    }
};

TEST_P(CraftFenceMatrixTest, WhileFencedThenOnceSettled) {
    auto const& cell = GetParam();
    dev_->seed_lsns(2, {});
    raise_fence();
    ASSERT_FALSE(HasFatalFailure());

    auto const fenced = call(0);
    EXPECT_EQ(fenced, cell.while_fenced) << "while fenced, got \"" << fenced.message() << "\", want \""
                                         << cell.while_fenced.message() << "\"";
    settle_fence();
    auto const settled = call(1);
    EXPECT_EQ(settled, cell.once_settled)
        << "once settled, got \"" << settled.message() << "\", want \"" << cell.once_settled.message() << "\"";
}

INSTANTIATE_TEST_SUITE_P(Cells, CraftFenceMatrixTest, ::testing::ValuesIn(fence_cells()),
                         [](auto const& info) { return std::string{info.param.name}; });

// ── Case 7: a joiner ─────────────────────────────────────────────────────────
//
// A replica that joined empty (a replacement member) holds nothing below the client's swap to it: every slot went to
// the member it replaces, and an acked one may be on just one other member. Until it holds every slot below the first
// write the client sent it directly, its lack of a slot is no evidence.

// One-block client write at dlsn in the device's session.
auto client_write(CraftReplDev& dev, int64_t dlsn) {
    static std::array< uint8_t, k_page_size > buf{};
    sisl::sg_list data;
    data.size = k_page_size;
    data.iovs.push_back(iovec{buf.data(), buf.size()});
    return homeblocks::detail::sync_get(
        dev.write(craft::client_hdr{dev.term(), -1, -1}, dlsn, 0, k_page_size, std::move(data)));
}

TEST_F(CraftPreResolutionTest, AJoinerIsMarkedDurablyAndPendingUntilItHoldsTheSlotsUpToTheSwapPoint) {
    auto* store = with_store();
    EXPECT_FALSE(dev_->pending_joiner()) << "an original member";
    ASSERT_TRUE(dev_->mark_joiner());
    ASSERT_TRUE(store->saved);
    EXPECT_EQ(store->saved->joiner, 1) << "durable before it serves";
    EXPECT_TRUE(dev_->pending_joiner()) << "the client hasn't said where it swapped it in";
    EXPECT_EQ(dev_->first_target(), -1);

    // The client sends it writes above J, and some at or below: none of them is the swap point.
    ASSERT_TRUE(client_write(*dev_, 3));
    ASSERT_TRUE(client_write(*dev_, 7));
    EXPECT_EQ(dev_->first_target(), -1) << "a write sets no swap point";
    EXPECT_TRUE(dev_->pending_joiner());

    // The client swapped it in at J = 5, and says so: saved before the answer.
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{dev_->term(), -1, -1}, 5)));
    EXPECT_EQ(dev_->first_target(), 6);
    EXPECT_EQ(store->saved->first_target, 6);
    // A swap point outside the session is refused.
    auto const stale = homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{dev_->term() + 1, -1, -1}, 5));
    ASSERT_FALSE(stale);
    EXPECT_EQ(stale.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    // J + 1 is saved: a J it would overflow is refused.
    auto const too_far = homeblocks::detail::sync_get(
        dev_->swap_point(craft::client_hdr{dev_->term(), -1, -1}, std::numeric_limits< int64_t >::max()));
    ASSERT_FALSE(too_far);
    EXPECT_EQ(too_far.error(), std::make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ(dev_->first_target(), 6);

    // Its catch-up brings commit_lsn to 4: still short of J.
    dev_->seed_commit_lsn(4);
    EXPECT_TRUE(dev_->pending_joiner());
    // Then to J: it holds every slot up to the swap point, an ordinary member from then on.
    dev_->seed_commit_lsn(5);
    EXPECT_FALSE(dev_->pending_joiner());
    EXPECT_EQ(store->saved->joiner, 1) << "not saved yet";
    // The client's repeat waits on a save, which holds the cleared flag.
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{dev_->term(), -1, -1}, 5)));
    EXPECT_EQ(store->saved->joiner, 0);
    EXPECT_EQ(store->saved->first_target, 6);
}

// A joiner tells a leader's poll it's still receiving until it holds every slot up to the client's swap point: the
// leader keeps its transfer's pin until then (run_pin_round()), so the other members keep the slots it lacks.
TEST_F(CraftPreResolutionTest, AJoinerReportsItselfReceivingUntilItReachesTheSwapPoint) {
    with_store(); // mark_joiner() and swap_point() save the image
    auto const poll = [this] {
        auto const r = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(dev_->term(), /*is_login=*/false));
        EXPECT_TRUE(r) << r.error().message();
        return r && r->snapshot_receiving;
    };
    EXPECT_FALSE(poll()) << "an original member";
    ASSERT_TRUE(dev_->mark_joiner());
    EXPECT_TRUE(poll()) << "the client hasn't said where it swapped it in";
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{dev_->term(), -1, -1}, 5)));
    dev_->seed_commit_lsn(4);
    EXPECT_TRUE(poll()) << "short of the swap point";
    dev_->seed_commit_lsn(5);
    EXPECT_FALSE(poll()) << "it holds every slot up to the swap point";
}

// Settled for a clientless session, a joiner still reports itself receiving: a client logging in later may route its
// writes around it, and its transfer's pins must hold until it reaches that client's swap point.
TEST_F(CraftPreResolutionTest, AJoinerSettledWithoutAClientStillReportsItselfReceiving) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4);
    ASSERT_TRUE(dev_->mark_joiner());
    fetcher_.poll_replies = {poll_reply(1, 0, 4), poll_reply(2, 0, 4)};
    dev_->seed_commit_lsn(4);
    ASSERT_FALSE(settle_leaves_pending()) << "settled for the clientless session";
    auto const r = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(dev_->term(), /*is_login=*/false));
    ASSERT_TRUE(r) << r.error().message();
    EXPECT_TRUE(r->snapshot_receiving) << "still a joiner until a client's swap point";
}

// A joiner with no client to tell it the swap point settles on the members' word (settle_joiner_without_session()):
// with no session ever, once it holds every other voter's last append.
TEST_F(CraftPreResolutionTest, AJoinerWithNoSessionEverSettlesOnceItHoldsEveryVotersLastAppend) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4);
    ASSERT_TRUE(dev_->mark_joiner());
    fetcher_.poll_replies = {poll_reply(1, 0, 4), poll_reply(2, 0, 2)};
    dev_->seed_commit_lsn(3);
    EXPECT_TRUE(settle_leaves_pending()) << "member 1 holds slot 4, this one doesn't yet";
    EXPECT_EQ(fetcher_.follower_polls, 1) << "polled as a follower";
    dev_->seed_commit_lsn(4);
    EXPECT_FALSE(settle_leaves_pending());
}

// Under the leader's stand-in: its login fenced the last client on every member at its term.
TEST_F(CraftPreResolutionTest, AJoinerSettlesUnderTheStandIn) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4);
    ASSERT_TRUE(dev_->mark_joiner());
    set_session(5, /*stand-in token=*/0);
    fetcher_.poll_replies = {poll_reply(1, 5, 4), poll_reply(2, 5, 4)};
    dev_->seed_commit_lsn(4);
    EXPECT_FALSE(settle_leaves_pending());
}

// Settled, it answers the poll of the login next after the sessions it knows, and no later one: a login past that may
// follow one it missed, whose client's writes went around it.
TEST_F(CraftPreResolutionTest, ASettledJoinerAnswersOnlyTheNextLoginsPoll) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4);
    ASSERT_TRUE(dev_->mark_joiner());
    set_session(5, /*stand-in token=*/0);
    fetcher_.poll_replies = {poll_reply(1, 5, 4), poll_reply(2, 5, 4)};
    dev_->seed_commit_lsn(4);
    ASSERT_FALSE(settle_leaves_pending());
    // Still a joiner: above its commit_lsn its lack is no evidence, as it may have missed a login since.
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({5})));

    auto const past = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/7, /*is_login=*/true));
    ASSERT_FALSE(past) << "a login at 6 may have come in between";
    EXPECT_EQ(past.error(), make_error_condition(volume_error::OFFLINE)) << "as a non-responder";
    EXPECT_FALSE(dev_->pending_joiner()) << "refused before fencing anything";

    auto const next = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/6, /*is_login=*/true));
    ASSERT_TRUE(next) << next.error().message();
    EXPECT_TRUE(dev_->pending_joiner()) << "fenced by that login: pending again until its client's swap point";
}

// Anything short of that evidence keeps the joiner pending: a client may still write, or a member may hold a slot.
TEST_F(CraftPreResolutionTest, AJoinerStaysPendingWithoutEveryVotersWordOrWithAClientAbout) {
    dev_->set_peer_fetcher(&fetcher_);
    dev_->seed_lsns(4);
    ASSERT_TRUE(dev_->mark_joiner());
    dev_->seed_commit_lsn(4);

    fetcher_.poll_replies = {poll_reply(1, 0, 4)};
    EXPECT_TRUE(settle_leaves_pending()) << "member 2 silent: it may hold a slot no other has";

    fetcher_.poll_replies = {poll_reply(1, 0, 4), poll_reply(2, 1, 4)};
    EXPECT_TRUE(settle_leaves_pending()) << "member 2 knows of a session this one hasn't seen";

    fetcher_.poll_replies = {poll_reply(1, 0, 4), poll_reply(2, 0, 4, /*fence=*/1)};
    EXPECT_TRUE(settle_leaves_pending()) << "a login is fencing member 2";

    fetcher_.poll_replies = {poll_reply(1, 0, 4), poll_reply(2, 0, 4)};
    fetcher_.on_poll = [this] { raise_login_fence(1); };
    EXPECT_TRUE(settle_leaves_pending()) << "a login committed here during the poll";
    fetcher_.on_poll = nullptr;

    raise_login_fence(0);
    set_session(5, /*client token=*/7);
    fetcher_.poll_replies = {poll_reply(1, 5, 4), poll_reply(2, 5, 4)};
    EXPECT_TRUE(settle_leaves_pending()) << "a client's session: it tells the swap point";
    EXPECT_EQ(fetcher_.follower_polls, 4) << "no poll with a client in session";

    set_logged_out(5);
    EXPECT_TRUE(settle_leaves_pending()) << "logged out, not yet stood in for: a member may still take its writes";

    set_session(6, /*stand-in token=*/0);
    fetcher_.poll_replies = {poll_reply(1, 6, 4), poll_reply(2, 6, 4)};
    EXPECT_FALSE(settle_leaves_pending()) << "the stand-in's session: settled";

    // Still a joiner: a client's session may route around it, so it waits for that client's swap point.
    set_session(7, /*client token=*/9);
    EXPECT_TRUE(dev_->pending_joiner()) << "a client logged in: pending again";
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{.term = 7, .client_token = 9}, 4)));
    EXPECT_FALSE(dev_->pending_joiner()) << "the client swapped it in at 4, and it holds slot 4";
}

TEST_F(CraftPreResolutionTest, APendingJoinerAnswersNoPeerFetch) {
    with_store();
    dev_->seed_lsns(3, {2, 3});
    ASSERT_TRUE(dev_->mark_joiner());
    auto refused = homeblocks::detail::sync_get(dev_->fetch_data({2, 3}));
    ASSERT_FALSE(refused) << "its lack of a slot would count toward an Empty verdict";
    EXPECT_EQ(refused.error(), make_error_condition(volume_error::OFFLINE)) << "as a non-responder";

    // At or below its commit_lsn it holds every slot or its verdict, as any member does: answered, though pending.
    dev_->seed_commit_lsn(2);
    dev_->mark_empty_for_test(2);
    ASSERT_TRUE(dev_->pending_joiner());
    auto const held = homeblocks::detail::sync_get(dev_->fetch_data({2}));
    ASSERT_TRUE(held) << held.error().message();
    ASSERT_EQ(held->size(), 1u);
    EXPECT_TRUE(held->front().is_empty);
    EXPECT_FALSE(homeblocks::detail::sync_get(dev_->fetch_data({2, 3}))) << "it lacks 3, above its commit_lsn";

    // Above it, what it holds is evidence as anyone's, and may be the only copy left once a member fails: a leader that
    // can't fetch it can't publish the Sync this joiner needs to catch up. Only a slot it lacks there is refused.
    dev_->mark_empty_for_test(3);
    auto const above = homeblocks::detail::sync_get(dev_->fetch_data({3}));
    ASSERT_TRUE(above) << above.error().message();
    ASSERT_EQ(above->size(), 1u);
    EXPECT_TRUE(above->front().is_empty);
}

// A pending joiner answers no login poll, its own as a leader included: with the member holding an acked slot down,
// its last_append_lsn could set the login's watermark below that slot, and the login would truncate it. Other polls
// (a Sync's target, the lease) it answers.
TEST_F(CraftPreResolutionTest, APendingJoinerAnswersNoLoginPoll) {
    with_store();
    dev_->seed_lsns(3, {});
    ASSERT_TRUE(dev_->mark_joiner());
    auto login = homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/0, /*is_login=*/true));
    ASSERT_FALSE(login);
    EXPECT_EQ(login.error(), make_error_condition(volume_error::OFFLINE)) << "as a non-responder";
    EXPECT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/0, /*is_login=*/false)));

    // Caught up to the client's swap point, it answers login polls again.
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->swap_point(craft::client_hdr{dev_->term(), -1, -1}, 4)));
    dev_->seed_commit_lsn(4);
    EXPECT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/0, /*is_login=*/true)));
}

// Leading while pending (it hands leadership off, but may lead meanwhile), it counts itself among no lackers: self
// and one responder lacking 3 would otherwise be a quorum of 3, and void a slot acked by the member it replaced.
TEST_F(CraftPreResolutionTest, APendingJoinerLeaderIssuesNoFreshEmpty) {
    with_store();
    dev_->seed_lsns(5, {3});
    fetcher_.response = {QuorumSlotResponse{}};
    ASSERT_TRUE(dev_->mark_joiner());

    auto r = do_pre_resolve(/*upto=*/5);

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty_slots.empty());
    EXPECT_EQ(r->unresolved, (std::vector< int64_t >{3}));
    EXPECT_TRUE(dev_->is_missing(3));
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
