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

// Unit tests for the leader's login steps (S7, SDSTOR-22744), one step at a time through the friended
// CraftLoginTest fixture. Step 1, login_poll() (SDSTOR-22889): quiesce and poll every member, then take the
// watermark. The replica side of the poll is in test_craft_peer_exchange.cpp, and what each entry point does under
// the quiesce is in the fence matrix (test_craft_pre_resolution.cpp). Step 2, login_resolve() (SDSTOR-22890):
// resolve every slot up to the watermark, counting only quiesced members' lacks; pre_resolve_slots() itself is
// covered in test_craft_pre_resolution.cpp. Step 3, login_sync() (SDSTOR-22891): commit the watermark under the
// watermark mutex; the mutex against rounds is covered in test_craft_pre_resolution.cpp, and AsyncMutex itself in
// test_craft_concurrency.cpp. Step 4, login_install() (SDSTOR-22892): commit the new session; the InternalLogin
// entry and its apply are covered in test_craft_raft_entries.cpp.
//
// This TU defines SISL_LOGGING_DEF for the homeblocks module because it compiles craft_repl_dev.cpp
// directly (same pattern as test_craft_raft_entries.cpp).

#include <gtest/gtest.h>
#include <functional>
#include <stdexcept>
#include <latch>
#include <map>
#include <thread>
#include <vector>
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

class MockCraftJournalBackend : public CraftJournalBackend {
public:
    std::map< int64_t, JournalSlot > slots;
    // When set, the next write_slot() waits for write_gate before it lands: a journal write in flight.
    bool hold_write{false};
    sisl::async::value_awaitable< bool > write_gate;
    std::optional< int64_t > fail_on_read; // read_slot() of this lsn fails with an I/O error
    async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const&, lba_count_t) override {
        co_return homestore::multi_blk_id{};
    }
    async_status write_slot(int64_t lsn, uint64_t term, lba_t lba, lba_count_t len, homestore::multi_blk_id blkid,
                            bool all_zeros, std::vector< homestore::csum_t > const& csums) override {
        if (std::exchange(hold_write, false)) co_await write_gate;
        slots[lsn] = JournalSlot{.lsn = lsn,
                                 .term = term,
                                 .all_zeros = all_zeros,
                                 .lba_off_bytes = lba,
                                 .len_bytes = len,
                                 .blkid = blkid,
                                 .csums = csums};
        co_return ok();
    }
    async_result< JournalSlot > read_slot(int64_t lsn) override {
        if (fail_on_read && *fail_on_read == lsn)
            co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        co_return co_await mock_read_slot(*this, lsn);
    }
    async_status free_data(homestore::multi_blk_id) override { co_return ok(); }
    async_status free_slot(int64_t lsn) override { return mock_free_slot(*this, lsn); }
    async_status read_data(homestore::multi_blk_id, sisl::sg_list&) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
};

// ── peer mock ─────────────────────────────────────────────────────────────────
//
// poll_quorum_lsns returns `replies` and fetch_from_quorum returns `fetched`, each as given (already tagged with its
// member), and records what it was asked.

class MockCraftLsnPoller : public CraftPeerFetcher {
public:
    std::vector< QuorumLsnResponse > replies;
    bool should_fail{false};
    std::function< void() > on_poll; // runs inside the poll, to change leadership mid-await
    int poll_calls{0};
    uint64_t last_term{0};
    bool last_is_login{false};
    std::vector< QuorumSlotResponse > fetched;
    std::function< void() > on_fetch; // runs inside the fetch, to change state mid-await
    std::vector< int64_t > last_fetch;

    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t, bool) override { co_return RsCommitLsnReply{}; }
    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >&, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t > lsns,
                                                                        uint32_t) override {
        last_fetch = std::move(lsns);
        if (on_fetch) on_fetch();
        co_return fetched;
    }
    int every_member_polls{0};              // of poll_calls, the ones that asked for every member's reply
    bool throw_on_every_member_poll{false}; // a transport that throws, as an allocation failure would
    bool throw_on_login_poll{false};
    bool hold_poll{false}; // the next poll answers once poll_gate completes: a poll still out
    sisl::async::value_awaitable< bool > poll_gate;
    async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns(uint64_t term, uint32_t t) override {
        ++every_member_polls;
        if (throw_on_every_member_poll) throw std::runtime_error("poll_every_member_lsns threw");
        co_return co_await poll_quorum_lsns(term, /*is_login=*/false, t);
    }
    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t term, bool is_login, uint32_t) override {
        ++poll_calls;
        last_term = term;
        last_is_login = is_login;
        if (on_poll) on_poll();
        if (std::exchange(hold_poll, false)) co_await poll_gate;
        if (is_login && throw_on_login_poll) throw std::runtime_error("login poll threw");
        if (should_fail) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
        // A member fences at the login's term when it replies, unless the test gave it another fence.
        auto out = replies;
        if (is_login)
            for (auto& r : out)
                if (r.reply.fence_term == 0) r.reply.fence_term = term;
        co_return out;
    }
};

// One member's poll reply: test_member_id(member) at `term`, with last_append_lsn = last_append.
QuorumLsnResponse reply(uint32_t member, int64_t last_append, uint64_t term = 0) {
    return QuorumLsnResponse{.member = test_member_id(member),
                             .reply = {.lsns = {.commit_lsn = -1, .last_append_lsn = last_append}, .term = term}};
}

// One member's fetch reply: test_member_id(member) holding `slots`, and lacking every other slot asked for.
QuorumSlotResponse holding(uint32_t member, std::vector< JournalSlot > slots = {}) {
    return QuorumSlotResponse{.member = test_member_id(member), .slots = std::move(slots)};
}

// A one-block all_zeros slot at lsn, written at `term`: a fill with no payload to allocate.
JournalSlot zeros(int64_t lsn, uint64_t term = 0, lba_t lba = 0) {
    return JournalSlot{.lsn = lsn, .term = term, .all_zeros = true, .lba_off_bytes = lba, .len_bytes = k_page_size};
}

// Receives a coroutine's completion and drops it: lets a test start one and destroy it mid-await.
struct DropReceiver {
    using receiver_concept = stdexec::receiver_t;
    void set_value(auto&&...) && noexcept {}
    void set_error(auto&&) && noexcept {}
    void set_stopped() && noexcept {}
};

// A coroutine started and held, so a test can destroy it while it waits.
struct HeldTask {
    explicit HeldTask(sisl::async::task< void > task) :
            op{stdexec::connect(
                stdexec::write_env(std::move(task), stdexec::prop{stdexec::get_scheduler, exec::inline_scheduler{}}),
                DropReceiver{})} {
        stdexec::start(op);
    }
    decltype(stdexec::connect(stdexec::write_env(std::declval< sisl::async::task< void > >(),
                                                 stdexec::prop{stdexec::get_scheduler, exec::inline_scheduler{}}),
                              DropReceiver{})) op;
};

} // namespace

// ── test fixture ─────────────────────────────────────────────────────────────
//
// craft_repl_dev.hpp friends this exact type, so it must sit outside the anonymous namespace. TEST_F bodies are
// subclasses and don't inherit the friendship, so they reach the login steps through these helpers.

class CraftLoginTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr);
        dev_->set_raft_proposer(&proposer_);
        dev_->set_peer_fetcher(&poller_);
    }
    void TearDown() override { EXPECT_EQ(dev_->invariant_violations(), std::vector< std::string >{}); }

    // Polls for the login replacing session `term`, at the new term term + 1.
    auto do_login_poll(uint64_t term) { return homeblocks::detail::sync_get(dev_->login_poll(term, term + 1)); }
    auto do_login_resolve(int64_t rs_commit_lsn, std::vector< craft::peer_id_t > quiesced, uint64_t term = 0) {
        return homeblocks::detail::sync_get(dev_->login_resolve(rs_commit_lsn, term, std::move(quiesced)));
    }
    // Holds the watermark as a login does, for the call.
    auto do_login_sync(int64_t rs_commit_lsn, uint64_t client_token, std::vector< int64_t > empty_slots,
                       uint64_t term = 0) {
        auto lock = homeblocks::detail::sync_get(dev_->watermark_mu_.lock());
        return homeblocks::detail::sync_get(
            dev_->login_sync(lock, rs_commit_lsn, client_token, std::move(empty_slots), term));
    }
    auto do_login_install(int64_t rs_commit_lsn, uint64_t client_token, uint64_t term = 0) {
        auto lock = homeblocks::detail::sync_get(dev_->watermark_mu_.lock());
        return homeblocks::detail::sync_get(dev_->login_install(lock, rs_commit_lsn, client_token, term, term + 1));
    }
    // Proposals commit and apply on this member, as RAFT would, and return the apply's outcome.
    void loop_back_proposals() {
        proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) { loop_back(proposer_, *dev_, h, k); };
    }

    // Commit an entry on this member as RAFT would, with no proposal of its own.
    void commit_entry(CraftEntryType type, std::vector< uint8_t > const& key) {
        std::vector< uint8_t > header(sizeof(CraftEntryHeader));
        reinterpret_cast< CraftEntryHeader* >(header.data())->type = type;
        cintrusive< homestore::repl_req_ctx > ctx{};
        dev_->raft_listener().on_commit(1, sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                        sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    }
    // At this member's last_append, where a login's poll would settle: never below a committed Sync's watermark.
    void commit_login(uint64_t term) { commit_login(term, dev_->last_append_lsn()); }
    void commit_login(uint64_t term, int64_t rs_commit_lsn) {
        std::vector< uint8_t > key(sizeof(InternalLoginPayload));
        serialize_internal_login(key.data(), /*client_token=*/7, term, rs_commit_lsn);
        commit_entry(CraftEntryType::InternalLogin, key);
    }
    // A Sync from this member's current session, or from `term` (a newer session's, ahead of its login's apply).
    void commit_sync(int64_t rs_commit_lsn, std::vector< int64_t > const& empty_slots = {},
                     std::optional< uint64_t > term = std::nullopt) {
        std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(empty_slots.size()));
        serialize_sync_rs_commit_lsn(key.data(), rs_commit_lsn, /*client_token=*/0, term.value_or(dev_->term()),
                                     empty_slots);
        commit_entry(CraftEntryType::SyncRSCommitLSN, key);
    }
    // Starts a one-block all-zeros write at dlsn without waiting for it. The returned result is set when it finishes;
    // the coroutine shares it, so one still suspended when a test returns writes live memory.
    std::shared_ptr< std::optional< result< craft::lsn_pair > > > start_write(int64_t dlsn, uint64_t term) {
        auto outcome = std::make_shared< std::optional< result< craft::lsn_pair > > >();
        homeblocks::detail::detach(
            [](std::shared_ptr< CraftReplDev > dev, int64_t dlsn, uint64_t term,
               std::shared_ptr< std::optional< result< craft::lsn_pair > > > out) -> sisl::async::task< void > {
                craft::client_hdr const hdr{term, -1, -1};
                *out = co_await dev->write(hdr, dlsn, /*addr=*/0, k_page_size, sisl::sg_list{});
            }(dev_, dlsn, term, outcome));
        return outcome;
    }
    // Starts login_resolve() at term 0 without waiting for it, sharing its result the same way.
    std::shared_ptr< std::optional< result< std::vector< int64_t > > > >
    start_login_resolve(int64_t rs_commit_lsn, std::vector< craft::peer_id_t > quiesced) {
        auto outcome = std::make_shared< std::optional< result< std::vector< int64_t > > > >();
        homeblocks::detail::detach(
            [](std::shared_ptr< CraftReplDev > dev, int64_t rs, std::vector< craft::peer_id_t > quiesced,
               std::shared_ptr< std::optional< result< std::vector< int64_t > > > > out) -> sisl::async::task< void > {
                *out = co_await dev->login_resolve(rs, /*term=*/0, std::move(quiesced));
            }(dev_, rs_commit_lsn, std::move(quiesced), outcome));
        return outcome;
    }
    auto do_login(uint64_t client_token) { return homeblocks::detail::sync_get(dev_->login(client_token)); }
    // Starts login() without waiting for it, sharing its result as start_write() does.
    std::shared_ptr< std::optional< result< craft::LoginResult > > > start_login(uint64_t client_token) {
        auto outcome = std::make_shared< std::optional< result< craft::LoginResult > > >();
        homeblocks::detail::detach(
            [](std::shared_ptr< CraftReplDev > dev, uint64_t token,
               std::shared_ptr< std::optional< result< craft::LoginResult > > > out) -> sisl::async::task< void > {
                *out = co_await dev->login(token);
            }(dev_, client_token, outcome));
        return outcome;
    }
    // Holds login() started and lets a test destroy it while it waits.
    std::unique_ptr< HeldTask > hold_login(uint64_t client_token) {
        return std::make_unique< HeldTask >(
            [](std::shared_ptr< CraftReplDev > dev, uint64_t token) -> sisl::async::task< void > {
                (void)co_await dev->login(token);
            }(dev_, client_token));
    }
    // Starts wait_login_applied(term) and runs `then` once it returns (capture by value, as for start_drain_then()).
    void start_wait_then(uint64_t term, std::function< void() > then) {
        homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, uint64_t term,
                                      std::function< void() > then) -> sisl::async::task< void > {
            Canceller never;
            (void)co_await dev->wait_login_applied(term, never);
            then();
        }(dev_, term, std::move(then)));
    }
    // Starts wait_login_applied(term) and holds it, so a test can destroy it while it waits.
    std::unique_ptr< HeldTask > hold_wait(uint64_t term) {
        return std::make_unique< HeldTask >(
            [](std::shared_ptr< CraftReplDev > dev, uint64_t term) -> sisl::async::task< void > {
                Canceller never;
                (void)co_await dev->wait_login_applied(term, never);
            }(dev_, term));
    }
    AsyncMutex::Lock hold_watermark() { return homeblocks::detail::sync_get(dev_->watermark_mu_.lock()); }
    bool watermark_locked() const { return dev_->watermark_mu_.locked(); }
    // As the timer would once the login's deadline passed.
    void expire_login_deadline() {
        dev_->expire_login_deadline(std::chrono::steady_clock::now() + std::chrono::hours{1});
    }
    // The unfinished-login cleanups requested and not yet done.
    uint64_t cleanups_pending() const {
        return dev_->unfinished_login_requested_.load() - dev_->unfinished_login_done_.load();
    }
    bool cleanup_running() {
        std::lock_guard lk{dev_->state_mu_};
        return dev_->unfinished_login_running_;
    }
    // As if the cleanup's backoff had passed.
    void end_cleanup_backoff() { dev_->end_unfinished_login_backoff(); }
    // Fences this member at `term`, as a login's poll does.
    void fence_at(uint64_t term) {
        ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(term, /*is_login=*/true)).has_value());
    }
    bool login_proposal_deadline_set() const { return dev_->login_proposal_deadline_.has_value(); }
    // Logs in and returns the session's term, failing the test if the login fails.
    uint64_t login_ok(uint64_t client_token) {
        auto r = do_login(client_token);
        EXPECT_TRUE(r.has_value()) << r.error().message();
        return r.has_value() ? r->term : 0;
    }
    // A device with a state store, so a persist can be held: replaces dev_ and journal_.
    MockCraftStateStore* with_store() {
        auto store = std::make_unique< MockCraftStateStore >();
        auto* raw = store.get();
        auto mock = std::make_unique< MockCraftJournalBackend >();
        journal_ = mock.get();
        dev_ = CraftReplDev::create(volume_id_t{}, std::move(mock), k_page_size, nullptr, std::move(store));
        dev_->set_raft_proposer(&proposer_);
        dev_->set_peer_fetcher(&poller_);
        return raw;
    }
    void commit_logout(uint64_t term) {
        std::vector< uint8_t > key(sizeof(InternalLogoutPayload));
        serialize_internal_logout(key.data(), /*client_token=*/7, term);
        commit_entry(CraftEntryType::InternalLogout, key);
    }
    void commit_aborted(uint64_t term) {
        std::vector< uint8_t > key(sizeof(LoginAbortedPayload));
        serialize_login_aborted(key.data(), /*client_token=*/7, term);
        commit_entry(CraftEntryType::LoginAborted, key);
    }
    bool drain_upto(uint64_t term) {
        Canceller never;
        return homeblocks::detail::sync_get(dev_->drain_writes(term, never));
    }
    // Starts drain_writes(term) and sets the returned flag once it returns.
    std::shared_ptr< bool > start_drain_upto(uint64_t term) {
        auto done = std::make_shared< bool >(false);
        homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, uint64_t term,
                                      std::shared_ptr< bool > done) -> sisl::async::task< void > {
            Canceller never;
            *done = co_await dev->drain_writes(term, never);
        }(dev_, term, done));
        return done;
    }
    size_t login_apply_waiters() {
        std::lock_guard lk{dev_->apply_mu_};
        return dev_->login_apply_waiters_.size();
    }
    // Starts drain_writes() and destroys it while it waits, as a caller that gives up would.
    void abandon_drain() { HeldTask held{dev_->drain_writes()}; }
    // Starts drain_writes() and holds it, so a test can destroy it while it waits.
    std::unique_ptr< HeldTask > hold_drain() { return std::make_unique< HeldTask >(dev_->drain_writes()); }
    // Starts drain_writes() and runs `then` once it returns. `then` should capture by value (shared state, say): the
    // drain may still be waiting when a test returns.
    void start_drain_then(std::function< void() > then) {
        homeblocks::detail::detach(
            [](std::shared_ptr< CraftReplDev > dev, std::function< void() > then) -> sisl::async::task< void > {
                co_await dev->drain_writes();
                then();
            }(dev_, std::move(then)));
    }
    size_t drain_waiters() {
        std::lock_guard lk{dev_->state_mu_};
        return dev_->drain_waiters_.size();
    }
    // Faults the partition: a verdict for a slot it has already committed.
    void fault_partition() {
        dev_->seed_lsns(5, {});
        dev_->seed_commit_lsn(5);
        commit_sync(/*rs_commit_lsn=*/5, /*empty_slots=*/{3});
    }
    // Backs the device's own commits with a test index that records each LBA it unmaps (every write here is
    // all-zeros), and fails at fail_at.
    void use_counting_index(std::optional< lba_t > fail_at = std::nullopt) {
        dev_->use_test_index([](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) -> status { return ok(); },
                             [this, fail_at](lba_t s, lba_t e, std::vector< homestore::blk_id >&) -> status {
                                 if (fail_at && s <= *fail_at && *fail_at <= e)
                                     return std::unexpected(volume_error::INDEX_ERROR);
                                 for (lba_t lba = s; lba <= e; ++lba)
                                     unmapped_.push_back(lba);
                                 return ok();
                             });
    }
    // A one-block all-zeros write at dlsn, to LBA dlsn, with no piggybacked commit.
    auto write_zeros(int64_t dlsn) {
        return homeblocks::detail::sync_get(dev_->write(craft::client_hdr{0, -1, -1}, dlsn,
                                                        /*addr=*/static_cast< uint64_t >(dlsn) * k_page_size,
                                                        k_page_size, sisl::sg_list{}));
    }
    // Starts login_sync() at term 0, holding the watermark as a login does, without waiting for it. The returned result
    // is set when it finishes; the coroutine shares it, so one still suspended when a test returns writes live memory.
    std::shared_ptr< std::optional< status > > start_login_sync(int64_t rs_commit_lsn) {
        auto outcome = std::make_shared< std::optional< status > >();
        homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, int64_t rs,
                                      std::shared_ptr< std::optional< status > > out) -> sisl::async::task< void > {
            auto lock = co_await dev->watermark_mu_.lock();
            *out = co_await dev->login_sync(lock, rs, /*client_token=*/42, {}, /*term=*/0);
        }(dev_, rs_commit_lsn, outcome));
        return outcome;
    }

    std::vector< lba_t > unmapped_;
    MockCraftJournalBackend* journal_{nullptr};
    MockCraftLsnPoller poller_;
    MockCraftRaftProposer proposer_;
    std::shared_ptr< CraftReplDev > dev_;
};

namespace {

std::error_condition stale_term() { return craft::make_error_condition(craft::craft_error::STALE_TERM); }

// ── login_poll: the watermark ─────────────────────────────────────────────────

// The poll quiesces at the session's term, and the watermark is the max over every reply it got back: members 1 and
// 2 already make a quorum, but the max comes from member 3. Waiting for every member up to the timeout is the
// transport's part (poll_quorum_lsns()), not tested here.
TEST_F(CraftLoginTest, PollTakesMaxLastAppendOverEveryReply) {
    proposer_.members = 5;
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 7), reply(2, 6), reply(3, 9), reply(4, 8)};

    auto r = do_login_poll(/*term=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->rs_commit_lsn, 9);
    EXPECT_EQ(r->quiesced.size(), 4u);
    EXPECT_EQ(poller_.last_term, 1u);
    EXPECT_TRUE(poller_.last_is_login);
}

// The leader counts itself locally.
TEST_F(CraftLoginTest, PollCountsTheLeadersOwnLastAppend) {
    dev_->seed_lsns(12, {});
    poller_.replies = {reply(1, 7), reply(2, 9)};

    auto r = do_login_poll(/*term=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->rs_commit_lsn, 12);
}

// A Sync committed while the poll is out (an old-session Resolve's, say) moves this leader past what it read before
// the poll. The watermark must cover it: the login truncates to it, and can't truncate below the committed prefix.
TEST_F(CraftLoginTest, PollWatermarkCoversASyncCommittedDuringThePoll) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 7), reply(2, 7)};
    poller_.on_poll = [this] { commit_sync(/*rs_commit_lsn=*/9, /*empty_slots=*/{5, 6, 7, 8, 9}); };

    auto r = do_login_poll(/*term=*/0);

    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(dev_->commit_lsn(), 9);
    EXPECT_EQ(r->rs_commit_lsn, 9);
}

// A reply from the leader itself is dropped: it neither counts nor feeds the watermark.
TEST_F(CraftLoginTest, PollDropsTheLeadersOwnReply) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 5), reply(0, 50)};

    auto r = do_login_poll(/*term=*/0);

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(r->rs_commit_lsn, 5);
    EXPECT_EQ(r->quiesced, (std::vector< craft::peer_id_t >{test_member_id(1)}));
}

// ── login_poll: failures ──────────────────────────────────────────────────────

TEST_F(CraftLoginTest, PollBelowMajorityFailsNoQuorum) {
    proposer_.members = 5;
    poller_.replies = {reply(1, 7)};

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NO_QUORUM));
}

// N=5: a repeat, the leader's own reply and a learner's don't count, so one distinct voter + self < quorum 3.
TEST_F(CraftLoginTest, PollCountsEachVoterOnce) {
    proposer_.members = 5;
    poller_.replies = {reply(1, 7), reply(1, 7), reply(0, 7), reply(7, 7)}; // member 7 isn't a voter

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NO_QUORUM));
}

// A member already past the poll's term has applied a newer login.
TEST_F(CraftLoginTest, PollFailsStaleTermWhenAMemberIsPastTheTerm) {
    dev_->seed_term(3);
    poller_.replies = {reply(1, 7, /*term=*/3), reply(2, 7, /*term=*/4)};

    auto r = do_login_poll(/*term=*/3);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
}

// ...and so is this leader, if the caller's term is behind its own.
TEST_F(CraftLoginTest, PollFailsStaleTermWhenTheLeaderIsPastTheTerm) {
    dev_->seed_term(4);
    poller_.replies = {reply(1, 7, /*term=*/3), reply(2, 7, /*term=*/3)};

    auto r = do_login_poll(/*term=*/3);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_EQ(poller_.poll_calls, 0); // known before polling: no member is quiesced, nothing waited for
}

TEST_F(CraftLoginTest, PollFailurePropagates) {
    poller_.should_fail = true;

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
}

TEST_F(CraftLoginTest, PollOnFollowerFailsNotLeaderWithoutPolling) {
    proposer_.leader = false;

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_EQ(poller_.poll_calls, 0);
}

TEST_F(CraftLoginTest, PollLosingLeadershipMidPollFailsNotLeader) {
    poller_.replies = {reply(1, 7), reply(2, 7)};
    poller_.on_poll = [this] { proposer_.leader = false; };

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
}

TEST_F(CraftLoginTest, PollUnwiredFailsNotSupported) {
    dev_->set_peer_fetcher(nullptr);

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::not_supported));
}

TEST_F(CraftLoginTest, PollOnFaultedLeaderFailsInternalError) {
    fault_partition();
    ASSERT_TRUE(dev_->is_faulted());

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(poller_.poll_calls, 0);
}

// ...and one that faults while the poll is out doesn't report its result.
TEST_F(CraftLoginTest, PollFaultedDuringThePollFailsInternalError) {
    poller_.replies = {reply(1, 7), reply(2, 7)};
    poller_.on_poll = [this] { fault_partition(); };

    auto r = do_login_poll(/*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// A login committed while the poll is out (say, an earlier attempt's InternalLogin whose proposal timed out) makes
// the round's term stale, even while it still waits to apply.
TEST_F(CraftLoginTest, PollFailsStaleTermWhenALoginCommitsDuringThePoll) {
    poller_.replies = {reply(1, 7), reply(2, 7)};
    poller_.on_poll = [this] {
        dev_->pause_apply();
        commit_login(/*term=*/1);
    };

    auto r = do_login_poll(/*term=*/0);
    EXPECT_EQ(dev_->term(), 0u); // committed, not yet applied
    dev_->resume_apply();

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
}

// ── login_poll: the leader's own quiesce ──────────────────────────────────────

// The leader quiesces its own old-session writes before reading its own watermark.
TEST_F(CraftLoginTest, PollQuiescesTheLeadersOwnWrites) {
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 2), reply(2, 2)};
    ASSERT_TRUE(do_login_poll(/*term=*/0).has_value());

    auto w = homeblocks::detail::sync_get(
        dev_->write(craft::client_hdr{0, -1, -1}, /*dlsn=*/3, /*addr=*/0, k_page_size, sisl::sg_list{}));

    ASSERT_FALSE(w.has_value());
    EXPECT_EQ(w.error(), stale_term());
    EXPECT_FALSE(journal_->slots.contains(3));
}

// ── login_resolve (SDSTOR-22890) ──────────────────────────────────────────────
//
// N=3 unless set: this leader is member 0, the voters are 0..2. `quiesced` is what the login's poll returned.

std::error_condition no_quorum() { return craft::make_error_condition(craft::craft_error::NO_QUORUM); }

// A member the poll didn't quiesce could still ack an old-session write after reporting it lacks the slot, so its
// lack doesn't count: the slot stays unresolved, and the login fails.
TEST_F(CraftLoginTest, ResolveCountsOnlyQuiescedLacks) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_FALSE(journal_->slots.contains(3));
}

// ...while the same lack from a quiesced member mints the verdict.
TEST_F(CraftLoginTest, ResolveVerdictsEmptyOnQuiescedLacks) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(2)});

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(*r, (std::vector< int64_t >{3}));
}

// An empty quiesced set counts no member's lack (it isn't "no filter"), though replies still supply data: slot 3 is
// filled from member 1, but no lack of 4 counts, so the login fails.
TEST_F(CraftLoginTest, ResolveWithNoQuiescedMemberCountsNoLack) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(1, {zeros(3)}), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/4, /*quiesced=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_TRUE(journal_->slots.contains(3));
}

TEST_F(CraftLoginTest, ResolveVerdictsEmptyAtFiveMembers) {
    proposer_.members = 5;
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(1), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1), test_member_id(2)});

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(*r, (std::vector< int64_t >{3}));
}

// A hole below this leader's own last_append is resolved too, not just the tail above it.
TEST_F(CraftLoginTest, ResolveFillsAHoleBelowTheLeadersLastAppend) {
    dev_->seed_lsns(5, {3});
    poller_.fetched = {holding(1, {zeros(3)})};

    auto r = do_login_resolve(/*rs_commit_lsn=*/5, /*quiesced=*/{test_member_id(1)});

    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->empty());
    EXPECT_EQ(poller_.last_fetch, (std::vector< int64_t >{3}));
    EXPECT_TRUE(journal_->slots.contains(3));
    EXPECT_FALSE(dev_->is_missing(3));
}

// A responder's committed Empty is inherited whether or not the poll quiesced it.
TEST_F(CraftLoginTest, ResolveInheritsACommittedEmptyFromAnyResponder) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(2, {JournalSlot{.lsn = 3, .is_empty = true}})};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1)});

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(*r, (std::vector< int64_t >{3}));
}

// All or nothing: one unresolved slot fails the login, though another was filled (that fill stays: it's real data).
TEST_F(CraftLoginTest, ResolveFailsIfAnySlotStaysUnresolved) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(2, {zeros(3)})}; // member 2 holds 3 but isn't quiesced, so its lack of 4 doesn't count

    auto r = do_login_resolve(/*rs_commit_lsn=*/4, /*quiesced=*/{test_member_id(1)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_TRUE(journal_->slots.contains(3));
}

// A fetch no member answered leaves no evidence at all: at login that's no quorum (a background round reports
// not_supported, as before).
TEST_F(CraftLoginTest, ResolveWithNoFetchReplyFailsNoQuorum) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1), test_member_id(2)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
}

// At or below an applied Sync's watermark, a slot was settled present: no fresh Empty, even on quiesced lacks (C2b).
TEST_F(CraftLoginTest, ResolveNeverVerdictsEmptyAtOrBelowTheSettledFloor) {
    dev_->seed_lsns(2, {});
    commit_sync(/*rs_commit_lsn=*/3); // its catch-up fails, so 3 stays missing
    ASSERT_TRUE(dev_->is_missing(3));
    poller_.fetched = {holding(1), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1), test_member_id(2)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
}

// A faulted leader can't run a login: its state, the settled floor included, can't be trusted.
TEST_F(CraftLoginTest, ResolveOnFaultedLeaderFailsInternalError) {
    fault_partition();
    ASSERT_TRUE(dev_->is_faulted());

    auto r = do_login_resolve(/*rs_commit_lsn=*/5, /*quiesced=*/{test_member_id(1), test_member_id(2)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// ...and verdicts computed while it faulted aren't returned: the Sync that faulted it never raised the settled floor.
TEST_F(CraftLoginTest, ResolveFaultedDuringTheFetchFailsInternalError) {
    dev_->seed_lsns(2, {});
    poller_.fetched = {holding(1), holding(2)};
    poller_.on_fetch = [this] { fault_partition(); };

    auto r = do_login_resolve(/*rs_commit_lsn=*/3, /*quiesced=*/{test_member_id(1), test_member_id(2)});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// The poll quiesced this leader's own write while it was still in flight: resolution waits for it to land, published
// though not acked, so its slot needs no fetch and the login goes on.
TEST_F(CraftLoginTest, ResolveWaitsForTheLeadersInFlightWrite) {
    dev_->seed_lsns(2, {});
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/3, /*term=*/0);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());

    auto const resolved = start_login_resolve(/*rs_commit_lsn=*/3, {test_member_id(1), test_member_id(2)});
    EXPECT_FALSE(resolved->has_value()); // waiting for the write

    journal_->write_gate.complete(true);

    ASSERT_TRUE(w->has_value());
    EXPECT_FALSE((*w)->has_value()); // quiesced: kept, not acked
    ASSERT_TRUE(resolved->has_value());
    ASSERT_TRUE((*resolved)->has_value()) << (*resolved)->error().message();
    EXPECT_TRUE((*resolved)->value().empty()); // no Empty verdict
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_TRUE(poller_.last_fetch.empty()); // nothing left to fetch
}

// ── login_sync (SDSTOR-22891) ─────────────────────────────────────────────────

// The entry carries the login's watermark, the new client's token and the verdicts, and the leader ends exactly at
// the watermark (slot 5 is Empty, so commit_lsn passes it).
TEST_F(CraftLoginTest, SyncProposesTheWatermarkTokenAndVerdicts) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{5});

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const sync = decode(proposer_.proposed[0]);
    EXPECT_EQ(sync.type, CraftEntryType::SyncRSCommitLSN);
    EXPECT_EQ(sync.rs_commit_lsn, 5);
    EXPECT_EQ(sync.client_token, 42u);
    EXPECT_EQ(sync.empty_slots, (std::vector< int64_t >{5}));
    EXPECT_EQ(dev_->commit_lsn(), 5);
}

// Unlike append(), it proposes even when the watermark is already covered.
TEST_F(CraftLoginTest, SyncProposesEvenWhenTheWatermarkIsCovered) {
    loop_back_proposals();
    dev_->seed_lsns(5, {});
    ASSERT_TRUE(do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{}).has_value());

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/43, /*empty_slots=*/{});

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[1]).client_token, 43u);
}

// An earlier round's Sync past the watermark (a timed-out proposal that committed late) leaves it stale: InternalLogin
// would truncate below the committed prefix.
TEST_F(CraftLoginTest, SyncFailsNoQuorumWhenALateSyncPassedTheWatermark) {
    loop_back_proposals();
    dev_->seed_lsns(7, {});
    commit_sync(/*rs_commit_lsn=*/7);
    ASSERT_EQ(dev_->commit_lsn(), 7);

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
}

// A slot below the watermark still missing after the apply stops commit_lsn short of it.
TEST_F(CraftLoginTest, SyncFailsNoQuorumWhenASlotStaysMissing) {
    loop_back_proposals();
    dev_->seed_lsns(5, {3}); // the apply's catch-up can't fetch it

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_EQ(dev_->commit_lsn(), 2);
}

// A late Sync past the watermark whose catch-up can't fetch its new slots leaves commit_lsn at the watermark, but
// InternalLogin would still truncate slots that Sync settled.
TEST_F(CraftLoginTest, SyncFailsNoQuorumBelowAnAppliedSyncsWatermark) {
    loop_back_proposals();
    dev_->seed_lsns(5, {});
    commit_sync(/*rs_commit_lsn=*/7); // nobody serves slots 6 and 7
    ASSERT_EQ(dev_->commit_lsn(), 5);

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
}

// An earlier login's timed-out InternalLogin commits ahead of the Sync: the Sync's session is replaced, so it's
// rejected at commit and the watermark doesn't move.
TEST_F(CraftLoginTest, SyncFailsStaleTermWhenALoginCommitsAheadOfIt) {
    dev_->seed_lsns(5, {});
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        commit_login(/*term=*/1);
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_EQ(dev_->commit_lsn(), -1);
}

// Another leader's InternalLogin commits right behind the Sync, before login_sync() resumes: the Sync applied, but the
// session it was for is gone.
TEST_F(CraftLoginTest, SyncFailsStaleTermWhenALoginCommitsBehindIt) {
    dev_->seed_lsns(5, {});
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        loop_back(proposer_, *dev_, h, k);
        commit_login(/*term=*/1);
    };

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_EQ(dev_->commit_lsn(), 5);
}

TEST_F(CraftLoginTest, SyncProposalFailurePropagates) {
    proposer_.fail = true;
    dev_->seed_lsns(5, {});

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
}

TEST_F(CraftLoginTest, SyncProposalTimeoutPropagates) {
    proposer_.time_out = true;
    dev_->seed_lsns(5, {});

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
}

TEST_F(CraftLoginTest, SyncOnFaultedLeaderFailsInternalErrorWithoutProposing) {
    fault_partition();

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(proposer_.proposed.empty());
}

// The partition faults while the Sync commits: the check after the proposal can't be trusted.
TEST_F(CraftLoginTest, SyncFaultedDuringTheProposalFailsInternalError) {
    dev_->seed_lsns(2, {});
    proposer_.on_commit = [this](sisl::blob const&, sisl::blob const&) { fault_partition(); };

    auto r = do_login_sync(/*rs_commit_lsn=*/2, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// The partition faults while the proposal is out, and the proposal then times out: the permanent fault wins.
TEST_F(CraftLoginTest, SyncFaultedDuringATimedOutProposalFailsInternalError) {
    dev_->seed_lsns(5, {});
    proposer_.on_propose = [this] { fault_partition(); };
    proposer_.time_out = true;

    auto r = do_login_sync(/*rs_commit_lsn=*/5, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// ── login_sync over an index (SDSTOR-26853) ───────────────────────────────────
//
// The tests above run with no index, so the Sync's advance only steps over slots. These back it with one, as a
// volume's would.

// Writes acked with no piggybacked commit: the login's Sync indexes every slot up to its watermark before
// login_sync() returns.
TEST_F(CraftLoginTest, SyncIndexesEverySlotUpToTheWatermark) {
    use_counting_index();
    for (int64_t dlsn = 0; dlsn <= 2; ++dlsn)
        ASSERT_TRUE(write_zeros(dlsn).has_value());
    ASSERT_EQ(dev_->commit_lsn(), -1);
    loop_back_proposals();

    auto r = do_login_sync(/*rs_commit_lsn=*/2, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(dev_->commit_lsn(), 2);
    EXPECT_EQ(unmapped_, (std::vector< lba_t >{0, 1, 2}));
}

// A slot at or below the watermark that can't be indexed stops the advance below it: the login fails NO_QUORUM, with
// commit_lsn just below that slot.
TEST_F(CraftLoginTest, SyncFailsNoQuorumWhenASlotCantBeIndexed) {
    use_counting_index(/*fail_at=*/1);
    for (int64_t dlsn = 0; dlsn <= 2; ++dlsn)
        ASSERT_TRUE(write_zeros(dlsn).has_value());
    loop_back_proposals();

    auto r = do_login_sync(/*rs_commit_lsn=*/2, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_EQ(dev_->commit_lsn(), 0);
    auto const stop = dev_->last_commit_stop(); // the slot login_sync()'s failure names
    ASSERT_TRUE(stop.has_value());
    EXPECT_EQ(stop->lsn, 1);
}

// The same for a slot that can't be read back from the journal.
TEST_F(CraftLoginTest, SyncFailsNoQuorumWhenASlotCantBeReadBack) {
    use_counting_index();
    for (int64_t dlsn = 0; dlsn <= 2; ++dlsn)
        ASSERT_TRUE(write_zeros(dlsn).has_value());
    journal_->fail_on_read = 1;
    loop_back_proposals();

    auto r = do_login_sync(/*rs_commit_lsn=*/2, /*client_token=*/42, /*empty_slots=*/{});

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_EQ(dev_->commit_lsn(), 0);
    auto const stop = dev_->last_commit_stop(); // the slot login_sync()'s failure names
    ASSERT_TRUE(stop.has_value());
    EXPECT_EQ(stop->lsn, 1);
    EXPECT_EQ(stop->error, std::make_error_condition(std::errc::io_error));
}

// A commit run is still indexing past the watermark when the login's Sync applies: the Sync's own advance returns at
// once, as commit_lsn already covers it, and login_sync() fails the login as late without waiting for that run, since
// this leader holds a slot above the watermark. Not reachable through the protocol (a leader's last_append stays at
// or below the watermark from the poll on), so this is the defence, and it never blocks.
TEST_F(CraftLoginTest, SyncFailsAtOnceWhenTheLeaderHoldsASlotAboveTheWatermark) {
    use_counting_index();
    for (int64_t dlsn = 0; dlsn <= 3; ++dlsn)
        ASSERT_TRUE(write_zeros(dlsn).has_value());
    auto const del_ok = [](lba_t, lba_t, std::vector< homestore::blk_id >&) -> status { return ok(); };
    auto const write_ok = [](lba_t, lba_t, std::unordered_map< lba_t, BlockInfo >&) -> status { return ok(); };
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->commit_with(2, write_ok, del_ok)).has_value());
    ASSERT_EQ(dev_->commit_lsn(), 2);
    loop_back_proposals();
    std::shared_ptr< std::optional< status > > outcome;

    auto r = homeblocks::detail::sync_get(
        dev_->commit_with(3, write_ok, [&](lba_t s, lba_t, std::vector< homestore::blk_id >&) -> status {
            if (s == 3 && !outcome) {
                outcome = start_login_sync(/*rs_commit_lsn=*/2);
                EXPECT_TRUE(outcome->has_value()); // didn't wait for this run
            }
            return ok();
        }));

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(dev_->commit_lsn(), 3);
    ASSERT_TRUE(outcome && outcome->has_value());
    ASSERT_FALSE((*outcome)->has_value());
    EXPECT_EQ((*outcome)->error(), no_quorum()); // a slot above the watermark: a late advance
}

// ── login_install (SDSTOR-22892) ──────────────────────────────────────────────

// The entry carries the new client's token, the next term and the watermark, and once it applies the session is
// the new client's.
TEST_F(CraftLoginTest, InstallProposesTheNewSession) {
    loop_back_proposals();

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto& [header, key] = proposer_.proposed[0];
    EXPECT_EQ(reinterpret_cast< CraftEntryHeader const* >(header.data())->type, CraftEntryType::InternalLogin);
    auto const login = parse_internal_login(sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
    ASSERT_TRUE(login);
    EXPECT_EQ(login->client_token, 42u);
    EXPECT_EQ(login->term, 1u);
    EXPECT_EQ(login->rs_commit_lsn, 5);
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->client_token(), 42u);
}

// An earlier attempt's InternalLogin for the same term commits just ahead: it takes the term, ours is ignored.
TEST_F(CraftLoginTest, InstallFailsStaleTermWhenAnEarlierLoginTookTheTerm) {
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        commit_login(/*term=*/1); // token 7
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->client_token(), 7u);
}

// A login that committed since the caller read its term: nothing is proposed.
TEST_F(CraftLoginTest, InstallFailsStaleTermWithoutProposingWhenTheSessionMovedOn) {
    commit_login(/*term=*/1);

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42, /*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_TRUE(proposer_.proposed.empty());
}

// Ours applies, but another leader's newer InternalLogin has already committed behind it: the new session is fenced
// before login_install() returns.
TEST_F(CraftLoginTest, InstallFailsStaleTermWhenANewerLoginCommittedBehindIt) {
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        loop_back(proposer_, *dev_, h, k);
        dev_->pause_apply();
        commit_login(/*term=*/2, /*rs_commit_lsn=*/5); // committed logins' watermarks never decrease
    };

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u); // ours did install
    EXPECT_EQ(dev_->client_token(), 42u);
    dev_->resume_apply();
}

// Across a leadership change, another leader's Sync past the login's watermark commits ahead of its InternalLogin:
// the session would start below committed slots, so the entry is rejected.
TEST_F(CraftLoginTest, InstallFailsNoQuorumWhenASyncPassedTheWatermarkAheadOfIt) {
    dev_->seed_lsns(7, {});
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        commit_sync(/*rs_commit_lsn=*/7);
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_EQ(dev_->term(), 0u);
}

// A newer login has committed but not yet applied: the fence has risen though the session term hasn't.
TEST_F(CraftLoginTest, InstallFailsStaleTermWithoutProposingWhenALoginIsQueued) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    ASSERT_EQ(dev_->term(), 0u);

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42, /*term=*/0);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    EXPECT_TRUE(proposer_.proposed.empty());
    dev_->resume_apply();
}

TEST_F(CraftLoginTest, InstallOnAFollowerFailsNotLeaderWithoutProposing) {
    proposer_.leader = false;

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_TRUE(proposer_.proposed.empty());
}

TEST_F(CraftLoginTest, InstallProposalFailurePropagates) {
    proposer_.fail = true;

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_EQ(dev_->term(), 0u);
}

// The entry may still commit later; the client logs in again either way.
TEST_F(CraftLoginTest, InstallProposalTimeoutPropagates) {
    proposer_.time_out = true;

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(dev_->term(), 0u);
}

TEST_F(CraftLoginTest, InstallOnFaultedLeaderFailsInternalErrorWithoutProposing) {
    fault_partition();

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_TRUE(proposer_.proposed.empty());
}

// The partition faults while the proposal is out, and the proposal then times out: the permanent fault wins.
TEST_F(CraftLoginTest, InstallFaultedDuringATimedOutProposalFailsInternalError) {
    proposer_.on_propose = [this] { fault_partition(); };
    proposer_.time_out = true;

    auto r = do_login_install(/*rs_commit_lsn=*/5, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
}

// ── InternalLogin truncation (SDSTOR-22909) ───────────────────────────────────
//
// A login drops this member's slots above its watermark when it commits, in log order with every other entry's
// commit-time changes. Its apply waits for writes still in flight, then starts the session.

// The new session's Sync commits while the login that starts the session still waits to apply (a lagging member):
// the login's truncation mustn't undo what the Sync installed at its commit.
TEST_F(CraftLoginTest, ASyncCommittedBehindAQueuedLoginKeepsItsInstall) {
    dev_->seed_lsns(5, {});
    dev_->pause_apply();
    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);
    commit_sync(/*rs_commit_lsn=*/8, /*empty_slots=*/{7}, /*term=*/1);

    dev_->resume_apply();

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->last_append_lsn(), 8);
    EXPECT_TRUE(dev_->is_missing(6)); // no peer copy to fetch: still missing, not dropped
    EXPECT_TRUE(dev_->is_empty_slot(7));
    EXPECT_TRUE(dev_->is_missing(8));
}

// An old-session write is still in flight when a login commits with a watermark below it: the slot is dropped, the
// write is neither published nor acked when it lands, and the session starts only after it has landed.
TEST_F(CraftLoginTest, AWriteInFlightAboveTheWatermarkIsDropped) {
    dev_->seed_lsns(5, {});
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/7, /*term=*/0);
    ASSERT_FALSE(w->has_value());

    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);

    EXPECT_EQ(dev_->term(), 0u); // the apply waits for the write
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_FALSE(dev_->is_missing(6));

    journal_->write_gate.complete(true);

    ASSERT_TRUE(w->has_value());
    ASSERT_FALSE((*w)->has_value());
    EXPECT_EQ((*w)->error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_FALSE(dev_->is_missing(6));
    EXPECT_FALSE(dev_->is_missing(7));
    EXPECT_EQ(dev_->overlay_lsn_for(0), -1);
}

// The same write at or below the watermark is the old session's copy of a slot the login settled: it's published when
// it lands, but not acked.
TEST_F(CraftLoginTest, AWriteInFlightAtOrBelowTheWatermarkIsKeptButNotAcked) {
    dev_->seed_lsns(5, {4});
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/4, /*term=*/0);

    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);
    EXPECT_EQ(dev_->term(), 0u); // the apply waits for the write

    journal_->write_gate.complete(true);

    ASSERT_TRUE(w->has_value());
    ASSERT_FALSE((*w)->has_value());
    EXPECT_EQ((*w)->error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_FALSE(dev_->is_missing(4));
    EXPECT_EQ(dev_->overlay_lsn_for(0), 4);
}

// A member the login's poll missed holds old-session slots above the watermark. They go when the login commits there
// (the frontier, the gaps above it, an Empty verdict above it), and the session starts once it applies.
TEST_F(CraftLoginTest, AMemberThatMissedTheLoginTruncatesWhenItCommits) {
    dev_->seed_lsns(10, {7});
    dev_->seed_empty({9});
    dev_->pause_apply();

    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);

    EXPECT_EQ(dev_->last_append_lsn(), 5);
    EXPECT_FALSE(dev_->is_missing(7));
    EXPECT_FALSE(dev_->is_empty_slot(9));
    EXPECT_EQ(dev_->term(), 0u); // not applied yet

    dev_->resume_apply();

    EXPECT_EQ(dev_->term(), 1u);
}

// A login whose term isn't newer than the session's is ignored when it applies, so it truncates nothing either.
TEST_F(CraftLoginTest, ALoginThatIsntNewerTruncatesNothing) {
    dev_->seed_term(1);
    dev_->seed_lsns(10, {7});

    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);

    EXPECT_EQ(dev_->last_append_lsn(), 10);
    EXPECT_TRUE(dev_->is_missing(7));
    EXPECT_EQ(dev_->term(), 1u);
}

// A pre-resolution fill is in flight when another leader's login commits with a watermark below it: the fill is
// dropped when it lands, the round stops, and the login applies once it has landed.
TEST_F(CraftLoginTest, AFillInFlightAboveTheWatermarkIsDropped) {
    dev_->seed_lsns(5, {4});
    poller_.fetched = {holding(1, {zeros(4)}), holding(2)};
    journal_->hold_write = true;
    auto const resolved = start_login_resolve(/*rs_commit_lsn=*/5, {test_member_id(1), test_member_id(2)});
    ASSERT_FALSE(resolved->has_value()); // the fill of 4 is in write_slot

    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    EXPECT_EQ(dev_->term(), 0u); // the apply waits for the fill

    journal_->write_gate.complete(true);

    ASSERT_TRUE(resolved->has_value());
    ASSERT_FALSE((*resolved)->has_value());
    EXPECT_EQ((*resolved)->error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->last_append_lsn(), 3);
    EXPECT_FALSE(dev_->is_missing(4));
    EXPECT_EQ(dev_->overlay_lsn_for(0), -1);
}

// At or below the login's watermark, the same fill is published when it lands; the round still stops.
TEST_F(CraftLoginTest, AFillInFlightAtOrBelowTheWatermarkIsKept) {
    dev_->seed_lsns(5, {4});
    poller_.fetched = {holding(1, {zeros(4)}), holding(2)};
    journal_->hold_write = true;
    auto const resolved = start_login_resolve(/*rs_commit_lsn=*/5, {test_member_id(1), test_member_id(2)});

    commit_login(/*term=*/1, /*rs_commit_lsn=*/5);
    EXPECT_EQ(dev_->term(), 0u); // the apply waits for the fill

    journal_->write_gate.complete(true);

    ASSERT_TRUE(resolved->has_value());
    ASSERT_FALSE((*resolved)->has_value());
    EXPECT_EQ((*resolved)->error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_FALSE(dev_->is_missing(4));
    EXPECT_EQ(dev_->overlay_lsn_for(0), 4);
}

// Writes 0, 3 and 5 hit the same LBA, with 1, 2 and 4 missing, so none is indexed. A login at 4 drops 5, the LBA's
// newest overlay version, at commit; 3 stays readable.
TEST_F(CraftLoginTest, ALoginKeepsTheOlderWriteBelowItsWatermarkReadable) {
    for (int64_t dlsn : {0, 3, 5}) {
        auto w = homeblocks::detail::sync_get(
            dev_->write(craft::client_hdr{0, -1, -1}, dlsn, /*addr=*/0, k_page_size, sisl::sg_list{}));
        ASSERT_TRUE(w.has_value());
    }
    ASSERT_EQ(dev_->overlay_lsn_for(0), 5);
    dev_->pause_apply();

    commit_login(/*term=*/1, /*rs_commit_lsn=*/4);
    EXPECT_EQ(dev_->overlay_lsn_for(0), 3);

    dev_->resume_apply();

    EXPECT_EQ(dev_->overlay_lsn_for(0), 3);
    EXPECT_EQ(dev_->term(), 1u);
}

// ── the write drain ───────────────────────────────────────────────────────────

// The leader's resolution and a login's apply both wait for the same write; when it lands, both go on. The login
// fenced the resolution's session, so that round stops.
TEST_F(CraftLoginTest, TwoDrainsWaitingOnTheSameWriteBothResume) {
    dev_->seed_lsns(2, {});
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/3, /*term=*/0);
    auto const resolved = start_login_resolve(/*rs_commit_lsn=*/3, {test_member_id(1), test_member_id(2)});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    EXPECT_EQ(drain_waiters(), 2u);

    journal_->write_gate.complete(true);

    ASSERT_TRUE(w->has_value());
    ASSERT_TRUE(resolved->has_value());
    ASSERT_FALSE((*resolved)->has_value());
    EXPECT_EQ((*resolved)->error(), stale_term());
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(drain_waiters(), 0u);
}

// A drain whose caller gives up while it waits leaves the waiter list, so the write landing later resumes nothing.
TEST_F(CraftLoginTest, AnAbandonedDrainLeavesTheWaiterList) {
    dev_->seed_lsns(3, {3});
    dev_->seed_in_flight(3);

    abandon_drain();
    EXPECT_EQ(drain_waiters(), 0u);

    dev_->release_in_flight(3); // would resume a destroyed frame if the waiter were still listed
}

// The first drain resumed destroys a second one still waiting: the second has stayed listed, so its own guard takes it
// off the list and nothing resumes its destroyed frame.
TEST_F(CraftLoginTest, ADrainResumedFirstCanDestroyAnotherStillWaiting) {
    dev_->seed_lsns(3, {3});
    dev_->seed_in_flight(3);
    auto const second = std::make_shared< std::unique_ptr< HeldTask > >();
    start_drain_then([second] { second->reset(); });
    *second = hold_drain();
    ASSERT_EQ(drain_waiters(), 2u);

    dev_->release_in_flight(3);

    EXPECT_FALSE(*second);
    EXPECT_EQ(drain_waiters(), 0u);
}

// The drain resumed first starts another write before the second one resumes: the second keeps waiting, for that write.
TEST_F(CraftLoginTest, ADrainWaitsForAWriteStartedByOneResumedAheadOfIt) {
    dev_->seed_lsns(4, {3, 4});
    dev_->seed_in_flight(3);
    auto const second_done = std::make_shared< bool >(false);
    start_drain_then([dev = dev_] { dev->seed_in_flight(4); });
    start_drain_then([second_done] { *second_done = true; });
    ASSERT_EQ(drain_waiters(), 2u);

    dev_->release_in_flight(3);

    EXPECT_FALSE(*second_done);
    EXPECT_EQ(drain_waiters(), 1u);

    dev_->release_in_flight(4);

    EXPECT_TRUE(*second_done);
    EXPECT_EQ(drain_waiters(), 0u);
}

// A write lands on another thread while the drain resumed first is still running: that release leaves the rest to the
// thread already resuming drains, so two releases can't each take a waiter off the list before either runs. The first
// then destroys the second, whose guard takes it off the list, and nothing resumes it.
TEST_F(CraftLoginTest, AReleaseWhileADrainIsResumingLeavesTheRestToIt) {
    dev_->seed_lsns(4, {3, 4});
    dev_->seed_in_flight(3);
    auto const first_running = std::make_shared< std::latch >(1);
    auto const first_may_go_on = std::make_shared< std::latch >(1);
    auto const second = std::make_shared< std::unique_ptr< HeldTask > >();
    start_drain_then([dev = dev_, first_running, first_may_go_on, second] {
        dev->seed_in_flight(4);
        first_running->count_down();
        first_may_go_on->wait();
        second->reset();
    });
    *second = hold_drain();
    ASSERT_EQ(drain_waiters(), 2u);

    std::thread releaser{[dev = dev_] { dev->release_in_flight(3); }};
    first_running->wait();
    dev_->release_in_flight(4); // nothing in flight now, but the first drain is still resuming

    EXPECT_EQ(drain_waiters(), 1u); // the second still waits
    first_may_go_on->count_down();
    releaser.join();

    EXPECT_FALSE(*second);
    EXPECT_EQ(drain_waiters(), 0u);
}

// A login has already replaced this round's session, and a write is in flight (the new session's, say): resolution
// fails STALE_TERM at once rather than wait for it.
TEST_F(CraftLoginTest, ResolveForAReplacedSessionDoesNotWaitForWrites) {
    dev_->seed_term(1);
    dev_->seed_lsns(3, {3});
    dev_->seed_in_flight(3);
    auto const resolved = start_login_resolve(/*rs_commit_lsn=*/3, {test_member_id(1), test_member_id(2)}); // term 0

    EXPECT_TRUE(resolved->has_value()); // didn't wait for the write
    dev_->release_in_flight(3);

    ASSERT_TRUE(resolved->has_value());
    ASSERT_FALSE((*resolved)->has_value());
    EXPECT_EQ((*resolved)->error(), stale_term());
}

// ── stale tails (SDSTOR-26847) ────────────────────────────────────────────────
//
// Each test commits a login at term 1 with watermark 3 here, then resolves as the next login at term 1. A member that
// missed that login can still hold a term-0 slot above 3: the login dropped it.

// Member 1 holds only a slot the login dropped, so it lacks the slot: with member 2's lack, a quorum does, and the slot
// is voted Empty rather than filled with the dropped write.
TEST_F(CraftLoginTest, ResolveCountsASlotALoginDroppedAsLacking) {
    dev_->seed_lsns(3, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    ASSERT_EQ(dev_->term(), 1u);
    poller_.fetched = {holding(1, {zeros(4, /*term=*/0)}), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/4, {test_member_id(1), test_member_id(2)}, /*term=*/1);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(*r, (std::vector< int64_t >{4}));
    EXPECT_FALSE(journal_->slots.contains(4));
}

// Slots the login kept are filled, each journaled at the term it was written at: an old-session slot at the login's
// watermark, and a current-session one above it.
TEST_F(CraftLoginTest, ResolveFillsSlotsNoLoginDroppedAtTheirOwnTerms) {
    dev_->seed_lsns(2, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    ASSERT_EQ(dev_->term(), 1u);
    poller_.fetched = {holding(1, {zeros(3, /*term=*/0), zeros(4, /*term=*/1)}), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/4, {test_member_id(1), test_member_id(2)}, /*term=*/1);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(r->empty());
    ASSERT_TRUE(journal_->slots.contains(3));
    EXPECT_EQ(journal_->slots[3].term, 0u);
    ASSERT_TRUE(journal_->slots.contains(4));
    EXPECT_EQ(journal_->slots[4].term, 1u);
}

// One member holds the dropped write and another the current session's: the slot is filled with the current one,
// whichever reply comes first.
TEST_F(CraftLoginTest, ResolveFillsFromALiveCopyOverADroppedOne) {
    dev_->seed_lsns(3, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    poller_.fetched = {holding(1, {zeros(4, /*term=*/0, /*lba=*/0)}),
                       holding(2, {zeros(4, /*term=*/1, /*lba=*/k_page_size)})};

    auto r = do_login_resolve(/*rs_commit_lsn=*/4, {test_member_id(1), test_member_id(2)}, /*term=*/1);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(r->empty());
    ASSERT_TRUE(journal_->slots.contains(4));
    EXPECT_EQ(journal_->slots[4].lba_off_bytes, k_page_size);
    EXPECT_EQ(journal_->slots[4].term, 1u);
}

// Two logins, at terms 1 (watermark 3) and 2 (watermark 5): each slot is judged by the first login after its own
// term. 4 at term 0 is one the term-1 login dropped, though it's below the latest watermark, and 5 at term 1 is live,
// though it's above the term-1 login's.
TEST_F(CraftLoginTest, ResolveJudgesASlotByTheFirstLoginAfterItsTerm) {
    dev_->seed_lsns(3, {});
    commit_login(/*term=*/1, /*rs_commit_lsn=*/3);
    commit_login(/*term=*/2, /*rs_commit_lsn=*/5);
    ASSERT_EQ(dev_->term(), 2u);
    poller_.fetched = {holding(1, {zeros(4, /*term=*/0), zeros(5, /*term=*/1)}), holding(2)};

    auto r = do_login_resolve(/*rs_commit_lsn=*/5, {test_member_id(1), test_member_id(2)}, /*term=*/2);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(*r, (std::vector< int64_t >{4}));
    EXPECT_FALSE(journal_->slots.contains(4));
    ASSERT_TRUE(journal_->slots.contains(5));
    EXPECT_EQ(journal_->slots[5].term, 1u);
}

// ── login(): the assembled sequence (SDSTOR-22893) ────────────────────────────
//
// The steps above, chained: poll, resolve, Sync, InternalLogin. The cluster-level outcome (every member converged on
// the watermark) is in test_craft_login_cluster.cpp.

std::error_condition offline() { return make_error_condition(volume_error::OFFLINE); }

// The whole sequence on a 3-voter leader: the Sync, then the InternalLogin, both with the client's token; the result
// is the new session, dLSN = the watermark, and the voters as members (ids only: no endpoints).
TEST_F(CraftLoginTest, LoginInstallsTheNextSession) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 3)};
    poller_.fetched = {holding(1), holding(2)};

    auto r = do_login(/*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 1u);
    EXPECT_EQ(r->dLSN, 4);
    EXPECT_EQ(r->leader_hint, craft::peer_id_t{});
    ASSERT_EQ(r->members.size(), 3u);
    for (uint32_t i = 0; i < 3; ++i) {
        EXPECT_EQ(r->members[i].id, test_member_id(i));
        EXPECT_TRUE(r->members[i].addr.empty());
    }
    EXPECT_EQ(poller_.last_term, 1u);
    EXPECT_TRUE(poller_.last_is_login);

    ASSERT_EQ(proposer_.proposed.size(), 2u);
    auto const sync = decode(proposer_.proposed[0]);
    EXPECT_EQ(sync.type, CraftEntryType::SyncRSCommitLSN);
    EXPECT_EQ(sync.rs_commit_lsn, 4);
    EXPECT_EQ(sync.client_token, 42u);
    auto& [header, key] = proposer_.proposed[1];
    EXPECT_EQ(reinterpret_cast< CraftEntryHeader const* >(header.data())->type, CraftEntryType::InternalLogin);
    auto const login = parse_internal_login(sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
    ASSERT_TRUE(login);
    EXPECT_EQ(login->term, 1u);
    EXPECT_EQ(login->client_token, 42u);
    EXPECT_EQ(login->rs_commit_lsn, 4);

    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->client_token(), 42u);
    EXPECT_EQ(dev_->commit_lsn(), 4);
    // The new session admits the client's next write, at dLSN + 1.
    auto const w = start_write(/*dlsn=*/5, /*term=*/1);
    ASSERT_TRUE(w->has_value());
    EXPECT_TRUE(w->value().has_value()) << w->value().error().message();
}

// client_token 0 is the leader's stand-in's (k_stand_in_token). A client's session with it would be taken for the
// stand-in's, and the lease would never log it out. So a client's login with it is refused before it polls or proposes
// anything, on a follower too (no redirect), here with everything set up for the login above to succeed.
TEST_F(CraftLoginTest, ALoginWithTheStandInsTokenIsRefused) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 3)};
    poller_.fetched = {holding(1), holding(2)};

    auto const r = do_login(CraftReplDev::k_stand_in_token);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ(poller_.poll_calls, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->term(), 0u);

    proposer_.leader = false;
    auto const on_follower = do_login(CraftReplDev::k_stand_in_token);
    ASSERT_FALSE(on_follower.has_value());
    EXPECT_EQ(on_follower.error(), std::make_error_condition(std::errc::invalid_argument));

    // Any other token logs in as before.
    proposer_.leader = true;
    auto const ok_login = do_login(/*client_token=*/42);
    ASSERT_TRUE(ok_login.has_value()) << ok_login.error().message();
    EXPECT_EQ(ok_login->term, 1u);
    EXPECT_EQ(dev_->client_token(), 42u);
}

// The resolve's verdicts ride the login's Sync: a slot no quiesced member holds is Empty.
TEST_F(CraftLoginTest, LoginCarriesTheResolvedEmpties) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 3), reply(2, 3)};
    poller_.fetched = {holding(1), holding(2)}; // both lack 3, as does the leader

    auto r = do_login(/*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->dLSN, 3);
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[0]).empty_slots, (std::vector< int64_t >{3}));
    EXPECT_EQ(dev_->commit_lsn(), 3);
}

// A second login replaces the first: T is the latest committed login's term, so the session moves to T + 1 = 2.
TEST_F(CraftLoginTest, ASecondLoginMovesToTheNextTerm) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4, /*term=*/0), reply(2, 4, /*term=*/0)};
    poller_.fetched = {holding(1), holding(2)};
    ASSERT_TRUE(do_login(/*client_token=*/42).has_value());
    poller_.replies = {reply(1, 4, /*term=*/1), reply(2, 4, /*term=*/1)};

    auto r = do_login(/*client_token=*/43);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 2u);
    EXPECT_EQ(poller_.last_term, 2u);
    EXPECT_EQ(dev_->term(), 2u);
    EXPECT_EQ(dev_->client_token(), 43u);
}

// A follower answers with a redirect (term 0) naming the leader it knows of, and touches nothing. (The NOT_LEADER
// error of resync.md C1 replaces this in S7 PR 10.)
TEST_F(CraftLoginTest, LoginOnAFollowerRedirectsToTheLeader) {
    proposer_.leader = false;
    proposer_.leader_hint = test_member_id(2);

    auto r = do_login(/*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 0u);
    EXPECT_EQ(r->leader_hint, test_member_id(2));
    EXPECT_TRUE(r->members.empty());
    EXPECT_EQ(poller_.poll_calls, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
}

// Right after an election the leader's committed state may lag its log: retry later.
TEST_F(CraftLoginTest, LoginBeforeTheGroupIsReadyIsOffline) {
    proposer_.ready = false;

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), offline());
    EXPECT_EQ(poller_.poll_calls, 0);
}

TEST_F(CraftLoginTest, LoginOnAFaultedPartitionFails) {
    fault_partition();

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(poller_.poll_calls, 0);
}

// A login committed but not yet applied here (a new leader catching up, say): the session it installs is the one to
// replace, so login waits for its apply, then polls at its term. The login resumes on the apply drainer, where this
// mock's synchronous propose() can't see its own entry apply (a real proposal suspends until it does), so the Sync
// proposal fails here; ASecondLoginMovesToTheNextTerm covers the rest of a login at T = 1.
TEST_F(CraftLoginTest, LoginWaitsForACommittedLoginToApply) {
    // Held in the journal: the term-1 login's watermark covers them, so none of them can be judged Empty now.
    for (int64_t l = 0; l <= 4; ++l)
        ASSERT_TRUE(write_zeros(l).has_value());
    dev_->pause_apply();
    commit_login(/*term=*/1);
    poller_.replies = {reply(1, 4, /*term=*/1), reply(2, 4, /*term=*/1)};
    poller_.fetched = {holding(1), holding(2)};
    proposer_.fail = true;

    auto const r = start_login(/*client_token=*/42);
    EXPECT_FALSE(r->has_value());
    EXPECT_EQ(poller_.poll_calls, 0);
    EXPECT_EQ(login_apply_waiters(), 1u);

    dev_->resume_apply();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::io_error));
    EXPECT_EQ(poller_.poll_calls, 1);
    EXPECT_EQ(poller_.last_term, 2u);
    EXPECT_EQ(login_apply_waiters(), 0u);
    EXPECT_EQ(dev_->term(), 1u);
}

// A fault while a login waits for a committed login's apply ends the wait: the apply won't come.
TEST_F(CraftLoginTest, AFaultEndsALoginWaitingForAnApply) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const r = start_login(/*client_token=*/42);
    ASSERT_EQ(login_apply_waiters(), 1u);

    dev_->fault_for_test();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), make_error_condition(volume_error::INTERNAL_ERROR));
    EXPECT_EQ(login_apply_waiters(), 0u);
    dev_->resume_apply(); // the faulted partition drops what it queued
}

// Mid-election a follower knows no leader: login is OFFLINE (retry), not a redirect to nowhere.
TEST_F(CraftLoginTest, LoginOnAFollowerThatKnowsNoLeaderIsOffline) {
    proposer_.leader = false; // leader_hint stays nil

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), offline());
}

// Readiness is checked again once the watermark lock is held: leadership may have moved and come back meanwhile.
TEST_F(CraftLoginTest, LoginRechecksReadinessAfterTheLock) {
    auto held = std::make_optional(hold_watermark());
    auto const r = start_login(/*client_token=*/42);
    ASSERT_FALSE(r->has_value());
    proposer_.ready = false;

    held.reset();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), offline());
    EXPECT_EQ(poller_.poll_calls, 0);
}

// A login that gives up while it waits (its caller's deadline, S7 PR 10) leaves no waiter behind.
TEST_F(CraftLoginTest, AnAbandonedLoginLeavesNoApplyWaiter) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    {
        auto held = hold_login(/*client_token=*/42);
        EXPECT_EQ(login_apply_waiters(), 1u);
    }
    EXPECT_EQ(login_apply_waiters(), 0u);
    dev_->resume_apply();
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(poller_.poll_calls, 0);
}

// The login resumed first destroys another still waiting (its caller gave up): the second stayed listed until its
// turn, so its own guard takes it off the list and nothing resumes its destroyed frame.
TEST_F(CraftLoginTest, ALoginResumedFirstCanDestroyAnotherStillWaiting) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const second = std::make_shared< std::unique_ptr< HeldTask > >();
    start_wait_then(/*term=*/1, [second] { second->reset(); });
    *second = hold_wait(/*term=*/1);
    ASSERT_EQ(login_apply_waiters(), 2u);

    dev_->resume_apply();

    EXPECT_FALSE(*second);
    EXPECT_EQ(login_apply_waiters(), 0u);
    EXPECT_EQ(dev_->term(), 1u);
}

// The same when the queue stops: stop_apply() wakes the waiters one at a time too.
TEST_F(CraftLoginTest, ALoginWokenByAStopCanDestroyAnotherStillWaiting) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const second = std::make_shared< std::unique_ptr< HeldTask > >();
    start_wait_then(/*term=*/1, [second] { second->reset(); });
    *second = hold_wait(/*term=*/1);
    ASSERT_EQ(login_apply_waiters(), 2u);

    (void)homeblocks::detail::sync_get(dev_->stop_apply());

    EXPECT_FALSE(*second);
    EXPECT_EQ(login_apply_waiters(), 0u);
}

// A waiter woken before its login applies lists itself again and is woken by the next one; the wake doesn't spin on
// it.
TEST_F(CraftLoginTest, AWaiterForALaterLoginKeepsWaitingAcrossAnEarlierOne) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    commit_login(/*term=*/2);
    auto const done = std::make_shared< bool >(false);
    start_wait_then(/*term=*/2, [done] { *done = true; });

    dev_->resume_apply();

    EXPECT_TRUE(*done);
    EXPECT_EQ(dev_->term(), 2u);
    EXPECT_EQ(login_apply_waiters(), 0u);
}

// This member steps down while the InternalLogin applies: the session is installed, but the member list is a
// follower's view, so login answers NOT_LEADER and the client logs in again at the new leader.
TEST_F(CraftLoginTest, LoginThatLosesLeadershipDuringTheInstallIsNotLeader) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        loop_back(proposer_, *dev_, h, k);
        if (reinterpret_cast< CraftEntryHeader const* >(h.cbytes())->type == CraftEntryType::InternalLogin)
            proposer_.leader = false;
    };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_EQ(dev_->term(), 1u);
}

// Each step's failure ends the login with nothing installed: it proposes LoginAborted for its term, which lifts its
// fence, and the client retries.
CraftEntryType type_of(std::pair< std::vector< uint8_t >, std::vector< uint8_t > > const& entry) {
    return reinterpret_cast< CraftEntryHeader const* >(entry.first.data())->type;
}
std::optional< LoginAbortedEntry > aborted(std::pair< std::vector< uint8_t >, std::vector< uint8_t > > const& entry) {
    if (type_of(entry) != CraftEntryType::LoginAborted) return std::nullopt;
    return parse_login_aborted(
        sisl::blob{const_cast< uint8_t* >(entry.second.data()), static_cast< uint32_t >(entry.second.size())});
}

TEST_F(CraftLoginTest, LoginFailsWhenThePollFallsShortOfAQuorum) {
    loop_back_proposals();
    proposer_.members = 5;
    poller_.replies = {reply(1, 4)};

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    auto const abort = aborted(proposer_.proposed[0]);
    ASSERT_TRUE(abort);
    EXPECT_EQ(abort->term, 1u);
    EXPECT_EQ(dev_->term(), 0u);
}

TEST_F(CraftLoginTest, LoginFailsWhenASlotStaysUnresolved) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};            // only member 1 is quiesced
    poller_.fetched = {holding(2, {zeros(3)})}; // and it doesn't answer the fetch

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
    EXPECT_EQ(dev_->term(), 0u);
}

TEST_F(CraftLoginTest, LoginFailsWhenItsSyncDoesNotCommit) {
    proposer_.fail = true; // the LoginAborted too: a new leader or the next login ends the fence then
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::io_error));
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->term(), 0u);
}

// The InternalLogin's proposal times out after the Sync committed: login fails, no new session is installed, and the
// LoginAborted it proposes (which may lose to the InternalLogin, should that still commit) is recorded too.
TEST_F(CraftLoginTest, LoginFailsWhenItsInstallTimesOut) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        loop_back(proposer_, *dev_, h, k);
        proposer_.time_out = true; // the next proposals, the InternalLogin and the LoginAborted
    };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    ASSERT_EQ(proposer_.proposed.size(), 3u);
    EXPECT_EQ(type_of(proposer_.proposed[1]), CraftEntryType::InternalLogin);
    EXPECT_TRUE(aborted(proposer_.proposed[2]));
    EXPECT_EQ(dev_->term(), 0u);
}

// ── login(): abort, busy, the deadline (SDSTOR-22910) ─────────────────────────

// The abort lifts the login's fence: the old session writes again.
TEST_F(CraftLoginTest, AnAbortedLoginReadmitsTheOldSession) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};

    ASSERT_FALSE(do_login(/*client_token=*/42).has_value());

    auto const w = start_write(/*dlsn=*/3, /*term=*/0);
    ASSERT_TRUE(w->has_value());
    EXPECT_TRUE(w->value().has_value()) << w->value().error().message();
}

// No login takes an aborted term again: the next one goes above it.
TEST_F(CraftLoginTest, ALoginAfterAnAbortTakesATermAboveIt) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4)};
    proposer_.members = 5; // one reply short of a quorum: the first login aborts term 1
    ASSERT_FALSE(do_login(/*client_token=*/42).has_value());
    proposer_.members = 3;
    poller_.fetched = {holding(1), holding(2)};
    poller_.replies = {reply(1, 4), reply(2, 4)};

    auto r = do_login(/*client_token=*/43);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 2u);
    EXPECT_EQ(poller_.last_term, 2u);
    EXPECT_EQ(dev_->term(), 2u);
}

// A late InternalLogin for an aborted term installs nothing: the abort is final.
TEST_F(CraftLoginTest, AnInternalLoginForAnAbortedTermIsIgnored) {
    dev_->seed_lsns(4, {});
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    commit_aborted(/*term=*/1);

    commit_login(/*term=*/1);

    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_TRUE(start_write(/*dlsn=*/5, /*term=*/0)->value().has_value()) << "the old session is still the session";
}

// A member already fenced above the new term (another leader's unfinished login there) fails the poll, and the retry
// goes above that fence.
TEST_F(CraftLoginTest, ALoginGoesAboveAFenceItFoundOnAMember) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.fetched = {holding(1), holding(2)};
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.replies[1].reply.fence_term = 5; // member 2 is fenced at 5

    auto first = do_login(/*client_token=*/42);
    ASSERT_FALSE(first.has_value());
    EXPECT_EQ(first.error(), stale_term());
    poller_.replies[1].reply.fence_term = 0;

    auto r = do_login(/*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 6u);
}

// The login's term is aborted while it resolves (it lost leadership, the next leader aborted it, it leads again): it
// mustn't commit verdicts that rest on a fence the abort lifted. It fails before proposing its Sync.
TEST_F(CraftLoginTest, ALoginAbortedWhileItResolvesProposesNoSync) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 3), reply(2, 3)};
    poller_.fetched = {holding(1), holding(2)}; // both lack 3: it would be Empty
    poller_.on_fetch = [this] { commit_aborted(/*term=*/1); };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), stale_term());
    for (auto const& entry : proposer_.proposed)
        EXPECT_NE(type_of(entry), CraftEntryType::SyncRSCommitLSN);
    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_FALSE(dev_->is_empty_slot(3));
}

// The deadline passes while the InternalLogin is out: the session is installed (an abort would be ignored now), but the
// login reports timed_out, not success. The client's next login replaces the session.
TEST_F(CraftLoginTest, ALoginInstalledPastItsDeadlineTimesOut) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        if (reinterpret_cast< CraftEntryHeader const* >(h.cbytes())->type == CraftEntryType::InternalLogin)
            expire_login_deadline();
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(dev_->term(), 1u);
    EXPECT_EQ(proposer_.proposed.size(), 2u) << "no LoginAborted for an installed session";
}

// A login committed and applied while this one waited for the watermark lock (an earlier attempt's timed-out
// InternalLogin, say): this one replaces that session, not the one it saw before the wait.
TEST_F(CraftLoginTest, ALoginReplacesTheSessionThatAppliedWhileItWaitedForTheLock) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.fetched = {holding(1), holding(2)};
    poller_.replies = {reply(1, 4, /*term=*/1), reply(2, 4, /*term=*/1)};
    auto held = std::make_optional(hold_watermark());
    auto const r = start_login(/*client_token=*/42);
    ASSERT_FALSE(r->has_value());
    commit_login(/*term=*/1);
    ASSERT_EQ(dev_->term(), 1u);

    held.reset();

    ASSERT_TRUE(r->has_value());
    ASSERT_TRUE(r->value().has_value()) << r->value().error().message();
    EXPECT_EQ(r->value()->term, 2u);
    EXPECT_EQ(poller_.last_term, 2u);
    EXPECT_EQ(dev_->term(), 2u);
}

// A new leader's cleanup while a login of its own runs stays pending: that login may end before it polls anyone
// (here its deadline passes while it waits for the lock), and the timer's retry then ends the fence it found.
TEST_F(CraftLoginTest, ACleanupDuringALoginIsRetriedAfterIt) {
    loop_back_proposals();
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto held = std::make_optional(hold_watermark());
    auto const login = start_login(/*client_token=*/42);
    ASSERT_FALSE(login->has_value());

    dev_->on_become_leader();
    EXPECT_EQ(dev_->fence_term(), 1u) << "a login is running: not yet";

    expire_login_deadline();
    ASSERT_TRUE(login->has_value());
    held.reset();
    dev_->expire_overdue(); // the timer's retry

    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(dev_->aborted_upto(), 1u);
}

// One login at a time: a second, while the first waits, is turned away at once.
TEST_F(CraftLoginTest, ASecondConcurrentLoginIsBusy) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const first = start_login(/*client_token=*/42); // waits for login 1 to apply
    ASSERT_FALSE(first->has_value());

    auto r = do_login(/*client_token=*/43);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::device_or_resource_busy));
    expire_login_deadline();
    ASSERT_TRUE(first->has_value());
    dev_->resume_apply();
}

// The deadline ends a login waiting for a committed login to apply: timed_out, no waiter left, and nothing proposed
// (it fenced nobody yet).
TEST_F(CraftLoginTest, TheDeadlineEndsAWaitForALoginToApply) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const r = start_login(/*client_token=*/42);
    ASSERT_EQ(login_apply_waiters(), 1u);

    expire_login_deadline();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(login_apply_waiters(), 0u);
    EXPECT_TRUE(proposer_.proposed.empty());
    dev_->resume_apply(); // resumes nobody
    EXPECT_EQ(dev_->term(), 1u);
}

// ...and one waiting for the watermark lock: the lock it never took passes on as usual.
TEST_F(CraftLoginTest, TheDeadlineEndsAWaitForTheWatermarkLock) {
    auto held = std::make_optional(hold_watermark());
    auto const r = start_login(/*client_token=*/42);
    ASSERT_FALSE(r->has_value());

    expire_login_deadline();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::timed_out));
    held.reset();
    EXPECT_FALSE(watermark_locked());
    EXPECT_EQ(poller_.poll_calls, 0);
}

// ...and one draining the replaced session's writes after its poll: it then aborts its term.
TEST_F(CraftLoginTest, TheDeadlineEndsTheDrainAndAborts) {
    loop_back_proposals();
    dev_->seed_lsns(3, {3});
    dev_->seed_in_flight(3); // a fill: it counts for every session
    poller_.replies = {reply(1, 3), reply(2, 3)};
    auto const r = start_login(/*client_token=*/42);
    ASSERT_FALSE(r->has_value());
    ASSERT_EQ(drain_waiters(), 1u);

    expire_login_deadline();

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(drain_waiters(), 0u);
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
    dev_->release_in_flight(3); // resumes nobody
}

// C2: the login's drain waits for the replaced session's writes only. A newer session's write in flight (one admitted
// after a newer login applied, between the resolve's session check and its drain) doesn't hold it.
TEST_F(CraftLoginTest, TheLoginDrainWaitsForTheReplacedSessionsWritesOnly) {
    commit_login(/*term=*/1);
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/0, /*term=*/1); // parked mid-journal
    ASSERT_FALSE(w->has_value());

    EXPECT_TRUE(drain_upto(/*term=*/0)) << "session 0 has nothing in flight";
    auto const waited = start_drain_upto(/*term=*/1);
    EXPECT_FALSE(*waited) << "session 1's write holds a drain for it";

    journal_->write_gate.complete(true);
    EXPECT_TRUE(*waited);
    ASSERT_TRUE(w->has_value());
}

// A login's proposals end with its deadline too, and its Sync carries the login's own term; neither outlives it.
TEST_F(CraftLoginTest, ALoginsProposalsCarryItsDeadlineAndItsTerm) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};

    auto r = do_login(/*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(proposer_.proposed.size(), 2u);
    EXPECT_EQ(decode(proposer_.proposed[0]).login_term, 1u);
    EXPECT_TRUE(proposer_.last_deadline.has_value()) << "the InternalLogin";
    EXPECT_FALSE(login_proposal_deadline_set()) << "cleared before the lock was given back";
}

// The deadline passes during the poll: the login proposes nothing but its abort, and fails timed_out.
TEST_F(CraftLoginTest, TheDeadlinePassingDuringThePollProposesOnlyTheAbort) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};
    poller_.on_poll = [this] { expire_login_deadline(); };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(dev_->aborted_upto(), 1u);
}

// ...and during a resolution that then fails: timed_out, not the resolution's own error.
TEST_F(CraftLoginTest, TheDeadlinePassingDuringAFailedResolutionIsTimedOut) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};
    poller_.on_fetch = [this] { expire_login_deadline(); };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
}

// A login whose LoginAborted didn't commit leaves the cleanup pending: the timer ends the fence once proposals do.
TEST_F(CraftLoginTest, AFailedLoginAbortIsRetriedByTheCleanup) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};
    proposer_.fail = true;

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(dev_->fence_term(), 1u);
    EXPECT_EQ(cleanups_pending(), 1u);
    proposer_.fail = false;
    poller_.replies = {reply(1, 2), reply(2, 2)};
    dev_->expire_overdue();
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(dev_->aborted_upto(), 1u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// Leadership noticed before the peer fetcher is wired: the request is kept, and the timer runs it once it is.
TEST_F(CraftLoginTest, ACleanupRequestedBeforeTheFetcherIsWiredRunsOnceItIs) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1), reply(2, -1)};
    dev_->set_peer_fetcher(nullptr);

    dev_->on_become_leader();
    EXPECT_EQ(dev_->fence_term(), 1u);
    EXPECT_EQ(cleanups_pending(), 1u);

    dev_->set_peer_fetcher(&poller_);
    dev_->expire_overdue();
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// A login installs session 1 while the cleanup polls, and a fence at 2 stays (commit keeps the highest): the cleanup
// isn't done, and the retry ends that fence against the new session.
TEST_F(CraftLoginTest, ACleanupThatSeesTheSessionChangeLooksAgain) {
    loop_back_proposals();
    fence_at(2);
    poller_.replies = {reply(1, -1), reply(2, -1)};
    poller_.on_poll = [this] {
        if (dev_->term() == 0) commit_login(/*term=*/1);
    };

    dev_->on_become_leader();
    ASSERT_EQ(dev_->term(), 1u);
    EXPECT_EQ(dev_->fence_term(), 2u);
    EXPECT_EQ(cleanups_pending(), 1u);

    dev_->expire_overdue();
    EXPECT_EQ(dev_->aborted_upto(), 2u);
    EXPECT_EQ(dev_->fence_term(), 1u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// The cleanup asks every member, and before it takes the watermark lock: a slow poll doesn't hold Syncs and logins.
TEST_F(CraftLoginTest, TheCleanupPollsEveryMemberBeforeTakingTheLock) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto held = std::make_optional(hold_watermark());

    dev_->on_become_leader();
    EXPECT_EQ(poller_.every_member_polls, 1);
    EXPECT_EQ(poller_.poll_calls, 1);
    EXPECT_TRUE(cleanup_running());
    EXPECT_EQ(dev_->fence_term(), 1u);

    held.reset();
    EXPECT_FALSE(cleanup_running());
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// A voter that doesn't reply leaves the cleanup pending, retried after a backoff rather than every second.
TEST_F(CraftLoginTest, AVoterThatDoesNotReplyBacksTheCleanupOff) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1)}; // member 2 is down

    dev_->on_become_leader();
    EXPECT_EQ(dev_->fence_term(), 0u) << "the fence it found is ended";
    EXPECT_EQ(cleanups_pending(), 1u) << "member 2's fence is unknown";
    dev_->expire_overdue();
    EXPECT_EQ(poller_.every_member_polls, 1) << "backed off";

    end_cleanup_backoff();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    dev_->expire_overdue();
    EXPECT_EQ(poller_.every_member_polls, 2);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// The deadline passed by the time the login holds the lock (a hand-off wins over a later cancel): it fences nobody,
// so it polls nobody and has nothing to abort.
TEST_F(CraftLoginTest, ALoginPastItsDeadlineAtThePollFencesNobody) {
    loop_back_proposals();
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    proposer_.on_ready_check = [this] { expire_login_deadline(); }; // the check after the lock

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(poller_.poll_calls, 0);
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->fence_term(), 0u);
}

// The deadline passes during a poll that also fails: timed_out wins over the poll's own error.
TEST_F(CraftLoginTest, TheDeadlineWinsOverAFailedPoll) {
    loop_back_proposals();
    poller_.should_fail = true;
    poller_.on_poll = [this] { expire_login_deadline(); };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
}

// The deadline passes once the fetch returned: the resolution starts no slot I/O, it aborts.
TEST_F(CraftLoginTest, TheDeadlineStopsTheResolutionsSlotWrites) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1, {zeros(3), zeros(4)}), holding(2, {zeros(3), zeros(4)})};
    poller_.on_fetch = [this] { expire_login_deadline(); };

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(dev_->last_append_lsn(), 2) << "no slot was journalled past the deadline";
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
}

// The InternalLogin applies after the deadline but before the timer's sweep: still timed_out, the session stands.
TEST_F(CraftLoginTest, AnInstallPastTheDeadlineBeforeTheSweepTimesOut) {
    dev_->seed_lsns(4, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1), holding(2)};
    auto const timeout = HB_DYNAMIC_CONFIG(craft_login_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_login_timeout_ms = 50; });
    proposer_.on_commit = [this](sisl::blob const& h, sisl::blob const& k) {
        if (reinterpret_cast< CraftEntryHeader const* >(h.cbytes())->type == CraftEntryType::InternalLogin)
            std::this_thread::sleep_for(std::chrono::milliseconds{60});
        loop_back(proposer_, *dev_, h, k);
    };

    auto r = do_login(/*client_token=*/42);
    HB_SETTINGS_FACTORY().modifiable_settings([timeout](auto& s) { s.craft_login_timeout_ms = timeout; });

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(dev_->term(), 1u);
}

// A login that lost leadership and whose LoginAborted didn't commit keeps retrying it as a follower (forwarded to the
// leader): an old leader's poll still in flight can fence a member after the new leader's cleanup looked.
TEST_F(CraftLoginTest, AFollowerRetriesItsOwnFailedAbort) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};
    proposer_.fail = true;
    ASSERT_FALSE(do_login(/*client_token=*/42).has_value());
    ASSERT_EQ(dev_->fence_term(), 1u);

    proposer_.leader = false;
    proposer_.fail = false;
    dev_->expire_overdue();

    EXPECT_EQ(dev_->aborted_upto(), 1u);
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// ── logout (SDSTOR-26202) ──

// A logout on the leader ends the session: the old client's write, read and keep_alive are STALE_TERM after it, and
// the term is kept.
TEST_F(CraftLoginTest, ALogoutEndsTheSession) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    ASSERT_EQ(term, 1u);
    craft::client_hdr const hdr{term, -1, -1};

    auto r = homeblocks::detail::sync_get(dev_->logout(hdr));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(dev_->logged_out());
    EXPECT_EQ(dev_->term(), 1u);
    auto const w = start_write(/*dlsn=*/0, term);
    ASSERT_TRUE(w->has_value());
    ASSERT_FALSE(w->value().has_value());
    EXPECT_EQ(w->value().error(), stale_term());
    auto const ka = homeblocks::detail::sync_get(dev_->keep_alive(hdr));
    ASSERT_FALSE(ka.has_value());
    EXPECT_EQ(ka.error(), stale_term());
    std::vector< uint8_t > buf(k_page_size);
    sisl::sg_list dest;
    dest.size = buf.size();
    dest.iovs.push_back(iovec{buf.data(), buf.size()});
    auto const rd =
        homeblocks::detail::sync_get(dev_->read(hdr, /*read_lsn=*/-1, /*addr=*/0, k_page_size, std::move(dest)));
    ASSERT_FALSE(rd.has_value());
    EXPECT_EQ(rd.error(), stale_term());
}

// A logout at another term, or a second one, is STALE_TERM: only the session's own client ends it, once.
TEST_F(CraftLoginTest, ALogoutAtAnotherTermIsStale) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);

    auto wrong = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{term + 1, -1, -1}));
    ASSERT_FALSE(wrong.has_value());
    EXPECT_EQ(wrong.error(), stale_term());
    EXPECT_FALSE(dev_->logged_out());

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{term, -1, -1})).has_value());
    auto again = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{term, -1, -1}));
    ASSERT_FALSE(again.has_value());
    EXPECT_EQ(again.error(), stale_term());
}

// A follower answers NOT_LEADER, because a logout reply has no room for a redirect.
TEST_F(CraftLoginTest, ALogoutOnAFollowerIsNotLeader) {
    commit_login(/*term=*/1);
    proposer_.leader = false;

    auto r = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{1, -1, -1}));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_TRUE(proposer_.proposed.empty());
}

// A logout while a login runs here is busy, because that login replaces the session the logout names.
TEST_F(CraftLoginTest, ALogoutDuringALoginIsBusy) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    auto const login = start_login(/*client_token=*/43); // waits for login 1 to apply

    auto r = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{1, -1, -1}));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::device_or_resource_busy));
    expire_login_deadline();
    ASSERT_TRUE(login->has_value());
    dev_->resume_apply();
}

// A write admitted before the logout is still in its journal write when the logout commits: it isn't acked
// (STALE_TERM), because its session has ended, but its slot is published, so the replacement login's resolution
// finds it locally instead of losing it.
TEST_F(CraftLoginTest, AWriteInFlightAcrossALogoutIsKeptButNotAcked) {
    dev_->seed_lsns(2, {});
    commit_login(/*term=*/1);
    ASSERT_EQ(dev_->term(), 1u);
    journal_->hold_write = true;
    auto const w = start_write(/*dlsn=*/3, /*term=*/1);
    ASSERT_FALSE(w->has_value());

    commit_logout(/*term=*/1);
    ASSERT_TRUE(dev_->logged_out());
    journal_->write_gate.complete(true);

    ASSERT_TRUE(w->has_value());
    ASSERT_FALSE(w->value().has_value());
    EXPECT_EQ(w->value().error(), stale_term());
    EXPECT_EQ(dev_->last_append_lsn(), 3) << "its slot is published";
    EXPECT_FALSE(dev_->is_missing(3));
    EXPECT_TRUE(journal_->slots.count(3) > 0) << "journaled";
}

// The session's login has committed here but not applied yet: a logout of that session is OFFLINE (retry), not
// STALE_TERM, because the client would read STALE_TERM as "already logged out" and leave the session active.
TEST_F(CraftLoginTest, ALogoutBeforeItsLoginAppliesIsRetryable) {
    dev_->pause_apply();
    commit_login(/*term=*/1);
    ASSERT_EQ(dev_->term(), 0u);

    auto r = homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{1, -1, -1}));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(volume_error::OFFLINE));
    EXPECT_TRUE(proposer_.proposed.empty());
    dev_->resume_apply();
    ASSERT_EQ(dev_->term(), 1u);
    loop_back_proposals();
    EXPECT_TRUE(homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{1, -1, -1})).has_value());
    EXPECT_TRUE(dev_->logged_out());
}

// A login after a logout goes above the kept term and admits its client again.
TEST_F(CraftLoginTest, ALoginAfterALogoutTakesTheNextTerm) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const first = login_ok(42);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{first, -1, -1})).has_value());

    auto const second = login_ok(43);

    EXPECT_EQ(second, first + 1);
    EXPECT_FALSE(dev_->logged_out());
    EXPECT_EQ(dev_->client_token(), 43u);
    auto const w = start_write(/*dlsn=*/0, second);
    ASSERT_TRUE(w->has_value());
    EXPECT_TRUE(w->value().has_value()) << w->value().error().message();
}

// A Resolve that passed its check, then waited for the watermark lock behind a logout, finds the session ended once
// it has the lock: STALE_TERM, and no Sync proposed for the ended session.
TEST_F(CraftLoginTest, AResolveQueuedBehindALogoutIsStale) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    craft::client_hdr const hdr{term, -1, -1};
    auto held = std::make_optional(hold_watermark());
    auto const out = std::make_shared< std::optional< status > >();
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, craft::client_hdr hdr,
                                  std::shared_ptr< std::optional< status > > out) -> sisl::async::task< void > {
        *out = co_await dev->logout(hdr);
    }(dev_, hdr, out));
    auto const res = std::make_shared< std::optional< result< craft::resolution_result > > >();
    homeblocks::detail::detach(
        [](std::shared_ptr< CraftReplDev > dev, craft::client_hdr hdr,
           std::shared_ptr< std::optional< result< craft::resolution_result > > > out) -> sisl::async::task< void > {
            *out = co_await dev->request_resolution(hdr, /*upto=*/0);
        }(dev_, hdr, res));
    ASSERT_FALSE(out->has_value());
    ASSERT_FALSE(res->has_value());
    auto const proposed = proposer_.proposed.size();

    held.reset(); // the logout goes first, then the Resolve

    ASSERT_TRUE(out->has_value());
    ASSERT_TRUE(out->value().has_value()) << out->value().error().message();
    ASSERT_TRUE(res->has_value());
    ASSERT_FALSE(res->value().has_value());
    EXPECT_EQ(res->value().error(), stale_term());
    EXPECT_EQ(proposer_.proposed.size(), proposed + 1) << "the logout's entry only";
}

// A logout waiting for the watermark lock, behind a round, while a login starts and queues behind it, is busy once it
// has the lock, because that login replaces the session the logout names. The login then runs.
TEST_F(CraftLoginTest, ALogoutFindsALoginStartedWhileItWaitedBusy) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    auto held = std::make_optional(hold_watermark());
    auto const out = std::make_shared< std::optional< status > >();
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev, uint64_t term,
                                  std::shared_ptr< std::optional< status > > out) -> sisl::async::task< void > {
        *out = co_await dev->logout(craft::client_hdr{term, -1, -1});
    }(dev_, term, out));
    auto const login = start_login(/*client_token=*/43);
    ASSERT_FALSE(out->has_value());

    held.reset();

    ASSERT_TRUE(out->has_value());
    ASSERT_FALSE(out->value().has_value());
    EXPECT_EQ(out->value().error(), std::make_error_condition(std::errc::device_or_resource_busy));
    EXPECT_FALSE(dev_->logged_out());
    ASSERT_TRUE(login->has_value());
    ASSERT_TRUE(login->value().has_value()) << login->value().error().message();
    EXPECT_EQ(login->value()->term, term + 1);
}

// Leadership moves just before the poll: it fails NOT_LEADER having fenced nobody, so it proposes no abort, because
// a LoginAborted for its term could end the new leader's login at that same term.
TEST_F(CraftLoginTest, ALoginThatFencedNobodyProposesNoAbort) {
    loop_back_proposals();
    proposer_.on_ready_check = [this] { proposer_.leader = false; }; // after the lock, before the poll

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER));
    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// The deadline passes while this member's fence is persisted: the poll isn't broadcast, and the local fence is
// aborted.
TEST_F(CraftLoginTest, TheDeadlinePassingDuringTheFencesPersistBroadcastsNothing) {
    auto* store = with_store();
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    store->hold = true;
    auto const r = start_login(/*client_token=*/42);
    ASSERT_FALSE(r->has_value());

    expire_login_deadline();
    store->gate.complete(true);

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(poller_.poll_calls, 0) << "not broadcast";
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
    EXPECT_EQ(dev_->fence_term(), 0u);
}

// The deadline passes while the login waits for the lock, and it's handed the lock before the timer's sweep: the
// deadline itself stops it, so it fences nobody.
TEST_F(CraftLoginTest, ALoginHandedTheLockPastItsDeadlineBeforeTheSweepPollsNobody) {
    auto const timeout = HB_DYNAMIC_CONFIG(craft_login_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_login_timeout_ms = 20; });
    auto held = std::make_optional(hold_watermark());
    auto const r = start_login(/*client_token=*/42);
    HB_SETTINGS_FACTORY().modifiable_settings([timeout](auto& s) { s.craft_login_timeout_ms = timeout; });
    std::this_thread::sleep_for(std::chrono::milliseconds{40});

    held.reset(); // handed over: no sweep has run

    ASSERT_TRUE(r->has_value());
    ASSERT_FALSE(r->value().has_value());
    EXPECT_EQ(r->value().error(), std::make_error_condition(std::errc::timed_out));
    EXPECT_EQ(poller_.poll_calls, 0);
    EXPECT_EQ(dev_->fence_term(), 0u);
}

// A higher term's abort doesn't end this member's own pending one, because it doesn't lift a fence at this term.
TEST_F(CraftLoginTest, AHigherAbortLeavesAnOwnPendingAbort) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};
    proposer_.fail = true;
    ASSERT_FALSE(do_login(/*client_token=*/42).has_value());
    ASSERT_EQ(dev_->fence_term(), 1u);
    proposer_.fail = false;
    commit_aborted(/*term=*/2); // another leader's login, aborted
    ASSERT_EQ(dev_->aborted_upto(), 2u);
    ASSERT_EQ(dev_->fence_term(), 1u);

    proposer_.leader = false;
    dev_->expire_overdue();

    EXPECT_EQ(dev_->fence_term(), 0u) << "its own abort was retried";
    EXPECT_EQ(cleanups_pending(), 0u);
}

// A cleanup that loses leadership while it polls proposes nothing, because the fence it sees may be the new leader's
// login's.
TEST_F(CraftLoginTest, ACleanupThatLosesLeadershipProposesNothing) {
    loop_back_proposals();
    fence_at(1); // the new leader's login, in progress
    poller_.replies = {reply(1, -1), reply(2, -1)};
    poller_.on_poll = [this] { proposer_.leader = false; };

    dev_->on_become_leader();

    EXPECT_TRUE(proposer_.proposed.empty());
    EXPECT_EQ(dev_->fence_term(), 1u);
    EXPECT_FALSE(cleanup_running());
}

// The login's poll throws once this member's fence is up: the exception skips give_up(), so login() records the
// fence as an own pending abort, and the cleanup ends it.
TEST_F(CraftLoginTest, ALoginThatThrowsAfterFencingLeavesItsAbortPending) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    poller_.throw_on_login_poll = true;

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(dev_->fence_term(), 1u);
    EXPECT_EQ(cleanups_pending(), 1u);
    poller_.throw_on_login_poll = false;
    dev_->expire_overdue();
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// The login's own abort throws: counted as not applied, so it is left to the cleanup like a failed one.
TEST_F(CraftLoginTest, AnAbortThatThrowsIsRetried) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})}; // unresolved: the login gives up and proposes only its abort
    proposer_.throw_on_propose = true;

    auto r = do_login(/*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    EXPECT_EQ(cleanups_pending(), 1u);
    proposer_.throw_on_propose = false;
    poller_.replies = {reply(1, 2), reply(2, 2)};
    dev_->expire_overdue();
    EXPECT_EQ(dev_->fence_term(), 0u);
}

// The cleanup's abort has a deadline, because with craft_raft_propose_timeout_ms 0 it would otherwise hold
// watermark_mu_ for as long as a quorum is missing.
TEST_F(CraftLoginTest, TheCleanupsAbortHasADeadline) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1), reply(2, -1)};

    dev_->on_become_leader();

    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(proposer_.last_deadline.has_value());
    EXPECT_FALSE(login_proposal_deadline_set()) << "cleared once the cleanup is done";
}

// A leader's own pending abort is retried even when the peer plane fails, because it needs no poll.
TEST_F(CraftLoginTest, AnOwnAbortIsRetriedWhenThePeerPollFails) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4)};
    poller_.fetched = {holding(2, {zeros(3)})};
    proposer_.fail = true;
    ASSERT_FALSE(do_login(/*client_token=*/42).has_value());
    ASSERT_EQ(dev_->fence_term(), 1u);
    proposer_.fail = false;
    poller_.should_fail = true; // the peer plane is down; RAFT works

    dev_->expire_overdue();

    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(dev_->aborted_upto(), 1u);
}

// The clock passes the deadline during the resolution, before any sweep: the deadline itself stops the login, so it
// proposes no Sync or InternalLogin, only its abort, and installs nothing.
TEST_F(CraftLoginTest, ALoginPastItsDeadlineMidwayBeforeTheSweepInstallsNothing) {
    loop_back_proposals();
    dev_->seed_lsns(2, {});
    poller_.replies = {reply(1, 4), reply(2, 4)};
    poller_.fetched = {holding(1, {zeros(3), zeros(4)}), holding(2, {zeros(3), zeros(4)})};
    auto const timeout = HB_DYNAMIC_CONFIG(craft_login_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_login_timeout_ms = 20; });
    poller_.on_fetch = [] { std::this_thread::sleep_for(std::chrono::milliseconds{40}); }; // no sweep runs

    auto r = do_login(/*client_token=*/42);
    HB_SETTINGS_FACTORY().modifiable_settings([timeout](auto& s) { s.craft_login_timeout_ms = timeout; });

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out));
    ASSERT_EQ(proposer_.proposed.size(), 1u);
    EXPECT_TRUE(aborted(proposer_.proposed[0]));
    EXPECT_EQ(dev_->term(), 0u);
    EXPECT_EQ(dev_->last_append_lsn(), 2) << "no slot journalled past the deadline";
}

// A new election ends the cleanup's backoff: the new leader's first try runs at once.
TEST_F(CraftLoginTest, ANewElectionEndsTheCleanupsBackoff) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1)}; // member 2 is down: the cleanup backs off
    dev_->on_become_leader();
    ASSERT_EQ(poller_.every_member_polls, 1);
    ASSERT_EQ(cleanups_pending(), 1u);

    poller_.replies = {reply(1, -1), reply(2, -1)};
    dev_->on_become_leader();

    EXPECT_EQ(poller_.every_member_polls, 2) << "not deferred by the backoff";
    EXPECT_EQ(cleanups_pending(), 0u);
}

// An election while an earlier cleanup still polls: that cleanup then fails for a voter that didn't reply, and must
// not set the backoff again, because the election cleared it and its first try would wait 30 s behind this failure.
TEST_F(CraftLoginTest, AnElectionDuringACleanupKeepsItsBackoffCleared) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1)}; // member 2 is down
    bool elected = false;
    poller_.on_poll = [&] {
        if (std::exchange(elected, true)) return;
        dev_->on_become_leader(); // the cleanup is running: this one is recorded, not started
    };

    dev_->on_become_leader();
    ASSERT_FALSE(cleanup_running());
    ASSERT_EQ(poller_.every_member_polls, 1);

    poller_.replies = {reply(1, -1), reply(2, -1)};
    dev_->expire_overdue(); // the timer's next tick

    EXPECT_EQ(poller_.every_member_polls, 2) << "not deferred by the failed cleanup's backoff";
    EXPECT_EQ(cleanups_pending(), 0u);
}

// A cleanup whose poll throws counts as failed: it isn't left running, and the timer retries it.
TEST_F(CraftLoginTest, ACleanupThatThrowsIsRetried) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1), reply(2, -1)};
    poller_.throw_on_every_member_poll = true;

    dev_->on_become_leader();
    EXPECT_FALSE(cleanup_running());
    EXPECT_EQ(cleanups_pending(), 1u);

    poller_.throw_on_every_member_poll = false;
    dev_->expire_overdue();
    EXPECT_EQ(dev_->fence_term(), 0u);
    EXPECT_EQ(cleanups_pending(), 0u);
}

// stop() ends a running cleanup's wait and starts no new one.
TEST_F(CraftLoginTest, StopEndsARunningCleanupAndStartsNoOther) {
    loop_back_proposals();
    fence_at(1);
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto held = std::make_optional(hold_watermark());
    dev_->on_become_leader();
    ASSERT_TRUE(cleanup_running());

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->stop(/*keep_queued=*/false)).has_value());

    EXPECT_FALSE(cleanup_running());
    EXPECT_EQ(dev_->fence_term(), 1u) << "it ended before proposing";
    held.reset();
    dev_->on_become_leader();
    EXPECT_EQ(poller_.every_member_polls, 1);
}

// ── detached steps (check_lease()) at stop() and after a fault ──

// Past the lease (craft_lease_timeout_ms, 5 minutes by default).
constexpr std::chrono::minutes k_past_lease{6};

// stop() ends a detached step waiting for the watermark lock (the stand-in's login, here) and starts no other, because
// a step resuming after teardown would use the peer fetcher and proposer freed.
TEST_F(CraftLoginTest, StopEndsAStandInWaitingForTheLockAndStartsNoOther) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->logout(craft::client_hdr{term, -1, -1})).has_value());
    auto held = std::make_optional(hold_watermark());
    dev_->age_lease(k_past_lease);
    dev_->expire_overdue();
    ASSERT_TRUE(dev_->detached_running()) << "the stand-in waits for the lock";
    auto const polls = poller_.poll_calls;
    auto const proposed = proposer_.proposed.size();

    ASSERT_TRUE(homeblocks::detail::sync_get(dev_->stop(/*keep_queued=*/false)).has_value());

    EXPECT_FALSE(dev_->detached_running());
    EXPECT_EQ(dev_->term(), term) << "not stood in for";
    EXPECT_TRUE(dev_->logged_out());
    held.reset();
    dev_->age_lease(k_past_lease);
    dev_->expire_overdue();
    EXPECT_FALSE(dev_->detached_running());
    EXPECT_EQ(poller_.poll_calls, polls) << "no step polled";
    EXPECT_EQ(proposer_.proposed.size(), proposed);
}

// ...and waits for one whose poll is out, which the cancel can't end: once the poll answers, the step proposes nothing
// (the lease's logout, here), and none starts after it.
TEST_F(CraftLoginTest, StopWaitsForADetachedStepsPollAndStartsNoOther) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    poller_.replies = {reply(1, -1, term), reply(2, -1, term)}; // in the session, with no word of the client
    dev_->age_lease(k_past_lease);
    auto const polls = poller_.every_member_polls;
    poller_.hold_poll = true;
    dev_->expire_overdue();
    ASSERT_TRUE(dev_->detached_running());
    ASSERT_EQ(poller_.every_member_polls, polls + 1) << "the lease's poll is out";
    auto const proposed = proposer_.proposed.size();
    auto const stopped = std::make_shared< std::optional< status > >();
    homeblocks::detail::detach([](std::shared_ptr< CraftReplDev > dev,
                                  std::shared_ptr< std::optional< status > > out) -> sisl::async::task< void > {
        *out = co_await dev->stop(/*keep_queued=*/false);
    }(dev_, stopped));
    EXPECT_FALSE(stopped->has_value()) << "it waits for the step";

    poller_.poll_gate.complete(true);

    ASSERT_TRUE(stopped->has_value());
    EXPECT_TRUE(stopped->value().has_value());
    EXPECT_FALSE(dev_->detached_running());
    EXPECT_FALSE(dev_->logged_out());
    EXPECT_EQ(proposer_.proposed.size(), proposed) << "no InternalLogout";
    dev_->age_lease(k_past_lease);
    dev_->expire_overdue();
    EXPECT_EQ(poller_.every_member_polls, polls + 1) << "no step after stop()";
}

// A partition that faults while the lease's poll is out logs nobody out: it could neither stand in after the logout
// nor take another step, so the other members would stay logged out with nobody to stand in.
TEST_F(CraftLoginTest, TheLeaseLogsNobodyOutOnceThePartitionFaulted) {
    loop_back_proposals();
    poller_.replies = {reply(1, -1), reply(2, -1)};
    auto const term = login_ok(42);
    poller_.replies = {reply(1, -1, term), reply(2, -1, term)};
    poller_.on_poll = [this] { dev_->fault_for_test(); };
    dev_->age_lease(k_past_lease);
    auto const polls = poller_.every_member_polls;
    auto const proposed = proposer_.proposed.size();

    dev_->expire_overdue();

    EXPECT_EQ(poller_.every_member_polls, polls + 1) << "the lease asked the members";
    EXPECT_FALSE(dev_->detached_running());
    EXPECT_EQ(proposer_.proposed.size(), proposed) << "no InternalLogout";
    EXPECT_FALSE(dev_->logged_out());
}

// ...nor heals: the stand-in's session proposes no Sync once the partition faulted while the heal's poll was out.
TEST_F(CraftLoginTest, TheStandInHealsNothingOnceThePartitionFaulted) {
    dev_->seed_lsns(5, {});
    dev_->seed_commit_lsn(5);
    std::vector< uint8_t > key(sizeof(InternalLoginPayload));
    serialize_internal_login(key.data(), CraftReplDev::k_stand_in_token, /*term=*/1, /*rs_commit_lsn=*/5);
    commit_entry(CraftEntryType::InternalLogin, key);
    commit_sync(/*rs_commit_lsn=*/5);
    ASSERT_EQ(dev_->term(), 1u);
    ASSERT_EQ(dev_->client_token(), CraftReplDev::k_stand_in_token);
    poller_.replies = {reply(1, 5, /*term=*/1), reply(2, 5, /*term=*/1)}; // neither has committed the watermark
    poller_.on_poll = [this] { dev_->fault_for_test(); };
    auto const polls = poller_.poll_calls;
    auto const proposed = proposer_.proposed.size();

    dev_->expire_overdue();

    EXPECT_EQ(poller_.poll_calls, polls + 1) << "the heal asked the members";
    EXPECT_FALSE(dev_->detached_running());
    EXPECT_EQ(proposer_.proposed.size(), proposed) << "no Sync";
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
