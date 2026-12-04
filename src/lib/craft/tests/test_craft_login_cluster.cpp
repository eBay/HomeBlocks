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

// login() on a 3-member mock cluster (S7 / SDSTOR-22893): three CraftReplDevs with mock journals, a mock RAFT that
// commits every proposed entry on each live member in log order, and peer fetchers that route a member's polls and
// fetches to the other members' own get_rs_commit_lsn() and fetch_data(). Each member starts with a different journal
// (written by the client before the login, as an old session leaves them); once login returns, every live member must
// have converged on the watermark: commit_lsn == last_append_lsn == dLSN, the new session's term, and the same slots.
//
// A member that is down gets no polls, no fetches and no commits; RAFT hands it the entries it missed, in order, when
// it comes back, as a lagging follower's log catches up.
//
// This TU defines SISL_LOGGING_DEF for the homeblocks module because it compiles craft_repl_dev.cpp directly (same
// pattern as test_craft_login.cpp).

#include <gtest/gtest.h>
#include <array>
#include <map>
#include <optional>
#include <vector>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include <craft/peer.hpp>
#include "craft/craft_peer_transport.hpp"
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
static constexpr uint32_t k_members = 3;

// A journal that keeps each slot's term, so a fetched slot carries it as the real one does.
class ClusterJournal : public CraftJournalBackend {
public:
    std::map< int64_t, JournalSlot > slots;
    async_result< homestore::multi_blk_id > alloc_write_data(sisl::sg_list const&, lba_count_t) override {
        co_return homestore::multi_blk_id{};
    }
    async_status write_slot(int64_t lsn, uint64_t term, lba_t lba, lba_count_t len, homestore::multi_blk_id blkid,
                            bool all_zeros, std::vector< homestore::csum_t > const& csums) override {
        slots[lsn] = JournalSlot{.lsn = lsn,
                                 .term = term,
                                 .all_zeros = all_zeros,
                                 .lba_off_bytes = lba,
                                 .len_bytes = len,
                                 .blkid = blkid,
                                 .csums = csums};
        co_return ok();
    }
    async_result< JournalSlot > read_slot(int64_t lsn) override { co_return co_await mock_read_slot(*this, lsn); }
    async_status free_data(homestore::multi_blk_id) override { co_return ok(); }
    async_status free_slot(int64_t lsn) override { return mock_free_slot(*this, lsn); }
    async_status read_data(homestore::multi_blk_id, sisl::sg_list&) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
};

class MockCluster;

// One member's transport: every call goes to the other live members' callee entry points, each reply tagged with its
// member.
class ClusterFetcher : public CraftPeerFetcher {
public:
    ClusterFetcher(MockCluster& cluster, uint32_t self) : cluster_{cluster}, self_{self} {}
    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t, bool) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported)); // single-peer: unused
    }
    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >& lsns, uint32_t) override;
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t > lsns, uint32_t) override;
    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t term, bool is_login, uint32_t) override;

private:
    MockCluster& cluster_;
    uint32_t self_;
};

// One member's end of the group's channel: a call reaches the callee's responder through the peer-plane codec, as over
// the production transport. A member that is down doesn't answer.
class ClusterRpc : public CraftGroupRpc {
public:
    ClusterRpc(MockCluster& cluster, uint32_t self) : cluster_{cluster}, self_{self} {}
    std::vector< craft::peer_id_t > others() const override;
    async_result< std::vector< uint8_t > > call(craft::peer_id_t to, std::string_view verb,
                                                std::vector< uint8_t > request) override;

private:
    MockCluster& cluster_;
    uint32_t self_;
};

class MockCluster {
public:
    struct Member {
        ClusterJournal* journal{nullptr};
        MockCraftRaftProposer proposer;
        std::unique_ptr< CraftPeerFetcher > fetcher;
        std::shared_ptr< CraftReplDev > dev;
        bool up{true};
        struct Entry {
            int64_t raft_idx;
            std::vector< uint8_t > header, key;
        };
        std::vector< Entry > missed; // entries RAFT owes it
    };

    // over_wire: each member's fetcher is the production one, over a ClusterRpc.
    explicit MockCluster(bool over_wire = false) {
        for (uint32_t i = 0; i < k_members; ++i) {
            auto& m = members_[i];
            auto journal = std::make_unique< ClusterJournal >();
            m.journal = journal.get();
            m.dev = CraftReplDev::create(volume_id_t{}, std::move(journal), k_page_size, nullptr);
            m.proposer.self = test_member_id(i);
            m.proposer.members = k_members;
            m.proposer.leader = i == 0;
            m.proposer.leader_hint = test_member_id(0);
            if (over_wire)
                m.fetcher = make_craft_peer_fetcher(std::make_unique< ClusterRpc >(*this, i), volume_id_t{});
            else
                m.fetcher = std::make_unique< ClusterFetcher >(*this, i);
            m.dev->set_raft_proposer(&m.proposer);
            m.dev->set_peer_fetcher(m.fetcher.get());
            // RAFT: each entry takes the next log index, the same on every member. The proposer's own member gets the
            // proposal's ctx and hands back its apply's outcome; every other member commits the entry too, or is owed
            // it while down.
            m.proposer.on_commit = [this, i](sisl::blob const& h, sisl::blob const& k) {
                auto const idx = ++raft_idx_;
                auto const ctx = make_test_proposal_ctx();
                members_[i].dev->raft_listener().on_commit(idx, h, k, {}, ctx);
                members_[i].proposer.commit_outcome = take_test_proposal_outcome(ctx);
                std::vector< uint8_t > header(h.cbytes(), h.cbytes() + h.size());
                std::vector< uint8_t > key(k.cbytes(), k.cbytes() + k.size());
                for (uint32_t j = 0; j < k_members; ++j) {
                    if (j == i) continue;
                    if (members_[j].up)
                        commit_on(j, idx, header, key);
                    else
                        members_[j].missed.push_back({idx, header, key});
                }
            };
        }
    }

    Member& operator[](uint32_t i) { return members_[i]; }
    bool fail_fetches{false};          // a pre-resolution broadcast gets no answer
    bool fail_polls{false};            // a GetRSCommitLSN broadcast fails
    std::optional< uint32_t > garbled; // this member's replies over a ClusterRpc arrive truncated
    CraftReplDev& dev(uint32_t i) { return *members_[i].dev; }

    void down(uint32_t i) { members_[i].up = false; }
    // Back up: RAFT replays what it missed, in log order.
    void up(uint32_t i) {
        auto& m = members_[i];
        m.up = true;
        for (auto const& e : std::exchange(m.missed, {}))
            commit_on(i, e.raft_idx, e.header, e.key);
    }

    // A one-block all-zeros client write at dlsn, to LBA `lba`, in the session at `term`.
    void write(uint32_t i, int64_t dlsn, lba_t lba, uint64_t term = 0) {
        auto r = homeblocks::detail::sync_get(dev(i).write(craft::client_hdr{term, -1, -1}, dlsn,
                                                           /*addr=*/static_cast< uint64_t >(lba) * k_page_size,
                                                           k_page_size, sisl::sg_list{}));
        ASSERT_TRUE(r.has_value()) << "member " << i << " dlsn " << dlsn << ": " << r.error().message();
    }

    // What member i serves for lsns 0..upto: {lsn -> (is_empty, lba)}, omitted slots absent.
    std::map< int64_t, std::pair< bool, lba_t > > served(uint32_t i, int64_t upto) {
        std::vector< int64_t > lsns;
        for (int64_t l = 0; l <= upto; ++l)
            lsns.push_back(l);
        auto r = homeblocks::detail::sync_get(dev(i).fetch_data(std::move(lsns)));
        EXPECT_TRUE(r.has_value()) << "member " << i << ": " << r.error().message();
        std::map< int64_t, std::pair< bool, lba_t > > out;
        if (r)
            for (auto const& s : *r)
                out[s.lsn] = {s.is_empty, s.is_empty ? 0 : s.lba_off_bytes};
        return out;
    }

    // Every member in `live` is at the watermark of the session at `term`, serving the same slots, each one held.
    void expect_converged(std::vector< uint32_t > const& live, int64_t dlsn, uint64_t term) {
        auto const reference = served(live.front(), dlsn);
        for (int64_t l = 0; l <= dlsn; ++l)
            EXPECT_TRUE(reference.contains(l)) << "member " << live.front() << " neither holds nor empties " << l;
        for (auto i : live) {
            SCOPED_TRACE("member " + std::to_string(i));
            EXPECT_EQ(dev(i).commit_lsn(), dlsn);
            EXPECT_EQ(dev(i).last_append_lsn(), dlsn);
            EXPECT_EQ(dev(i).term(), term);
            EXPECT_EQ(served(i, dlsn), reference);
            EXPECT_EQ(dev(i).invariant_violations(), std::vector< std::string >{});
        }
    }

    auto login(uint32_t i, uint64_t client_token) { return homeblocks::detail::sync_get(dev(i).login(client_token)); }
    // A client write that must be admitted, or refused STALE_TERM.
    bool admitted(uint32_t i, int64_t dlsn, uint64_t term) {
        auto r = homeblocks::detail::sync_get(dev(i).write(craft::client_hdr{term, -1, -1}, dlsn,
                                                           static_cast< uint64_t >(dlsn) * k_page_size, k_page_size,
                                                           sisl::sg_list{}));
        return r.has_value();
    }
    // Leadership moves to member i.
    void elect(uint32_t i) {
        for (uint32_t j = 0; j < k_members; ++j) {
            members_[j].proposer.leader = j == i;
            members_[j].proposer.leader_hint = test_member_id(i);
        }
    }

private:
    void commit_on(uint32_t j, int64_t raft_idx, std::vector< uint8_t > const& header,
                   std::vector< uint8_t > const& key) {
        cintrusive< homestore::repl_req_ctx > ctx{};
        members_[j].dev->raft_listener().on_commit(
            raft_idx, sisl::blob{const_cast< uint8_t* >(header.data()), static_cast< uint32_t >(header.size())},
            sisl::blob{const_cast< uint8_t* >(key.data()), static_cast< uint32_t >(key.size())}, {}, ctx);
    }

    std::array< Member, k_members > members_;
    int64_t raft_idx_{0}; // the group's log: the last index committed
};

async_result< std::vector< JournalSlot > > ClusterFetcher::fetch_data(const std::vector< int64_t >& lsns, uint32_t) {
    // One peer's answer, as the real single-peer fetch gives: the first live member's, which may lack a slot another
    // member holds.
    for (uint32_t j = 0; j < k_members; ++j) {
        if (j == self_ || !cluster_[j].up) continue;
        co_return co_await cluster_.dev(j).fetch_data(lsns);
    }
    co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
}

async_result< std::vector< QuorumSlotResponse > > ClusterFetcher::fetch_from_quorum(std::vector< int64_t > lsns,
                                                                                    uint32_t) {
    std::vector< QuorumSlotResponse > out;
    if (cluster_.fail_fetches) co_return out; // nobody answers
    for (uint32_t j = 0; j < k_members; ++j) {
        if (j == self_ || !cluster_[j].up) continue;
        auto r = co_await cluster_.dev(j).fetch_data(lsns);
        if (r) out.push_back(QuorumSlotResponse{.member = test_member_id(j), .slots = std::move(*r)});
    }
    co_return out;
}

async_result< std::vector< QuorumLsnResponse > > ClusterFetcher::poll_quorum_lsns(uint64_t term, bool is_login,
                                                                                  uint32_t) {
    std::vector< QuorumLsnResponse > out;
    if (cluster_.fail_polls) co_return std::unexpected(std::make_error_condition(std::errc::io_error));
    for (uint32_t j = 0; j < k_members; ++j) {
        if (j == self_ || !cluster_[j].up) continue;
        auto r = co_await cluster_.dev(j).get_rs_commit_lsn(term, is_login);
        if (r) out.push_back(QuorumLsnResponse{.member = test_member_id(j), .reply = *r});
    }
    co_return out;
}

std::vector< craft::peer_id_t > ClusterRpc::others() const {
    std::vector< craft::peer_id_t > out;
    for (uint32_t j = 0; j < k_members; ++j)
        if (j != self_) out.push_back(test_member_id(j));
    return out;
}

async_result< std::vector< uint8_t > > ClusterRpc::call(craft::peer_id_t to, std::string_view verb,
                                                        std::vector< uint8_t > request) {
    EXPECT_EQ(verb, craft::peer::k_get_rs_commit_lsn);
    for (uint32_t j = 0; j < k_members; ++j) {
        if (test_member_id(j) != to) continue;
        if (!cluster_[j].up) break;
        auto r = co_await serve_get_rs_commit_lsn(cluster_.dev(j), volume_id_t{}, request);
        if (r && cluster_.garbled == j) r->resize(1);
        co_return r;
    }
    co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
}

class CraftLoginClusterTest : public ::testing::Test {
protected:
    MockCluster cluster_;
};

std::error_condition no_quorum() { return craft::make_error_condition(craft::craft_error::NO_QUORUM); }

// The leader (0) is behind, member 1 has a hole, member 2 has only the head: the watermark is member 1's 5. The leader
// fills 4 and 5 from member 1 before its Sync, and each follower's apply of that Sync fetches what it lacks.
TEST_F(CraftLoginClusterTest, DivergentMembersConvergeOnTheWatermark) {
    for (int64_t l : {0, 1, 2, 3})
        cluster_.write(0, l, /*lba=*/l);
    for (int64_t l : {0, 1, 3, 4, 5})
        cluster_.write(1, l, /*lba=*/l);
    for (int64_t l : {0, 1})
        cluster_.write(2, l, /*lba=*/l);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 1u);
    EXPECT_EQ(r->dLSN, 5);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/5, /*term=*/1);
    for (auto i : {0u, 1u, 2u})
        EXPECT_EQ(cluster_.dev(i).client_token(), 42u);
    auto const slots = cluster_.served(2, 5);
    for (int64_t l = 0; l <= 5; ++l)
        EXPECT_EQ(slots.at(l), std::make_pair(false, static_cast< lba_t >(l) * k_page_size)) << "lsn " << l;
}

// No member holds 2 (its write never landed): a quorum lacks it, so it is Empty on all three. Member 1's 3 is live.
TEST_F(CraftLoginClusterTest, ASlotNoMemberHoldsIsEmptyEverywhere) {
    for (auto i : {0u, 1u, 2u})
        for (int64_t l : {0, 1})
            cluster_.write(i, l, /*lba=*/l);
    cluster_.write(1, 3, /*lba=*/3);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->dLSN, 3);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/1);
    auto const slots = cluster_.served(0, 3);
    EXPECT_TRUE(slots.at(2).first);
    EXPECT_EQ(slots.at(3), std::make_pair(false, static_cast< lba_t >(3) * k_page_size));
}

// Two of three is a quorum: login succeeds without member 2, which catches up when RAFT replays the login's entries.
TEST_F(CraftLoginClusterTest, LoginSucceedsWithOneMemberDown) {
    for (int64_t l : {0, 1, 2, 3})
        cluster_.write(0, l, /*lba=*/l);
    for (int64_t l : {0, 1, 2, 3, 4})
        cluster_.write(1, l, /*lba=*/l);
    for (int64_t l : {0, 1})
        cluster_.write(2, l, /*lba=*/l);
    cluster_.down(2);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->dLSN, 4);
    cluster_.expect_converged({0, 1}, /*dlsn=*/4, /*term=*/1);
    EXPECT_EQ(cluster_.dev(2).term(), 0u);

    cluster_.up(2);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/4, /*term=*/1);
}

// The leader alone is no quorum: the poll fails, and the session stays. The poll fenced the leader itself, so it
// proposes LoginAborted, and nothing else. (This mock commits it at once; a real group commits it once a quorum is
// back, the trade-off resync.md Case 5 accepts.)
TEST_F(CraftLoginClusterTest, LoginFailsNoQuorumWithTwoMembersDown) {
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    cluster_.down(1);
    cluster_.down(2);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), no_quorum());
    ASSERT_EQ(cluster_[0].proposer.proposed.size(), 1u);
    EXPECT_EQ(reinterpret_cast< CraftEntryHeader const* >(cluster_[0].proposer.proposed[0].first.data())->type,
              CraftEntryType::LoginAborted);
    EXPECT_EQ(cluster_.dev(0).term(), 0u);
    EXPECT_TRUE(cluster_.admitted(0, /*dlsn=*/1, /*term=*/0)) << "the leader's own fence lifted";
}

// Member 2 acked 4..6 for the old session but was down for the login, so the watermark (3) doesn't cover them. When
// it comes back and applies the InternalLogin, it drops them: the new session's dLSN 4 is free for the client's next
// write, here as everywhere.
TEST_F(CraftLoginClusterTest, AMemberThatMissedTheLoginDropsItsStaleTail) {
    for (auto i : {0u, 1u})
        for (int64_t l : {0, 1, 2, 3})
            cluster_.write(i, l, /*lba=*/l);
    for (int64_t l : {0, 1, 2, 3, 4, 5, 6})
        cluster_.write(2, l, /*lba=*/l);
    cluster_.down(2);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->dLSN, 3);
    EXPECT_EQ(cluster_.dev(2).last_append_lsn(), 6);

    cluster_.up(2);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/1);
    EXPECT_TRUE(cluster_.served(2, 6).size() == 4u) << "member 2 still serves a slot above the watermark";
    // The new session writes from dLSN + 1 on every member.
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 4, /*lba=*/9, /*term=*/1);
}

// Back to back: the second login replaces the first at T + 1 = 2 and converges again, after the client wrote in the
// first session on two members only.
TEST_F(CraftLoginClusterTest, ASecondLoginConvergesAgain) {
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    ASSERT_EQ(first->dLSN, 0);
    for (auto i : {1u, 2u})
        for (int64_t l : {1, 2})
            cluster_.write(i, l, /*lba=*/l, /*term=*/1);

    auto r = cluster_.login(0, /*client_token=*/43);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 2u);
    EXPECT_EQ(r->dLSN, 2);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/2, /*term=*/2);
}

// A login that gives up after its poll (here: no member answers its pre-resolution fetch) commits LoginAborted: every
// member lifts the fence, and the old session writes again. The next login goes above the aborted term and converges.
TEST_F(CraftLoginClusterTest, AnAbortedLoginLiftsTheFenceEverywhere) {
    for (int64_t l : {0, 1})
        cluster_.write(0, l, /*lba=*/l);
    for (auto i : {1u, 2u})
        for (int64_t l : {0, 1, 2})
            cluster_.write(i, l, /*lba=*/l); // the leader must fetch 2
    cluster_.fail_fetches = true;

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NO_QUORUM));
    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_EQ(cluster_.dev(i).term(), 0u);
        EXPECT_TRUE(cluster_.admitted(i, /*dlsn=*/3, /*term=*/0)) << "the old session is admitted again";
    }

    cluster_.fail_fetches = false;
    auto again = cluster_.login(0, /*client_token=*/43);
    ASSERT_TRUE(again.has_value()) << again.error().message();
    EXPECT_EQ(again->term, 2u) << "above the aborted term 1";
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/2);
}

// The leader fences every member for a login, then "crashes" before committing anything. The old session is refused
// everywhere until the new leader, once elected, finds the fence above the session and commits LoginAborted for it.
TEST_F(CraftLoginClusterTest, ANewLeaderEndsALoginTheOldOneLeftUnfinished) {
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    for (auto i : {0u, 1u, 2u})
        ASSERT_TRUE(
            homeblocks::detail::sync_get(cluster_.dev(i).get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    for (auto i : {0u, 1u, 2u})
        EXPECT_FALSE(cluster_.admitted(i, /*dlsn=*/1, /*term=*/0)) << "member " << i << " is fenced";

    cluster_.elect(1);
    cluster_.dev(1).on_become_leader();

    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_EQ(cluster_.dev(i).term(), 0u);
        EXPECT_TRUE(cluster_.admitted(i, /*dlsn=*/1, /*term=*/0)) << "the fence lifted";
    }
    auto r = cluster_.login(1, /*client_token=*/42);
    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 2u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/1, /*term=*/2);
}

// Two interrupted logins left the members fenced at different terms ({1, 2, 1}). The new leader aborts every one of
// them, not only the highest: an abort lowers only its own term's fence.
TEST_F(CraftLoginClusterTest, ANewLeaderEndsEveryUnfinishedLogin) {
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    for (auto [i, fence] : {std::pair{0u, 1u}, std::pair{1u, 2u}, std::pair{2u, 1u}})
        ASSERT_TRUE(
            homeblocks::detail::sync_get(cluster_.dev(i).get_rs_commit_lsn(fence, /*is_login=*/true)).has_value());

    cluster_.elect(0);
    cluster_.dev(0).on_become_leader();

    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_EQ(cluster_.dev(i).fence_term(), 0u);
        EXPECT_TRUE(cluster_.admitted(i, /*dlsn=*/1, /*term=*/0));
    }
}

// The new leader's cleanup can't poll at first: it stays pending, and HomeBlocks' timer retries it until it succeeds.
TEST_F(CraftLoginClusterTest, ANewLeadersCleanupIsRetriedUntilItSucceeds) {
    for (auto i : {0u, 1u, 2u})
        ASSERT_TRUE(
            homeblocks::detail::sync_get(cluster_.dev(i).get_rs_commit_lsn(/*term=*/1, /*is_login=*/true)).has_value());
    cluster_.elect(1);
    cluster_.fail_polls = true;

    cluster_.dev(1).on_become_leader();
    EXPECT_EQ(cluster_.dev(0).fence_term(), 1u) << "the poll failed: nothing aborted yet";

    cluster_.fail_polls = false;
    cluster_.dev(1).expire_overdue(); // the timer's retry

    for (auto i : {0u, 1u, 2u})
        EXPECT_EQ(cluster_.dev(i).fence_term(), 0u) << "member " << i;
}

// A member that misses the cleanup's poll may be fenced at a term no reply showed: the cleanup stays pending, and once
// the member is back the retry finds and ends that fence too.
TEST_F(CraftLoginClusterTest, ACleanupLooksAgainForAMemberThatDidntReply) {
    for (auto [i, fence] : {std::pair{0u, 1u}, std::pair{1u, 1u}, std::pair{2u, 2u}})
        ASSERT_TRUE(
            homeblocks::detail::sync_get(cluster_.dev(i).get_rs_commit_lsn(fence, /*is_login=*/true)).has_value());
    cluster_.elect(0);
    cluster_.down(2);

    cluster_.dev(0).on_become_leader();
    EXPECT_EQ(cluster_.dev(0).fence_term(), 0u);
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u);

    cluster_.up(2);
    EXPECT_EQ(cluster_.dev(2).fence_term(), 2u) << "the replayed abort was term 1's";
    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(2).fence_term(), 2u) << "backed off: a member didn't reply";
    cluster_.dev(0).end_unfinished_login_backoff();
    cluster_.dev(0).expire_overdue(); // the timer's retry

    EXPECT_EQ(cluster_.dev(2).fence_term(), 0u);
    EXPECT_TRUE(cluster_.admitted(2, /*dlsn=*/0, /*term=*/0));
}

// A follower answers with a redirect to the leader.
TEST_F(CraftLoginClusterTest, LoginOnAFollowerRedirects) {
    auto r = cluster_.login(1, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 0u);
    EXPECT_EQ(r->leader_hint, test_member_id(0));
}

class CraftPeerWireTest : public ::testing::Test {
protected:
    MockCluster cluster_{/*over_wire=*/true};
    CraftPeerFetcher& fetcher(uint32_t i) { return *cluster_[i].fetcher; }
    auto poll(uint32_t i, uint64_t term, bool is_login) {
        return homeblocks::detail::sync_get(fetcher(i).poll_quorum_lsns(term, is_login, /*timeout_ms=*/0));
    }
};

std::vector< craft::peer_id_t > members_of(std::vector< QuorumLsnResponse > const& replies) {
    std::vector< craft::peer_id_t > out;
    for (auto const& r : replies)
        out.push_back(r.member);
    return out;
}

// The leader's login polls every other member over the group's channel and installs the session everywhere.
TEST_F(CraftPeerWireTest, ALeaderLoginPollsEveryMember) {
    for (auto i : {0u, 1u, 2u})
        for (int64_t l : {0, 1, 2, 3})
            cluster_.write(i, l, /*lba=*/l);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 1u);
    EXPECT_EQ(r->dLSN, 3);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/1);
}

TEST_F(CraftPeerWireTest, ALoginSucceedsWithOneMemberDown) {
    for (auto i : {0u, 1u})
        for (int64_t l : {0, 1})
            cluster_.write(i, l, /*lba=*/l);
    cluster_.down(2);

    auto r = cluster_.login(0, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 1u);
    cluster_.expect_converged({0, 1}, /*dlsn=*/1, /*term=*/1);
}

// Each reply carries its member's watermarks and terms, tagged with that member; this member and a member that doesn't
// answer are absent.
TEST_F(CraftPeerWireTest, APollTagsEachReplyWithItsMember) {
    for (int64_t l : {0, 1, 2})
        cluster_.write(1, l, /*lba=*/l);
    cluster_.down(2);

    auto r = poll(0, /*term=*/0, /*is_login=*/false);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(members_of(*r), std::vector< craft::peer_id_t >{test_member_id(1)});
    EXPECT_EQ((*r)[0].reply.lsns.last_append_lsn, 2);
    EXPECT_EQ((*r)[0].reply.lsns.commit_lsn, cluster_.dev(1).commit_lsn());
    EXPECT_EQ((*r)[0].reply.term, 0u);
    EXPECT_EQ((*r)[0].reply.fence_term, 0u);
}

TEST_F(CraftPeerWireTest, ALoginPollFencesEveryResponder) {
    auto r = poll(0, /*term=*/5, /*is_login=*/true);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), 2u);
    for (auto const& reply : *r)
        EXPECT_EQ(reply.reply.fence_term, 5u);
    for (auto i : {1u, 2u}) {
        EXPECT_EQ(cluster_.dev(i).fence_term(), 5u);
        EXPECT_FALSE(cluster_.admitted(i, /*dlsn=*/0, /*term=*/0)) << "member " << i;
    }
}

TEST_F(CraftPeerWireTest, TheWatchdogAndCleanupPollsFenceNothing) {
    ASSERT_TRUE(poll(0, /*term=*/5, /*is_login=*/false).has_value());
    ASSERT_TRUE(
        homeblocks::detail::sync_get(fetcher(0).poll_every_member_lsns(/*term=*/6, /*timeout_ms=*/0)).has_value());

    for (auto i : {1u, 2u}) {
        EXPECT_EQ(cluster_.dev(i).fence_term(), 0u);
        EXPECT_TRUE(cluster_.admitted(i, /*dlsn=*/0, /*term=*/0)) << "member " << i;
    }
}

TEST_F(CraftPeerWireTest, AnUndecodableReplyCountsAsNoAnswer) {
    cluster_.garbled = 1;

    auto r = poll(0, /*term=*/0, /*is_login=*/false);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(members_of(*r), std::vector< craft::peer_id_t >{test_member_id(2)});
}

TEST_F(CraftPeerWireTest, AResponderRefusesAnotherPartitionsPoll) {
    auto const request = craft::peer::encode_get_rs_commit_lsn_req(
        craft::peer_ctx{.partition_id = test_member_id(7), .session_term = 5}, /*is_login=*/true);

    auto r = homeblocks::detail::sync_get(serve_get_rs_commit_lsn(cluster_.dev(1), volume_id_t{}, request));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u);
}

TEST_F(CraftPeerWireTest, AResponderRefusesAnUndecodableRequest) {
    std::vector< uint8_t > const request{1, 2, 3};

    auto r = homeblocks::detail::sync_get(serve_get_rs_commit_lsn(cluster_.dev(1), volume_id_t{}, request));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::bad_message));
}

TEST_F(CraftPeerWireTest, TheSlotFetchesAreNotSupported) {
    auto const error_of = [](auto task) {
        auto const r = homeblocks::detail::sync_get(std::move(task));
        return r ? std::error_condition{} : r.error();
    };
    auto const not_supported = std::make_error_condition(std::errc::not_supported);
    auto& f = fetcher(0);

    EXPECT_EQ(error_of(f.get_rs_commit_lsn(0, false)), not_supported);
    EXPECT_EQ(error_of(f.fetch_data({0}, 0)), not_supported);
    EXPECT_EQ(error_of(f.fetch_from_quorum({0}, 0)), not_supported);
    EXPECT_EQ(error_of(f.fetch_range({{0, 0}}, 0, 0)), not_supported);
}

} // namespace
} // namespace homeblocks

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, logging);
    // This light suite never starts iomgr, so the watchdog's real recurring timer must stay disabled -- same
    // reasoning as every other light CRAFT test binary.
    HB_SETTINGS_FACTORY().load_json("{\"craft_watchdog_timeout_ms\": 0}");
    return RUN_ALL_TESTS();
}
