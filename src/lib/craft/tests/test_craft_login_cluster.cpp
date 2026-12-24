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
#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <thread>
#include <utility>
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
// A fetch reply's payload, copied flat, as the group RPC delivers it.
std::vector< uint8_t > flat(PeerFetchReply const& reply) {
    std::vector< uint8_t > out;
    for (auto const& b : reply.blobs())
        out.insert(out.end(), b.cbytes(), b.cbytes() + b.size());
    return out;
}

class ClusterRpc : public CraftGroupRpc {
public:
    ClusterRpc(MockCluster& cluster, uint32_t self) : cluster_{cluster}, self_{self} {}
    std::vector< craft::peer_id_t > others() const override;
    craft::peer_id_t leader() const override;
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
                m.fetcher = make_craft_peer_fetcher(
                    std::make_unique< ClusterRpc >(*this, i), volume_id_t{}, k_page_size,
                    [this, i](bool leader_op) { return members_[i].dev->peer_request_raft_term(leader_op); });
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
    bool fail_fetches{false};          // a slot fetch gets no answer
    bool fail_catch_up{false};         // a member's catch-up fetch gets no answer (over a ClusterRpc: any slot fetch)
    bool fail_polls{false};            // a GetRSCommitLSN broadcast fails (over a ClusterRpc: nobody answers)
    std::optional< uint32_t > garbled; // this member's replies over a ClusterRpc arrive truncated
    // This member's fetch replies over a ClusterRpc report its journal reclaimed below the given dLSN.
    std::optional< std::pair< uint32_t, int64_t > > reclaims;
    // Rewrites a member's fetch reply over a ClusterRpc before it is sent: a responder breaking the wire contract.
    std::function< void(uint32_t, craft::fetch_result&) > rewrite;
    // Each fetch reply over a ClusterRpc arrives this late.
    std::chrono::milliseconds answer_after{0};
    // Runs once, as the next GetRSCommitLSN broadcast goes out: something that lands while a member's poll is out.
    std::function< void() > before_poll;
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
    // The catch-up's fetch (the default fetch_range() delegates here).
    if (cluster_.fail_catch_up) co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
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
    if (auto const hook = std::exchange(cluster_.before_poll, nullptr)) hook();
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

craft::peer_id_t ClusterRpc::leader() const {
    for (uint32_t j = 0; j < k_members; ++j)
        if (j != self_ && cluster_[j].proposer.leader) return test_member_id(j);
    return {};
}

async_result< std::vector< uint8_t > > ClusterRpc::call(craft::peer_id_t to, std::string_view verb,
                                                        std::vector< uint8_t > request) {
    auto const unreachable = std::make_error_condition(std::errc::host_unreachable);
    for (uint32_t j = 0; j < k_members; ++j) {
        if (test_member_id(j) != to) continue;
        if (!cluster_[j].up) break;
        result< std::vector< uint8_t > > r = std::unexpected(unreachable);
        if (verb == craft::peer::k_get_rs_commit_lsn) {
            if (cluster_.fail_polls) co_return std::unexpected(unreachable);
            if (auto const hook = std::exchange(cluster_.before_poll, nullptr)) hook();
            r = co_await serve_get_rs_commit_lsn(cluster_.dev(j), volume_id_t{}, request);
        } else if (verb == craft::peer::k_fetch_data) {
            if (cluster_.fail_fetches || cluster_.fail_catch_up) co_return std::unexpected(unreachable);
            // Served on a thread of its own, as a worker serves it in production: a responder's slots are read one
            // at a time, each completing inline, and with every call nested on this stack a multi-page fetch from
            // several members would grow it without bound (and overflow under ASAN).
            result< std::shared_ptr< PeerFetchReply > > reply = std::unexpected(unreachable);
            std::thread{[&] {
                reply = homeblocks::detail::sync_get(serve_fetch_data(cluster_.dev(j), volume_id_t{}, request));
            }}.join();
            if (reply && cluster_.reclaims && cluster_.reclaims->first == j) {
                (*reply)->result.reclaimed_below = cluster_.reclaims->second;
                (*reply)->encoded = craft::peer::encode_fetch_data_rsp((*reply)->result);
            }
            if (reply && cluster_.rewrite) {
                cluster_.rewrite(j, (*reply)->result);
                (*reply)->encoded = craft::peer::encode_fetch_data_rsp((*reply)->result);
            }
            if (cluster_.answer_after.count() > 0) std::this_thread::sleep_for(cluster_.answer_after);
            if (reply)
                r = flat(**reply);
            else
                r = std::unexpected(reply.error());
        } else {
            ADD_FAILURE() << "unknown verb " << verb;
        }
        if (r && cluster_.garbled == j) r->resize(1);
        co_return r;
    }
    co_return std::unexpected(unreachable);
}

// Each test runs over the in-process fetcher and over the production fetcher on a ClusterRpc (the peer-plane codec).
class CraftLoginClusterTest : public ::testing::TestWithParam< bool > {
protected:
    MockCluster cluster_{GetParam()};
};

INSTANTIATE_TEST_SUITE_P(Transports, CraftLoginClusterTest, ::testing::Values(false, true), [](auto const& info) {
    return info.param ? std::string{"OverTheWire"} : std::string{"InProcess"};
});

std::error_condition no_quorum() { return craft::make_error_condition(craft::craft_error::NO_QUORUM); }

// The leader (0) is behind, member 1 has a hole, member 2 has only the head: the watermark is member 1's 5. The leader
// fills 4 and 5 from member 1 before its Sync, and each follower's apply of that Sync fetches what it lacks.
TEST_P(CraftLoginClusterTest, DivergentMembersConvergeOnTheWatermark) {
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
TEST_P(CraftLoginClusterTest, ASlotNoMemberHoldsIsEmptyEverywhere) {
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
TEST_P(CraftLoginClusterTest, LoginSucceedsWithOneMemberDown) {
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
TEST_P(CraftLoginClusterTest, LoginFailsNoQuorumWithTwoMembersDown) {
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
TEST_P(CraftLoginClusterTest, AMemberThatMissedTheLoginDropsItsStaleTail) {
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
TEST_P(CraftLoginClusterTest, ASecondLoginConvergesAgain) {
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
TEST_P(CraftLoginClusterTest, AnAbortedLoginLiftsTheFenceEverywhere) {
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
TEST_P(CraftLoginClusterTest, ANewLeaderEndsALoginTheOldOneLeftUnfinished) {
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
TEST_P(CraftLoginClusterTest, ANewLeaderEndsEveryUnfinishedLogin) {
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
TEST_P(CraftLoginClusterTest, ANewLeadersCleanupIsRetriedUntilItSucceeds) {
    // A failed poll is the in-process fetcher's: over the wire, a poll nobody answers is a poll with no replies, as for
    // members that are down (ACleanupLooksAgainForAMemberThatDidntReply).
    if (GetParam()) GTEST_SKIP() << "a poll over the wire doesn't fail as a whole";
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
TEST_P(CraftLoginClusterTest, ACleanupLooksAgainForAMemberThatDidntReply) {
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
TEST_P(CraftLoginClusterTest, LoginOnAFollowerRedirects) {
    auto r = cluster_.login(1, /*client_token=*/42);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->term, 0u);
    EXPECT_EQ(r->leader_hint, test_member_id(0));
}

// ─── detached operation (docs/craft/api.md, "Detached operation"; resync.md 4.10, Case 9) ───

// craft_lease_timeout_ms for one test.
class LeaseFor {
public:
    explicit LeaseFor(uint64_t ms) : old_{HB_DYNAMIC_CONFIG(craft_lease_timeout_ms)} {
        HB_SETTINGS_FACTORY().modifiable_settings([ms](auto& s) { s.craft_lease_timeout_ms = ms; });
    }
    ~LeaseFor() {
        HB_SETTINGS_FACTORY().modifiable_settings([old = old_](auto& s) { s.craft_lease_timeout_ms = old; });
    }

private:
    uint64_t const old_;
};

constexpr std::chrono::minutes k_lease{1};
constexpr uint64_t k_lease_ms = std::chrono::milliseconds{k_lease}.count();
constexpr std::chrono::nanoseconds k_past_lease = k_lease + std::chrono::seconds{1};

// The types of the entries member i proposed.
std::vector< CraftEntryType > proposed_types(MockCluster& cluster, uint32_t i) {
    std::vector< CraftEntryType > out;
    for (auto const& entry : cluster[i].proposer.proposed)
        out.push_back(reinterpret_cast< CraftEntryHeader const* >(entry.first.data())->type);
    return out;
}

// One timer tick on member i, once the client has been quiet for a lease everywhere: the lease, and what every member
// would tell the leader's poll, aged past its end first.
void tick_past_lease(MockCluster& cluster, uint32_t i) {
    for (uint32_t j = 0; j < k_members; ++j)
        cluster.dev(j).age_lease(k_past_lease);
    cluster.dev(i).expire_overdue();
}

// A client logs in at term 1, writes 2 and 3 on members 0 and 1, then goes quiet. A lease later the leader logs the
// session out and stands in: a login with no client at term 2, which converges every member to 3, member 2 included.
// The old session is refused, and the client's next login goes above the stand-in.
TEST_P(CraftLoginClusterTest, AQuietClientIsLoggedOutAndStoodIn) {
    LeaseFor const lease{k_lease_ms};
    for (auto i : {0u, 1u, 2u})
        for (int64_t l : {0, 1})
            cluster_.write(i, l, /*lba=*/l);
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    ASSERT_EQ(first->term, 1u);
    for (auto i : {0u, 1u})
        for (int64_t l : {2, 3})
            cluster_.write(i, l, /*lba=*/l, /*term=*/1);

    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(0).term(), 1u) << "the client wrote just now";
    EXPECT_FALSE(cluster_.dev(0).logged_out());

    tick_past_lease(cluster_, 0);

    EXPECT_FALSE(cluster_.dev(0).detached_running());
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/2);
    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_EQ(cluster_.dev(i).client_token(), CraftReplDev::k_stand_in_token);
        EXPECT_FALSE(cluster_.dev(i).logged_out());
        EXPECT_FALSE(cluster_.admitted(i, /*dlsn=*/4, /*term=*/1)) << "the old session is refused";
    }
    auto const types = proposed_types(cluster_, 0);
    ASSERT_GE(types.size(), 3u);
    EXPECT_EQ(types[types.size() - 3], CraftEntryType::InternalLogout);
    EXPECT_EQ(types.back(), CraftEntryType::InternalLogin);

    auto again = cluster_.login(0, /*client_token=*/43);
    ASSERT_TRUE(again.has_value()) << again.error().message();
    EXPECT_EQ(again->term, 3u) << "above the stand-in's";
    EXPECT_EQ(again->dLSN, 3);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/3, /*term=*/3);
    EXPECT_EQ(cluster_.dev(0).client_token(), 43u);
}

// A keep_alive or a read from the client starts the lease again, so a client that only reads, or idles with
// keep_alives, keeps its session.
TEST_P(CraftLoginClusterTest, AClientThatTalksKeepsItsSession) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    auto const proposals = cluster_[0].proposer.proposed.size();

    cluster_.dev(0).age_lease(k_lease - std::chrono::seconds{1});
    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(0).keep_alive(craft::client_hdr{1, -1, -1})).has_value());
    cluster_.dev(0).age_lease(k_lease - std::chrono::seconds{1});
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "a keep_alive is the client";

    std::vector< uint8_t > buf(k_page_size);
    sisl::sg_list dest;
    dest.size = buf.size();
    dest.iovs.push_back(iovec{buf.data(), buf.size()});
    auto const read = homeblocks::detail::sync_get(
        cluster_.dev(0).read(craft::client_hdr{1, -1, -1}, /*read_lsn=*/0, /*addr=*/0, k_page_size, std::move(dest)));
    // The members have no index, so the read itself is not_supported, after the session checks it passed.
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), std::make_error_condition(std::errc::not_supported));
    cluster_.dev(0).age_lease(k_lease - std::chrono::seconds{1});
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "a read is the client";
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), proposals);

    cluster_.dev(0).age_lease(std::chrono::seconds{2});
    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u) << "a lease since the read";
    EXPECT_EQ(cluster_.dev(0).term(), 2u);
}

// A lease of 0 turns it off, and it's the leader's: neither a lease of 0 nor a follower ends a quiet session.
TEST_P(CraftLoginClusterTest, OnlyALeaderWithALeaseEndsAQuietSession) {
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    {
        LeaseFor const off{0};
        for (auto i : {0u, 1u, 2u})
            tick_past_lease(cluster_, i);
        EXPECT_FALSE(cluster_.dev(0).logged_out()) << "no lease";
    }

    LeaseFor const lease{k_lease_ms};
    for (auto i : {1u, 2u})
        tick_past_lease(cluster_, i);
    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_FALSE(cluster_.dev(i).logged_out());
        EXPECT_EQ(cluster_.dev(i).term(), 1u);
    }
    for (auto i : {1u, 2u})
        EXPECT_TRUE(cluster_[i].proposer.proposed.empty()) << "member " << i;
}

// A new leader gives the client a whole lease, whatever it heard of the client while it followed.
TEST_P(CraftLoginClusterTest, ANewLeaderGivesTheClientAWholeLease) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    cluster_.dev(1).age_lease(k_past_lease);

    cluster_.elect(1);
    cluster_.dev(1).on_become_leader();
    cluster_.dev(1).expire_overdue();
    EXPECT_FALSE(cluster_.dev(1).logged_out());

    tick_past_lease(cluster_, 1);
    EXPECT_EQ(cluster_.dev(1).logged_out_term(), 1u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/2);
    EXPECT_EQ(cluster_.dev(1).client_token(), CraftReplDev::k_stand_in_token);
}

// A client that logged out (to move, say) gets a lease to log in again before the leader stands in; once it has passed
// the leader stands in, and a client's login then replaces the stand-in's session as any other.
TEST_P(CraftLoginClusterTest, ALoggedOutSessionIsStoodInForALeaseLater) {
    LeaseFor const lease{k_lease_ms};
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    cluster_.write(1, 1, /*lba=*/1, /*term=*/1);
    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(0).logout(craft::client_hdr{1, -1, -1})).has_value());

    cluster_.dev(0).age_lease(k_lease - std::chrono::seconds{1});
    cluster_.dev(0).expire_overdue();
    EXPECT_TRUE(cluster_.dev(0).logged_out()) << "the client logged out less than a lease ago";
    EXPECT_EQ(cluster_.dev(0).term(), 1u);

    cluster_.dev(0).age_lease(std::chrono::seconds{2});
    cluster_.dev(0).expire_overdue();
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/1, /*term=*/2);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);

    auto again = cluster_.login(0, /*client_token=*/43);
    ASSERT_TRUE(again.has_value()) << again.error().message();
    EXPECT_EQ(again->term, 3u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/1, /*term=*/3);
    EXPECT_EQ(cluster_.dev(0).client_token(), 43u);
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "the client just logged in: a whole lease";
    EXPECT_EQ(cluster_.dev(0).term(), 3u);
}

// Member 2 misses the client's last writes, and its catch-up from the stand-in's Sync gives up (no member answers its
// fetches). With no client to send another Sync, the stand-in proposes its watermark again, a lease apart, while a
// member is behind it: member 2's catch-up runs again and converges. Once every member holds it, nothing is proposed.
TEST_P(CraftLoginClusterTest, TheStandInHealsAMemberWhoseCatchUpGaveUp) {
    LeaseFor const lease{k_lease_ms};
    for (auto i : {0u, 1u, 2u})
        cluster_.write(i, 0, /*lba=*/0);
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    for (auto i : {0u, 1u})
        for (int64_t l : {1, 2})
            cluster_.write(i, l, /*lba=*/l, /*term=*/1);

    cluster_.fail_catch_up = true;
    tick_past_lease(cluster_, 0);
    ASSERT_EQ(cluster_.dev(0).term(), 2u);
    EXPECT_EQ(cluster_.dev(2).term(), 2u);
    EXPECT_EQ(cluster_.dev(2).commit_lsn(), 0) << "its catch-up got nothing";
    for (int pass = 0; pass < 2 * CraftReplDev::k_catch_up_max_failed_passes && cluster_.dev(2).catch_up_retry_at();
         ++pass) {
        cluster_.dev(2).end_catch_up_backoff();
        cluster_.dev(2).expire_overdue();
    }
    ASSERT_FALSE(cluster_.dev(2).catch_up_retry_at().has_value()) << "gave up";
    ASSERT_FALSE(cluster_.dev(2).catch_up_running());
    cluster_.fail_catch_up = false;

    auto const before = cluster_[0].proposer.proposed.size();
    cluster_.dev(0).expire_overdue(); // the heal
    ASSERT_EQ(cluster_[0].proposer.proposed.size(), before + 1);
    auto const sync = decode(cluster_[0].proposer.proposed.back());
    EXPECT_EQ(sync.type, CraftEntryType::SyncRSCommitLSN);
    EXPECT_EQ(sync.rs_commit_lsn, 2);
    EXPECT_EQ(sync.client_token, CraftReplDev::k_stand_in_token);
    EXPECT_EQ(sync.term, 2u);
    EXPECT_EQ(sync.login_term, 0u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/2, /*term=*/2);

    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), before + 1) << "a heal runs once a lease";
    tick_past_lease(cluster_, 0);
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), before + 1) << "every member holds the watermark";
}

// A stand-in that fails (no member answers its poll) is tried again a lease later, not on the next tick.
TEST_P(CraftLoginClusterTest, AFailedStandInIsTriedAgainALeaseLater) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    // Logged out by its client, so the next step is the stand-in, whose login polls the members.
    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(0).logout(craft::client_hdr{1, -1, -1})).has_value());
    cluster_.fail_polls = true;

    tick_past_lease(cluster_, 0);
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u);
    EXPECT_EQ(cluster_.dev(0).term(), 1u) << "the stand-in's login got no answer";

    cluster_.fail_polls = false;
    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(0).term(), 1u) << "backed off";
    tick_past_lease(cluster_, 0);
    // Term 3: the failed attempt fenced this member at 2 before its poll failed, and aborted it.
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/3);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);
}

// The client is cut off from the leader alone: nothing reaches the leader for a lease, but it still writes to members 1
// and 2. They tell the leader's poll they heard from it, so the session stays, and the leader asks again only once
// their word is a lease old. A keep_alive that reaches one member keeps it too. Once the client has been quiet
// everywhere for a lease, the leader logs it out and stands in.
TEST_P(CraftLoginClusterTest, AClientThatStillReachesAMemberKeepsItsSession) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    auto const proposals = cluster_[0].proposer.proposed.size();

    cluster_.dev(0).age_lease(k_past_lease);
    for (auto i : {1u, 2u})
        cluster_.write(i, 0, /*lba=*/0, /*term=*/1);
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "members 1 and 2 heard from the client";
    EXPECT_EQ(cluster_.dev(0).term(), 1u);
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), proposals);

    // Not asked again on the next tick, though the members' word has aged out meanwhile: only a lease after it.
    for (auto i : {1u, 2u})
        cluster_.dev(i).age_lease(k_past_lease);
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "not asked again yet";

    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(1).keep_alive(craft::client_hdr{1, -1, -1})).has_value());
    cluster_.dev(0).age_lease(k_past_lease);
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "member 1 took a keep_alive";
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), proposals);

    tick_past_lease(cluster_, 0);
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/0, /*term=*/2);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);
}

// A member reports at most 4294967295 ms (about 49.7 days) of the client's quiet: the wire saturates there. So a lease
// set longer counts as that, or members that last heard from the client 61 days ago would keep vouching for it forever.
TEST_P(CraftLoginClusterTest, ALeaseLongerThanAMemberCanReportStillEnds) {
    LeaseFor const lease{60ull * 24 * 3600 * 1000}; // 60 days
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    for (auto i : {1u, 2u})
        ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(i).keep_alive(craft::client_hdr{1, -1, -1})).has_value());

    for (uint32_t i = 0; i < k_members; ++i)
        cluster_.dev(i).age_lease(std::chrono::days{61});
    cluster_.dev(0).expire_overdue();

    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/2);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);
}

// The leader asks the members before it logs a quiet session out. When none answers, nothing says the client doesn't
// still reach one: the session stays, and the leader asks again a lease later. One member that answers is enough.
TEST_P(CraftLoginClusterTest, ALogoutNoMemberCanConfirmIsTriedAgainALeaseLater) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    auto const proposals = cluster_[0].proposer.proposed.size();
    cluster_.fail_polls = true;

    tick_past_lease(cluster_, 0);
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "no member answered";
    EXPECT_EQ(cluster_[0].proposer.proposed.size(), proposals);

    cluster_.fail_polls = false;
    cluster_.down(2);
    cluster_.dev(0).expire_overdue();
    EXPECT_FALSE(cluster_.dev(0).logged_out()) << "backed off";
    tick_past_lease(cluster_, 0);
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u) << "member 1 answered, and hasn't heard from the client either";
    cluster_.expect_converged({0, 1}, /*dlsn=*/-1, /*term=*/2);

    cluster_.up(2);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/2);
    EXPECT_EQ(cluster_.dev(2).client_token(), CraftReplDev::k_stand_in_token);
}

// The client logs out while the leader's lease is asking the members about it. The leader's own logout then finds the
// session logged out and proposes nothing, and doesn't stand in at once: the client's logout started the lease again,
// so the stand-in comes a lease after it, as after any logout.
TEST_P(CraftLoginClusterTest, AClientsLogoutDuringTheLeasesPollIsStoodInForALeaseLater) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    cluster_.before_poll = [this] {
        ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(0).logout(craft::client_hdr{1, -1, -1})).has_value());
    };

    tick_past_lease(cluster_, 0);

    EXPECT_FALSE(cluster_.before_poll) << "the lease asked the members";
    EXPECT_EQ(cluster_.dev(0).logged_out_term(), 1u);
    EXPECT_EQ(cluster_.dev(0).term(), 1u) << "no stand-in yet: the client logged out just now";
    auto const types = proposed_types(cluster_, 0);
    EXPECT_EQ(std::ranges::count(types, CraftEntryType::InternalLogout), 1) << "the client's own logout only";

    cluster_.dev(0).age_lease(k_lease - std::chrono::seconds{1});
    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(0).term(), 1u) << "less than a lease since the client's logout";
    cluster_.dev(0).age_lease(std::chrono::seconds{2});
    cluster_.dev(0).expire_overdue();
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/2);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);
}

// The stand-in is chosen for session 1, which its client logged out of, and waits for the watermark lock. Meanwhile
// leadership moves to member 1, where the client logs in (session 2) and out again, and comes back. The stand-in
// leaves session 2 alone: its client gets a lease to log in again, as after any logout, before the leader stands in.
TEST_P(CraftLoginClusterTest, AStandInLeavesAloneASessionThatReplacedTheOneItWasChosenFor) {
    LeaseFor const lease{k_lease_ms};
    auto first = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(first.has_value()) << first.error().message();
    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(0).logout(craft::client_hdr{1, -1, -1})).has_value());
    auto held = homeblocks::detail::sync_get(cluster_.dev(0).watermark_mutex().lock());

    tick_past_lease(cluster_, 0);
    ASSERT_TRUE(cluster_.dev(0).detached_running()) << "the stand-in waits for the lock";

    cluster_.elect(1);
    cluster_.dev(1).on_become_leader();
    auto second = cluster_.login(1, /*client_token=*/43);
    ASSERT_TRUE(second.has_value()) << second.error().message();
    ASSERT_EQ(second->term, 2u);
    ASSERT_TRUE(homeblocks::detail::sync_get(cluster_.dev(1).logout(craft::client_hdr{2, -1, -1})).has_value());
    cluster_.elect(0);
    cluster_.dev(0).on_become_leader();
    held.reset(); // the stand-in goes on, on this thread

    EXPECT_FALSE(cluster_.dev(0).detached_running());
    for (auto i : {0u, 1u, 2u}) {
        SCOPED_TRACE("member " + std::to_string(i));
        EXPECT_EQ(cluster_.dev(i).term(), 2u) << "not stood in for";
        EXPECT_EQ(cluster_.dev(i).logged_out_term(), 2u);
    }
    cluster_.dev(0).expire_overdue();
    EXPECT_EQ(cluster_.dev(0).term(), 2u) << "less than a lease since the logout and the election";

    tick_past_lease(cluster_, 0);
    cluster_.expect_converged({0, 1, 2}, /*dlsn=*/-1, /*term=*/3);
    EXPECT_EQ(cluster_.dev(0).client_token(), CraftReplDev::k_stand_in_token);
    EXPECT_FALSE(cluster_.dev(0).logged_out());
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

// Each reply says how long since its member last took an op from a client (-1: none since it started), which a leader's
// lease asks before it logs a session out.
TEST_F(CraftPeerWireTest, APollReplySaysWhenItsMemberLastHeardFromTheClient) {
    cluster_.write(1, 0, /*lba=*/0);
    cluster_.dev(1).age_lease(std::chrono::seconds{90});

    auto r = poll(0, /*term=*/0, /*is_login=*/false);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), 2u);
    for (auto const& p : *r) {
        if (p.member == test_member_id(1)) {
            EXPECT_GE(p.reply.client_quiet_ms, 90'000);
            EXPECT_LT(p.reply.client_quiet_ms, 120'000);
        } else {
            EXPECT_EQ(p.member, test_member_id(2));
            EXPECT_EQ(p.reply.client_quiet_ms, -1) << "member 2 never heard from a client";
        }
    }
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

// The leader's polls carry the RAFT term of the entries it has committed; a follower's term is 0, as its requests
// aren't evidence for anything. A leader deposed mid-operation keeps its term until it commits a later one: a poll it
// started as leader, sent with 0, would pass every responder's fence.
TEST_F(CraftPeerWireTest, OnlyALeaderReadyForTrafficSendsItsRaftTerm) {
    for (auto i : {0u, 1u})
        cluster_.dev(i).note_raft_term(3);
    cluster_[0].proposer.ready = false;
    EXPECT_EQ(cluster_.dev(0).leader_raft_term(), 0u) << "not ready for traffic, and never led";
    cluster_[0].proposer.ready = true;
    EXPECT_EQ(cluster_.dev(0).leader_raft_term(), 3u);
    EXPECT_EQ(cluster_.dev(1).leader_raft_term(), 0u) << "a follower";

    // Deposed: a leader-only request it may still send carries the term it led at, a later term committed here or not;
    // anything else carries 0.
    cluster_.elect(1);
    EXPECT_EQ(cluster_.dev(0).peer_request_raft_term(/*leader_op=*/true), 3u);
    EXPECT_EQ(cluster_.dev(0).leader_raft_term(), 0u) << "catch-up isn't evidence";
    cluster_.dev(0).note_raft_term(4);
    EXPECT_EQ(cluster_.dev(0).peer_request_raft_term(/*leader_op=*/true), 3u) << "a term-4 entry committed here";
    EXPECT_EQ(cluster_.dev(2).peer_request_raft_term(/*leader_op=*/true), 0u) << "never led";
}

// A leader deposed while its login is in flight (persisting its fence, before its first poll is built), after a
// later-term entry committed on it too: the poll still carries the term it led at, recorded by the login's leadership
// check, so members at the successor's term refuse it and aren't fenced by it.
TEST_F(CraftPeerWireTest, ALoginPollFromALeaderDeposedMidLoginFencesNoNewerMember) {
    for (auto i : {0u, 1u, 2u})
        cluster_.dev(i).note_raft_term(3);
    ASSERT_TRUE(cluster_.dev(0).leading_here()); // the login's leadership check, before it first suspends
    cluster_.elect(1);
    for (auto i : {0u, 1u, 2u})
        cluster_.dev(i).note_raft_term(4); // the successor's first commit, on this member too

    auto r = poll(0, /*term=*/5, /*is_login=*/true);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(r->empty()) << "every member at term 4 refused it";
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u);
    EXPECT_EQ(cluster_.dev(2).fence_term(), 0u);
}

// A member that committed an entry of a later RAFT term than the polling leader's refuses its poll, so the leader that
// was deposed gathers nothing from it, and that member isn't fenced by it. The others answer.
TEST_F(CraftPeerWireTest, AMemberAtALaterRaftTermRefusesADeposedLeadersPoll) {
    cluster_.dev(0).note_raft_term(3);
    cluster_.dev(1).note_raft_term(4);
    cluster_.dev(2).note_raft_term(3);

    auto r = poll(0, /*term=*/5, /*is_login=*/true);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(members_of(*r), std::vector< craft::peer_id_t >{test_member_id(2)});
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u) << "refused before it fences";
    EXPECT_EQ(cluster_.dev(2).fence_term(), 5u);
}

// The device checks the requester's RAFT term again under the lock it raises the login fence under: a term recorded
// after the responder's first check still keeps a deposed leader's login poll from fencing anything.
TEST_F(CraftPeerWireTest, ALoginPollFromADeposedLeaderFencesNothing) {
    cluster_.dev(1).note_raft_term(4);

    auto r = homeblocks::detail::sync_get(
        cluster_.dev(1).get_rs_commit_lsn(/*term=*/5, /*is_login=*/true, /*requester_raft_term=*/3));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u);
    EXPECT_TRUE(homeblocks::detail::sync_get(cluster_.dev(1).get_rs_commit_lsn(5, true, /*requester_raft_term=*/4))
                    .has_value());
    EXPECT_EQ(cluster_.dev(1).fence_term(), 5u);
}

// A leader that steps down, and commits its successor's first entry, between reading its term and checking its
// leadership sends the term it led at, not the successor's: members at the successor's term refuse its poll.
TEST_F(CraftPeerWireTest, ALeaderDeposedDuringItsTermCheckSendsTheTermItLedAt) {
    for (auto i : {0u, 1u, 2u})
        cluster_.dev(i).note_raft_term(3);
    bool stepped_down = false;
    cluster_[0].proposer.on_ready_check = [this, &stepped_down] {
        if (std::exchange(stepped_down, true)) return; // once: the first check, of the poll's term
        cluster_.elect(1);
        for (auto i : {0u, 1u, 2u})
            cluster_.dev(i).note_raft_term(4);
    };

    auto r = poll(0, /*term=*/5, /*is_login=*/true);

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(r->empty()) << "every member at term 4 refused it";
    EXPECT_EQ(cluster_.dev(1).fence_term(), 0u);
    EXPECT_EQ(cluster_.dev(2).fence_term(), 0u);
    cluster_[0].proposer.on_ready_check = nullptr;
}

TEST_F(CraftPeerWireTest, AResponderRefusesAPollFromALowerRaftTermAndAnswersOneWithout) {
    cluster_.dev(1).note_raft_term(4);
    auto const request = [](uint64_t raft_term) {
        return craft::peer::encode_get_rs_commit_lsn_req(
            craft::peer_ctx{.partition_id = volume_id_t{}, .leader_raft_term = raft_term, .session_term = 0},
            /*is_login=*/false);
    };

    auto refused = homeblocks::detail::sync_get(serve_get_rs_commit_lsn(cluster_.dev(1), volume_id_t{}, request(3)));
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    for (uint64_t t : {0u, 4u, 5u})
        EXPECT_TRUE(homeblocks::detail::sync_get(serve_get_rs_commit_lsn(cluster_.dev(1), volume_id_t{}, request(t)))
                        .has_value())
            << "raft term " << t;
}

// A fetch from a deposed leader is refused as its poll is: what it gathers mustn't count.
TEST_F(CraftPeerWireTest, AMemberAtALaterRaftTermRefusesADeposedLeadersFetch) {
    cluster_.write(1, 0, /*lba=*/0);
    cluster_.dev(1).note_raft_term(4);
    auto const request = [](uint64_t raft_term) {
        return craft::peer::encode_fetch_data_req(craft::peer_ctx{.leader_raft_term = raft_term}, {{0, 0}}, 0);
    };

    auto refused = homeblocks::detail::sync_get(serve_fetch_data(cluster_.dev(1), volume_id_t{}, request(3)));
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), craft::make_error_condition(craft::craft_error::STALE_TERM));
    for (uint64_t t : {0u, 4u, 5u})
        EXPECT_TRUE(
            homeblocks::detail::sync_get(serve_fetch_data(cluster_.dev(1), volume_id_t{}, request(t))).has_value())
            << "raft term " << t;
}

// Slots one reply can't carry (more than k_peer_fetch_max_slots) come in several replies; fetch_range returns one at a
// time and its `next` says where the next one starts.
TEST_F(CraftPeerWireTest, ARangeFetchEndsEachReplyWithItsContinuation) {
    int64_t const n = static_cast< int64_t >(k_peer_fetch_max_slots) + 100;
    for (int64_t l = 0; l < n; ++l)
        cluster_.write(1, l, /*lba=*/l);

    auto first = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, n - 1}}, 0, 0));
    ASSERT_TRUE(first.has_value()) << first.error().message();
    ASSERT_EQ(first->slots.size(), k_peer_fetch_max_slots);
    EXPECT_EQ(first->next, static_cast< int64_t >(k_peer_fetch_max_slots));
    for (size_t i = 0; i < first->slots.size(); ++i) {
        auto const& slot = first->slots[i];
        EXPECT_EQ(slot.lsn, static_cast< int64_t >(i));
        EXPECT_TRUE(slot.all_zeros);
        EXPECT_EQ(slot.lba_off_bytes, i * k_page_size) << "lsn " << i;
        EXPECT_EQ(slot.len_bytes, k_page_size);
    }

    auto rest = homeblocks::detail::sync_get(fetcher(0).fetch_range({{first->next, n - 1}}, 0, 0));
    ASSERT_TRUE(rest.has_value()) << rest.error().message();
    EXPECT_EQ(rest->slots.size(), size_t{100});
    EXPECT_EQ(rest->next, -1);
    EXPECT_EQ(rest->slots.back().lsn, n - 1);
}

// A request with more ranges than one message carries is sent in part; the reply continues at the first range not
// sent, not at "done".
TEST_F(CraftPeerWireTest, ARangeFetchContinuesAtTheRangesItDidntSend) {
    std::vector< LsnRange > ranges;
    for (int64_t i = 0; i <= int64_t{craft::wire::k_fetch_max_ranges}; ++i)
        ranges.emplace_back(2 * i, 2 * i);

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range(ranges, 0, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_TRUE(r->slots.empty());
    EXPECT_EQ(r->next, ranges[craft::wire::k_fetch_max_ranges].first);
}

// A single-member fetch asks the RAFT leader first: it holds every slot at or below the watermarks it proposed.
TEST_F(CraftPeerWireTest, ARangeFetchAsksTheLeaderFirst) {
    cluster_.write(1, 0, /*lba=*/3);
    cluster_.write(2, 0, /*lba=*/7);
    cluster_.elect(2);

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{1});
    EXPECT_EQ(r->slots[0].lba_off_bytes, 7u * k_page_size);
}

// A member that doesn't answer is skipped: the next one serves the request.
TEST_F(CraftPeerWireTest, ARangeFetchFallsBackToAnotherMember) {
    cluster_.write(2, 0, /*lba=*/7);
    cluster_.down(1);

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{1});
    EXPECT_EQ(r->slots[0].lba_off_bytes, 7u * k_page_size);
}

// A member that holds none of the request doesn't end the fetch: the next member is asked, or else, if no member holds
// any of it, the first empty answer is returned. Otherwise the member asked first on every pass would leave the slots
// missing for good.
TEST_F(CraftPeerWireTest, AnEmptyReplyAsksAnotherMember) {
    cluster_.write(2, 0, /*lba=*/7);

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{1});
    EXPECT_EQ(r->slots[0].lba_off_bytes, 7u * k_page_size);

    auto none = homeblocks::detail::sync_get(fetcher(0).fetch_range({{5, 6}}, 0, 0));
    ASSERT_TRUE(none.has_value()) << none.error().message();
    EXPECT_TRUE(none->slots.empty());
    EXPECT_EQ(none->next, -1);
}

// Nor does a member that reclaimed the request: members reclaim on their own, and another may still hold it. If none
// does, the reply naming the reclaim is returned, not an empty one: the caller needs a snapshot, not another pass.
TEST_F(CraftPeerWireTest, AReclaimedReplyAsksAnotherMember) {
    cluster_.write(1, 0, /*lba=*/3);
    cluster_.write(2, 0, /*lba=*/7);
    cluster_.elect(1);
    cluster_.rewrite = [](uint32_t member, craft::fetch_result& r) {
        if (member != 1) return;
        r.slots.clear();
        r.next = -1;
        r.reclaimed_below = 1;
    };

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));
    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{1}) << "member 2 still holds it";
    EXPECT_EQ(r->slots[0].lba_off_bytes, 7u * k_page_size);

    cluster_.down(2);
    auto reclaimed = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));
    ASSERT_TRUE(reclaimed.has_value()) << reclaimed.error().message();
    EXPECT_TRUE(reclaimed->slots.empty());
    EXPECT_EQ(reclaimed->reclaimed_below, 1) << "no member holds it";
}

// A reply with slots and a reclaim below them names no reclaim: the hole is asked for alone on the next pass, of every
// member, and another may hold it.
TEST_F(CraftPeerWireTest, AReplyWithSlotsDefersItsReclaim) {
    for (uint32_t m : {1u, 2u})
        for (int64_t lsn = 0; lsn < 3; ++lsn)
            cluster_.write(m, lsn, /*lba=*/static_cast< lba_t >(m * 10 + lsn));
    cluster_.elect(1);
    cluster_.rewrite = [](uint32_t member, craft::fetch_result& r) {
        if (member != 1) return;
        std::erase_if(r.slots, [](auto const& slot) { return slot.lsn == 0; });
        if (r.slots.empty()) r.next = -1;
        r.reclaimed_below = 1;
    };

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 2}}, 0, 0));
    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{2});
    EXPECT_EQ(r->slots[0].lsn, 1);
    EXPECT_EQ(r->reclaimed_below, -1) << "deferred";

    auto hole = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));
    ASSERT_TRUE(hole.has_value()) << hole.error().message();
    ASSERT_EQ(hole->slots.size(), size_t{1}) << "member 2 holds it";
    EXPECT_EQ(hole->slots[0].lba_off_bytes, 20u * k_page_size);
}

// When no other member leads (here, this member does), the donors take turns from pass to pass: a caller that
// discarded what one sent (catch-up drops the slots a login dropped, from a donor that missed the login) gets another
// donor's copy when it asks again, not the same one. A continuation (a request starting above the previous one) stays
// with the pass's donor, so its pages don't alternate between donors.
TEST_F(CraftPeerWireTest, ARangeFetchRotatesTheDonorsFromPassToPass) {
    for (int64_t l : {0, 1}) {
        cluster_.write(1, l, /*lba=*/3 + l);
        cluster_.write(2, l, /*lba=*/5 + l);
    }
    auto const donor_of = [](JournalSlot const& s) { return s.lba_off_bytes / k_page_size - s.lsn; };
    auto const fetch = [this](int64_t lsn) {
        auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{lsn, lsn}}, 0, 0));
        EXPECT_TRUE(r.has_value());
        EXPECT_EQ(r->slots.size(), size_t{1});
        return r->slots.at(0);
    };

    auto const first = donor_of(fetch(0));
    EXPECT_EQ(donor_of(fetch(1)), first) << "a continuation stays with the pass's donor";
    auto const second = donor_of(fetch(0));
    EXPECT_NE(second, first) << "a new pass moves to the other donor";
    EXPECT_EQ(donor_of(fetch(1)), second);
    EXPECT_EQ(donor_of(fetch(0)), first) << "and back";

    // A member that leads stays first on every pass.
    cluster_.elect(2);
    for (int pass = 0; pass < 3; ++pass)
        EXPECT_EQ(donor_of(fetch(0)), 5u) << "pass " << pass;
}

// A member whose CRAFT session changes between the replies of one answer (a login there, between pages, can drop
// slots) isn't counted: its replies before and after don't make one answer, and an omission in either isn't "not
// held".
TEST_F(CraftPeerWireTest, AQuorumFetchLeavesOutAMemberWhoseSessionChangedBetweenPages) {
    int64_t const n = static_cast< int64_t >(k_peer_fetch_max_slots) + 10;
    std::vector< int64_t > lsns;
    for (int64_t l = 0; l < n; ++l) {
        cluster_.write(1, l, /*lba=*/l);
        cluster_.write(2, l, /*lba=*/l);
        lsns.push_back(l);
    }
    std::map< uint32_t, uint64_t > replies;
    cluster_.rewrite = [&replies](uint32_t member, craft::fetch_result& r) {
        auto const page = replies[member]++;
        if (member == 1) r.session_term = page; // a login between its first and second page
    };

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum(lsns, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), size_t{1});
    EXPECT_EQ(r->front().member, test_member_id(2));
    EXPECT_EQ(r->front().slots.size(), static_cast< size_t >(n));
    EXPECT_EQ(replies[1], 2u);
}

// A reply whose `next` or retention floor is a sentinel other than -1, or whose floor is above the request, is refused
// whole: a `next` of -2 would otherwise read as "covered all of it", so its omissions as "not held".
TEST_F(CraftPeerWireTest, AReplyWithAnInvalidSentinelIsNotUsed) {
    for (auto const& bad : {std::pair< int64_t, int64_t >{-2, -1}, {-1, -2}, {-1, 3}}) {
        cluster_.rewrite = [bad](uint32_t, craft::fetch_result& r) {
            r.next = bad.first;
            r.reclaimed_below = bad.second;
        };

        auto range = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 1}}, 0, 0));
        EXPECT_FALSE(range.has_value()) << "next=" << bad.first << " reclaimed_below=" << bad.second;
        auto quorum = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum({0, 1}, 0));
        ASSERT_TRUE(quorum.has_value());
        EXPECT_TRUE(quorum->empty()) << "next=" << bad.first << " reclaimed_below=" << bad.second;
    }
}

// A reply that arrives after the call's deadline isn't used: the caller has already been told to give up waiting.
TEST_F(CraftPeerWireTest, AReplyAfterTheDeadlineIsNotUsed) {
    cluster_.write(1, 0, /*lba=*/3);
    cluster_.answer_after = std::chrono::milliseconds{60};

    auto range = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, /*timeout_ms=*/20));
    ASSERT_FALSE(range.has_value());
    EXPECT_EQ(range.error(), std::make_error_condition(std::errc::timed_out));

    auto quorum = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum({0}, /*timeout_ms=*/20));
    ASSERT_TRUE(quorum.has_value());
    EXPECT_TRUE(quorum->empty());
}

// A broadcast gets every member's whole answer, however many replies it takes; a member that is down is left out, and
// one that holds nothing answers with nothing.
TEST_F(CraftPeerWireTest, AQuorumFetchCollectsEachMembersWholeAnswer) {
    int64_t const n = 2 * static_cast< int64_t >(k_peer_fetch_max_slots) + 100;
    std::vector< int64_t > lsns;
    for (int64_t l = 0; l < n; ++l) {
        cluster_.write(1, l, /*lba=*/l);
        lsns.push_back(l);
    }

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum(lsns, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), size_t{2});
    std::map< craft::peer_id_t, size_t > held;
    for (auto const& reply : *r)
        held[reply.member] = reply.slots.size();
    EXPECT_EQ(held.at(test_member_id(1)), static_cast< size_t >(n));
    EXPECT_EQ(held.at(test_member_id(2)), size_t{0});

    cluster_.down(2);
    auto one = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum({0}, 0));
    ASSERT_TRUE(one.has_value());
    EXPECT_EQ(one->size(), size_t{1});
}

// A member that reclaimed part of the request isn't counted: its omissions there aren't "not held".
TEST_F(CraftPeerWireTest, AQuorumFetchLeavesOutAMemberThatReclaimed) {
    cluster_.reclaims = {{1, 0}};

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum({0, 1}, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), size_t{1});
    EXPECT_EQ(r->front().member, test_member_id(2));
}

// A data slot whose bytes can't be served (here: no state store, so its blocks aren't held) has none in its reply. It
// ends the reply rather than being left out of it, which would read as "not held here": a reply starting at it is
// refused, and the member isn't counted in a broadcast.
TEST_F(CraftPeerWireTest, ADataSlotWithoutItsPayloadIsNotReportedAbsent) {
    cluster_.write(1, 0, /*lba=*/0);
    std::vector< uint8_t > bytes(k_page_size, 0xab);
    auto w = homeblocks::detail::sync_get(
        cluster_.dev(1).write(craft::client_hdr{0, -1, -1}, 1, /*addr=*/k_page_size, k_page_size,
                              sisl::sg_list{.size = bytes.size(), .iovs = {iovec{bytes.data(), bytes.size()}}}));
    ASSERT_TRUE(w.has_value()) << w.error().message();

    auto const ended = homeblocks::detail::sync_get(
        serve_fetch_data(cluster_.dev(1), volume_id_t{},
                         craft::peer::encode_fetch_data_req(craft::peer_ctx{}, {{0, 1}}, /*max_bytes=*/0)));
    ASSERT_TRUE(ended.has_value()) << ended.error().message();
    ASSERT_EQ((*ended)->result.slots.size(), size_t{1});
    EXPECT_EQ((*ended)->result.next, 1);

    auto const refused = homeblocks::detail::sync_get(
        serve_fetch_data(cluster_.dev(1), volume_id_t{},
                         craft::peer::encode_fetch_data_req(craft::peer_ctx{}, {{1, 1}}, /*max_bytes=*/0)));
    ASSERT_FALSE(refused.has_value());

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_from_quorum({0, 1}, 0));
    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->size(), size_t{1});
    EXPECT_EQ(r->front().member, test_member_id(2));
}

// A login truncates the tail at its commit, before the session term moves at its apply: a fetch answered in between
// reports the new session, so a requester can't merge it with a page from before the login.
TEST_F(CraftPeerWireTest, AFetchReportsALoginCommittedButNotYetApplied) {
    for (auto i : {0u, 1u, 2u})
        for (int64_t l : {0, 1, 2})
            cluster_.write(i, l, /*lba=*/l);
    cluster_.dev(1).pause_apply();

    auto login = cluster_.login(0, /*client_token=*/42);
    ASSERT_TRUE(login.has_value()) << login.error().message();
    ASSERT_EQ(cluster_.dev(1).term(), 0u) << "the login is committed but not applied on member 1";

    auto reply = homeblocks::detail::sync_get(serve_fetch_data(
        cluster_.dev(1), volume_id_t{}, craft::peer::encode_fetch_data_req(craft::peer_ctx{}, {{0, 2}}, 0)));
    ASSERT_TRUE(reply.has_value()) << reply.error().message();
    EXPECT_EQ((*reply)->result.session_term, login->term);
    cluster_.dev(1).resume_apply();
}

TEST_F(CraftPeerWireTest, AResponderRefusesAnotherPartitionsFetch) {
    auto const request = craft::peer::encode_fetch_data_req(craft::peer_ctx{.partition_id = test_member_id(7)},
                                                            {{0, 0}}, /*max_bytes=*/0);

    auto r = homeblocks::detail::sync_get(serve_fetch_data(cluster_.dev(1), volume_id_t{}, request));

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
}

// A reply that doesn't decode is refused whole, and the fetch moves on to another member.
TEST_F(CraftPeerWireTest, AnUndecodableFetchReplyIsNotUsed) {
    cluster_.write(1, 0, /*lba=*/3);
    cluster_.write(2, 0, /*lba=*/5);
    cluster_.garbled = 1;

    auto r = homeblocks::detail::sync_get(fetcher(0).fetch_range({{0, 0}}, 0, 0));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    ASSERT_EQ(r->slots.size(), size_t{1});
    EXPECT_EQ(r->slots[0].lba_off_bytes, 5u * k_page_size);
}

// The single-member poll answers with the first member that replies.
TEST_F(CraftPeerWireTest, ASingleMemberPollAnswers) {
    cluster_.write(1, 0, /*lba=*/0);
    cluster_.down(2);

    auto r = homeblocks::detail::sync_get(fetcher(0).get_rs_commit_lsn(0, /*is_login=*/false));

    ASSERT_TRUE(r.has_value()) << r.error().message();
    EXPECT_EQ(r->lsns.last_append_lsn, 0);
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
