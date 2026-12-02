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
#include <algorithm>
#include <atomic>
#include <cstring>
#include <thread>

#include <boost/uuid/random_generator.hpp>
#include <gtest/gtest.h>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include "craft/craft_exposure.hpp"
#include "coro_helpers.hpp"

SISL_LOGGING_DEF(HOMEBLOCKS_LOG_MODS)
SISL_OPTIONS_ENABLE(logging)
SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)

namespace homeblocks {
namespace {

exposure_endpoint make_endpoint(int i) {
    return exposure_endpoint{.host = fmt::format("10.0.0.{}", i),
                             .port = static_cast< uint16_t >(4420 + i),
                             .username = fmt::format("user-{}", i),
                             .password = fmt::format("secret-{}", i)};
}

std::vector< peer_id_t > sorted_members(size_t n) {
    boost::uuids::random_generator gen;
    std::vector< peer_id_t > members(n);
    std::ranges::generate(members, [&gen] { return gen(); });
    std::ranges::sort(members);
    return members;
}

exposure_state make_exposed(size_t n_endpoints) {
    exposure_state s;
    s.epoch = 17;
    s.client = {.name = "10.9.8.7", .addr = "10.9.8.7"};
    int i = 0;
    for (auto const& m : sorted_members(n_endpoints)) {
        s.endpoints.emplace(m, make_endpoint(++i));
    }
    return s;
}

std::optional< exposure_state > round_trip(exposure_state const& s) {
    auto const buf = encode_exposure_state(s);
    return decode_exposure_state(buf.data(), buf.size());
}

// ── the record's image ────────────────────────────────────────────────────────

TEST(ExposureImageTest, RoundTripsUnexposedExposedAndEndpoints) {
    EXPECT_EQ(round_trip(exposure_state{}), exposure_state{});
    for (size_t n : {0, 1, 3}) {
        auto const s = make_exposed(n);
        EXPECT_EQ(round_trip(s), s) << n << " endpoints";
    }
}

TEST(ExposureImageTest, RejectsAnImageOfAnotherSizeOrVersion) {
    auto const buf = encode_exposure_state(make_exposed(2));
    EXPECT_FALSE(decode_exposure_state(buf.data(), buf.size() - 1));
    auto padded = buf;
    padded.push_back(0);
    EXPECT_FALSE(decode_exposure_state(padded.data(), padded.size()));
    EXPECT_FALSE(decode_exposure_state(buf.data(), 0));
    for (uint8_t const version : {0, 2}) {
        auto other = buf;
        other[0] = version;
        EXPECT_FALSE(decode_exposure_state(other.data(), other.size())) << "version " << int{version};
    }
}

TEST(ExposureImageTest, RejectsAnUnexposedStateHoldingAClientOrEndpoints) {
    auto with_client = make_exposed(0);
    with_client.epoch = 0;
    auto buf = encode_exposure_state(with_client);
    EXPECT_FALSE(decode_exposure_state(buf.data(), buf.size()));

    auto with_endpoint = make_exposed(1);
    with_endpoint.epoch = 0;
    with_endpoint.client = {};
    buf = encode_exposure_state(with_endpoint);
    EXPECT_FALSE(decode_exposure_state(buf.data(), buf.size()));
}

TEST(ExposureImageTest, RejectsAnExposedStateWithoutAClientName) {
    auto s = make_exposed(1);
    s.client.name.clear();
    auto const buf = encode_exposure_state(s);
    EXPECT_FALSE(decode_exposure_state(buf.data(), buf.size()));
}

TEST(ExposureImageTest, RejectsAnEndpointWithoutAHost) {
    auto s = make_exposed(2);
    s.endpoints.begin()->second.host.clear();
    auto const buf = encode_exposure_state(s);
    EXPECT_FALSE(decode_exposure_state(buf.data(), buf.size()));
}

// Two endpoints of one member, or members out of order: their bytes swapped in place.
TEST(ExposureImageTest, RejectsMembersOutOfOrderOrRepeated) {
    auto s = make_exposed(2);
    for (auto& [m, ep] : s.endpoints) {
        ep = make_endpoint(1); // equal lengths, so the records are the same size
    }
    auto const buf = encode_exposure_state(s);
    auto const first = std::search(buf.begin(), buf.end(), s.endpoints.begin()->first.begin(),
                                   s.endpoints.begin()->first.end()) -
        buf.begin();
    auto const second = std::search(buf.begin(), buf.end(), s.endpoints.rbegin()->first.begin(),
                                    s.endpoints.rbegin()->first.end()) -
        buf.begin();

    auto swapped = buf;
    std::swap_ranges(swapped.begin() + first, swapped.begin() + first + 16, swapped.begin() + second);
    EXPECT_FALSE(decode_exposure_state(swapped.data(), swapped.size()));

    auto repeated = buf;
    std::copy_n(buf.begin() + first, 16, repeated.begin() + second);
    EXPECT_FALSE(decode_exposure_state(repeated.data(), repeated.size()));
}

// ── applying the entries ──────────────────────────────────────────────────────

exposure_client const k_client{.name = "10.9.8.7", .addr = "10.9.8.7"};
exposure_client const k_other{.name = "10.9.8.6", .addr = "10.9.8.6"};

struct ExposureApplyTest : public ::testing::Test {
    std::vector< peer_id_t > members = sorted_members(3);
    exposure_state s;

    // Applies `e` at `lsn` twice: the second time changes nothing.
    ExposureApplied apply(int64_t lsn, ExposureEntry const& e) {
        auto const first = apply_exposure_entry(s, lsn, e);
        auto const after = s;
        auto const again = apply_exposure_entry(s, lsn, e);
        EXPECT_FALSE(again.changed) << "applied again at lsn " << lsn;
        EXPECT_EQ(again.reconcile, first.reconcile) << "applied again at lsn " << lsn;
        EXPECT_EQ(s, after) << "applied again at lsn " << lsn;
        return first;
    }
    AddEndpointEntry endpoint(uint64_t epoch, size_t member, int i) const {
        return AddEndpointEntry{.epoch = epoch, .member = members[member], .endpoint = make_endpoint(i)};
    }
    void expose_with_endpoints(int64_t lsn = 10) {
        apply(lsn, k_client);
        apply(lsn + 1, endpoint(lsn, 0, 1));
        apply(lsn + 2, endpoint(lsn, 1, 2));
    }
};

TEST_F(ExposureApplyTest, AnExposureOfAnUnexposedPartitionStartsAnEpochWithNoEndpoints) {
    auto const r = apply(10, k_client);
    EXPECT_TRUE(r.changed);
    EXPECT_TRUE(r.reconcile);
    EXPECT_EQ(s.epoch, 10u);
    EXPECT_EQ(s.client, k_client);
    EXPECT_TRUE(s.endpoints.empty());
}

TEST_F(ExposureApplyTest, TheSameClientAgainChangesNothingButReconciles) {
    expose_with_endpoints();
    auto const before = s;
    auto const r = apply(20, k_client);
    EXPECT_FALSE(r.changed);
    EXPECT_TRUE(r.reconcile);
    EXPECT_EQ(s, before);
}

TEST_F(ExposureApplyTest, AnotherClientOrTheSameNameFromAnotherAddressTakesOver) {
    for (auto const& next : {k_other, exposure_client{.name = k_client.name, .addr = "10.9.8.5"}}) {
        s = {};
        expose_with_endpoints();
        auto const r = apply(20, next);
        EXPECT_TRUE(r.changed);
        EXPECT_TRUE(r.reconcile);
        EXPECT_EQ(s.epoch, 20u);
        EXPECT_EQ(s.client, next);
        EXPECT_TRUE(s.endpoints.empty());
    }
}

TEST_F(ExposureApplyTest, AnEndpointOfTheCurrentEpochIsAddedOrReplaced) {
    apply(10, k_client);
    auto r = apply(11, endpoint(10, 0, 1));
    EXPECT_TRUE(r.changed);
    EXPECT_FALSE(r.reconcile);
    EXPECT_EQ(s.endpoints.at(members[0]), make_endpoint(1));

    r = apply(12, endpoint(10, 0, 5));
    EXPECT_TRUE(r.changed);
    EXPECT_EQ(s.endpoints.size(), 1u);
    EXPECT_EQ(s.endpoints.at(members[0]), make_endpoint(5));
}

TEST_F(ExposureApplyTest, AnEndpointOfAnotherEpochOrOfNoExposureIsIgnored) {
    auto r = apply(5, endpoint(4, 0, 1));
    EXPECT_FALSE(r.changed);
    EXPECT_EQ(s, exposure_state{});

    expose_with_endpoints(10);
    apply(20, k_other);
    auto const after_handover = s;
    r = apply(21, endpoint(10, 2, 3));
    EXPECT_FALSE(r.changed);
    EXPECT_EQ(s, after_handover);
}

TEST_F(ExposureApplyTest, AConcealOfTheExposedClientOrOfAnyClientClearsTheExposure) {
    for (auto const& name : {k_client.name, std::string{}}) {
        s = {};
        expose_with_endpoints();
        auto const r = apply(20, RemExposureEntry{name});
        EXPECT_TRUE(r.changed);
        EXPECT_FALSE(r.reconcile);
        EXPECT_EQ(s, exposure_state{}) << "name '" << name << "'";
    }
}

TEST_F(ExposureApplyTest, AConcealOfAnotherClientOrOfNoExposureChangesNothing) {
    auto r = apply(5, RemExposureEntry{k_client.name});
    EXPECT_FALSE(r.changed);
    EXPECT_EQ(s, exposure_state{});

    expose_with_endpoints();
    auto const before = s;
    r = apply(20, RemExposureEntry{k_other.name});
    EXPECT_FALSE(r.changed);
    EXPECT_EQ(s, before);
}

TEST_F(ExposureApplyTest, OnlyExposureEntriesParseAsOne) {
    auto key = serialize_add_exposure(k_client);
    auto const blob = sisl::blob{key.data(), static_cast< uint32_t >(key.size())};
    ASSERT_TRUE(parse_exposure_entry(CraftEntryType::AddExposure, blob));
    EXPECT_EQ(std::get< exposure_client >(*parse_exposure_entry(CraftEntryType::AddExposure, blob)), k_client);
    EXPECT_FALSE(parse_exposure_entry(CraftEntryType::AddEndpoint, blob));
    EXPECT_FALSE(parse_exposure_entry(CraftEntryType::InternalLogin, blob));
    EXPECT_TRUE(is_exposure_entry(CraftEntryType::RemExposure));
    EXPECT_FALSE(is_exposure_entry(CraftEntryType::CreateVolume));
    EXPECT_FALSE(is_exposure_entry(std::nullopt));
}

// A restart replays the log from HomeStore's last checkpoint onto a record that may already hold later entries: from
// any entry on, the replay ends where the log did.
TEST_F(ExposureApplyTest, ReplayingTheLogFromAnyEntryEndsInTheSameState) {
    std::vector< std::pair< int64_t, ExposureEntry > > const log{
        {10, k_client},
        {11, endpoint(10, 0, 1)},
        {12, endpoint(10, 1, 2)},
        {13, k_client},
        {14, k_other},
        {15, endpoint(10, 2, 3)}, // late, for the replaced exposure
        {16, endpoint(14, 0, 4)},
        {17, k_client},           // back to the first client: a new epoch
        {18, endpoint(10, 1, 2)}, // late, from the first client's first epoch
        {19, endpoint(17, 2, 5)},
        {20, RemExposureEntry{k_other.name}},
        {21, endpoint(17, 0, 6)},
        {22, RemExposureEntry{""}},
        {23, k_other},
        {24, endpoint(23, 1, 7)},
    };
    for (size_t end = 1; end <= log.size(); ++end) {
        exposure_state expected;
        for (size_t i = 0; i < end; ++i) {
            apply_exposure_entry(expected, log[i].first, log[i].second);
        }
        for (size_t from = 0; from < end; ++from) {
            auto replayed = expected;
            for (size_t i = from; i < end; ++i) {
                apply_exposure_entry(replayed, log[i].first, log[i].second);
            }
            EXPECT_EQ(replayed, expected) << "log up to " << end << ", replayed from " << from;
        }
    }
    exposure_state final_state;
    for (auto const& [lsn, e] : log) {
        apply_exposure_entry(final_state, lsn, e);
    }
    EXPECT_EQ(final_state.epoch, 23u);
    EXPECT_EQ(final_state.client, k_other);
    ASSERT_EQ(final_state.endpoints.size(), 1u);
    EXPECT_EQ(final_state.endpoints.at(members[1]), make_endpoint(7));
}

// ── reconcile: what this member publishes ─────────────────────────────────────

struct EndpointToPublishTest : public ExposureApplyTest {
    peer_id_t me;
    int mints{0};
    bool mint_fails{false};
    credential_fn mint = [this]() -> std::optional< std::pair< std::string, std::string > > {
        ++mints;
        if (mint_fails) { return std::nullopt; }
        return std::pair{fmt::format("minted-user-{}", mints), fmt::format("minted-secret-{}", mints)};
    };
    std::pair< std::string, uint16_t > const here{"10.0.0.50", 4500};

    void SetUp() override { me = members[2]; }
};

TEST_F(EndpointToPublishTest, NothingWhileUnexposedOrWhileTheReplicaCantServe) {
    EXPECT_FALSE(endpoint_to_publish(s, me, here, mint));
    apply(10, k_client);
    EXPECT_FALSE(endpoint_to_publish(s, me, std::nullopt, mint));
    EXPECT_FALSE(endpoint_to_publish(s, me, std::pair< std::string, uint16_t >{"", 4500}, mint));
    EXPECT_EQ(mints, 0);
}

TEST_F(EndpointToPublishTest, AMemberWithoutAnEndpointPublishesOneWithAFreshCredential) {
    expose_with_endpoints();
    auto const ep = endpoint_to_publish(s, me, here, mint);
    ASSERT_TRUE(ep);
    EXPECT_EQ(mints, 1);
    EXPECT_EQ(ep->host, here.first);
    EXPECT_EQ(ep->port, here.second);
    EXPECT_EQ(ep->username, "minted-user-1");
    EXPECT_EQ(ep->password, "minted-secret-1");
}

TEST_F(EndpointToPublishTest, NothingIfNoCredentialCanBeMade) {
    apply(10, k_client);
    mint_fails = true;
    EXPECT_FALSE(endpoint_to_publish(s, me, here, mint));
}

TEST_F(EndpointToPublishTest, NothingIfItsEndpointIsInTheStateAtThisAddress) {
    apply(10, k_client);
    apply(11,
          AddEndpointEntry{.epoch = 10,
                           .member = me,
                           .endpoint = {.host = here.first, .port = here.second, .username = "u", .password = "p"}});
    EXPECT_FALSE(endpoint_to_publish(s, me, here, mint));
    EXPECT_EQ(mints, 0);
}

TEST_F(EndpointToPublishTest, AMovedAddressIsPublishedAgainWithTheSameCredential) {
    apply(10, k_client);
    apply(11, AddEndpointEntry{.epoch = 10,
                               .member = me,
                               .endpoint = {.host = "10.0.0.49", .port = 4500, .username = "u", .password = "p"}});
    auto const ep = endpoint_to_publish(s, me, here, mint);
    ASSERT_TRUE(ep);
    EXPECT_EQ(mints, 0);
    EXPECT_EQ(*ep, (exposure_endpoint{.host = here.first, .port = here.second, .username = "u", .password = "p"}));
}

// ── reconcile: one run at a time ──────────────────────────────────────────────

TEST(ExposureReconcilerTest, TriggersDuringARunMakeExactlyOneMoreRun) {
    auto const id = boost::uuids::random_generator()();
    ExposureReconciler* self = nullptr;
    int runs = 0;
    ExposureReconciler reconciler{[&](volume_id_t) -> sisl::async::task< void > {
        if (++runs == 1) {
            for (int i = 0; i < 3; ++i) {
                EXPECT_FALSE(self->trigger(id));
            }
        }
        co_return;
    }};
    self = &reconciler;

    ASSERT_TRUE(reconciler.trigger(id));
    detail::sync_get(reconciler.drain(id));
    EXPECT_EQ(runs, 2);
    EXPECT_TRUE(reconciler.trigger(id)) << "no run is left in progress";
}

TEST(ExposureReconcilerTest, PartitionsRunIndependently) {
    boost::uuids::random_generator gen;
    auto const a = gen(), b = gen();
    std::vector< volume_id_t > ran;
    ExposureReconciler reconciler{[&](volume_id_t id) -> sisl::async::task< void > {
        ran.push_back(id);
        co_return;
    }};
    ASSERT_TRUE(reconciler.trigger(a));
    ASSERT_TRUE(reconciler.trigger(b));
    EXPECT_FALSE(reconciler.trigger(a));
    detail::sync_get(reconciler.drain(b));
    detail::sync_get(reconciler.drain(a));
    EXPECT_EQ(ran, (std::vector< volume_id_t >{b, a, a}));
}

// Triggers from many threads, each run on a thread of its own: a partition never runs twice at once, and every trigger
// is followed by a run that started after it.
TEST(ExposureReconcilerTest, ConcurrentTriggersNeverOverlapARunAndNoneIsLost) {
    constexpr int k_partitions = 4, k_threads = 8, k_triggers = 200;
    boost::uuids::random_generator gen;
    std::vector< volume_id_t > ids(k_partitions);
    std::ranges::generate(ids, [&gen] { return gen(); });
    std::array< std::atomic< int >, k_partitions > running{}, max_running{};
    std::array< std::atomic< uint64_t >, k_partitions > triggered{}, seen{};
    auto const index = [&ids](volume_id_t const& id) { return std::ranges::find(ids, id) - ids.begin(); };

    ExposureReconciler reconciler{[&](volume_id_t id) -> sisl::async::task< void > {
        auto const i = index(id);
        auto const now = ++running[i];
        int prev = max_running[i].load();
        while (now > prev && !max_running[i].compare_exchange_weak(prev, now)) {}
        seen[i].store(triggered[i].load());
        std::this_thread::yield();
        --running[i];
        co_return;
    }};

    std::mutex drains_mu;
    std::vector< std::thread > drains;
    std::vector< std::thread > triggers;
    for (int t = 0; t < k_threads; ++t) {
        triggers.emplace_back([&, t] {
            for (int n = 0; n < k_triggers; ++n) {
                auto const i = (t + n) % k_partitions;
                ++triggered[i];
                if (reconciler.trigger(ids[i])) {
                    std::lock_guard lk{drains_mu};
                    drains.emplace_back([&reconciler, id = ids[i]] { detail::sync_get(reconciler.drain(id)); });
                }
            }
        });
    }
    for (auto& t : triggers) {
        t.join();
    }
    for (auto& d : drains) {
        d.join();
    }
    for (int i = 0; i < k_partitions; ++i) {
        EXPECT_EQ(max_running[i].load(), 1) << "partition " << i;
        EXPECT_EQ(seen[i].load(), triggered[i].load()) << "partition " << i << ": a trigger had no run after it";
        EXPECT_TRUE(reconciler.trigger(ids[i]));
    }
}

} // namespace
} // namespace homeblocks

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, logging);
    return RUN_ALL_TESTS();
}
