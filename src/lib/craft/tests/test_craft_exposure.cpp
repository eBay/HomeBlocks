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
#include <cstring>

#include <boost/uuid/random_generator.hpp>
#include <gtest/gtest.h>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include "craft/craft_exposure.hpp"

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

} // namespace
} // namespace homeblocks

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, logging);
    return RUN_ALL_TESTS();
}
