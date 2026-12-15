/*********************************************************************************
 * Modifications Copyright 2017-2019 eBay Inc.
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
#include <filesystem>
#include <future>
#include <string>

#include <gtest/gtest.h>
#include <sisl/options/options.h>
#include <sisl/flip/flip_client.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <homestore/homestore.hpp>
#include <homestore/replication_service.hpp>
#include "hb_internal.hpp"
#include "home_blks_config.hpp"
#include "test_common.hpp"
#include <volume/volume.hpp>

SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)
SISL_OPTION_GROUP(test_volume_setup,
                  (num_vols, "", "num_vols", "number of volumes", ::cxxopts::value< uint32_t >()->default_value("2"),
                   "number"),
                  (gc_timer_nsecs, "", "gc_timer_nsecs", "gc timer in seconds",
                   ::cxxopts::value< uint32_t >()->default_value("5"), "seconds"),
                  (shutdown_timer_nsecs, "", "shutdown_timer_nsecs", "shutdown timer in seconds",
                   ::cxxopts::value< uint32_t >()->default_value("2"), "seconds"),
                  (craft, "", "craft", "run in CRAFT mode: every volume a CRAFT partition",
                   ::cxxopts::value< bool >()->default_value("false"), "true or false"),
                  (repl_port, "", "repl_port", "this node's RAFT port in CRAFT mode",
                   ::cxxopts::value< uint16_t >()->default_value("47452"), "port"));

// `config`: --config_path / --override_config, used to shorten HomeStore's repl dev reaper interval in CRAFT mode.
SISL_OPTIONS_ENABLE(logging, test_common_setup, test_volume_setup, config)
SISL_LOGGING_DECL(test_volume)

std::unique_ptr< test_common::HBTestHelper > g_helper;

using namespace homeblocks;

// In CRAFT mode, the cases whose IO is the legacy byte API skip: CRAFT volumes reject it.
static constexpr auto legacy_io = "its IO is the legacy byte API, which CRAFT volumes reject";

class VolumeTest : public ::testing::Test {
public:
    void SetUp() override {}

    // In CRAFT mode (--craft) every volume is a CRAFT partition, a one-member RAFT group on this node.
    static bool craft() { return SISL_OPTIONS["craft"].as< bool >(); }

    volume_info gen_vol_info(uint32_t vol_idx) {
        volume_info vol_info;
        vol_info.name = "vol_" + std::to_string(vol_idx);
        vol_info.size_bytes = 1024 * 1024 * 1024;
        vol_info.page_size = 4096;
        vol_info.id = boost::uuids::random_generator()();
        if (craft()) {
            // A CRAFT volume's id is its name's: the name is unique, so no case meets a group another case left behind.
            vol_info.name += "_" + boost::uuids::to_string(vol_info.id);
            vol_info.id = craft_volume_id(vol_info.name);
            vol_info.repl_mode = replication_mode::CRAFT;
            vol_info.members = {g_helper->svc_id()};
        }
        return vol_info;
    }

    template < typename Pred >
    static bool wait_until(Pred&& pred) {
        auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!pred() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return pred();
    }

    // Whether the volumes' destroys started (or ended). A CRAFT volume's starts as HomeStore's reaper destroys its RAFT
    // group, a second after its delete; a legacy volume's at once.
    static bool destroying(std::vector< volume_id_t > const& ids) {
        return std::ranges::all_of(ids, [](auto const& id) {
            auto const vol = g_helper->inst()->get_volume(id);
            return !vol || (*vol)->is_destroying();
        });
    }

    // Deletes a volume, resent as OM resends it while the volume's CRAFT group is still electing its leader (right
    // after a restart): NOT_LEADER, or OFFLINE while the group isn't active yet.
    template < typename HB >
    static status remove_resending(HB const& hb, volume_id_t const& id) {
        auto const electing = [](status const& st) {
            return craft() && !st &&
                (st.error() == craft::make_error_condition(craft::craft_error::NOT_LEADER) ||
                 st.error() == make_error_condition(volume_error::OFFLINE));
        };
        auto st = homeblocks::detail::sync_get(hb->remove_volume(id));
        for (auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
             electing(st) && std::chrono::steady_clock::now() < deadline;) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            st = homeblocks::detail::sync_get(hb->remove_volume(id));
        }
        return st;
    }
};

#ifdef _PRERELEASE
TEST_F(VolumeTest, ShutdownWithOutstandingRemoveVol) {
    if (craft()) { GTEST_SKIP() << legacy_io; }
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        uint32_t delay_sec = 6;
        g_helper->set_delay_flip("vol_fake_io_delay_simulation", delay_sec * 1000 * 1000 /*delay_usec*/, 2, 100);

        auto num_vols = 1ul;

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);

            // fake a write + read that will be delayed (the delay flip keeps them outstanding on the volume)
            sisl::sg_list fake_sgs{.size = 0, .iovs = {iovec{nullptr, 0}}};
            homeblocks::detail::detach(homeblocks::async_write(vol_ptr, 0, fake_sgs));
            homeblocks::detail::detach(homeblocks::async_read(vol_ptr, 0, fake_sgs));
        }

        auto const s = hb->get_stats();
        auto const dtype = hb->data_drive_type();
        LOGINFO("Stats: {}, drive_type: {}", s.to_string(), dtype);

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto id = vol_ids[i];
            auto ret = homeblocks::detail::sync_get(vol_mgr->remove_volume(id));
            ASSERT_TRUE(ret);
        }
    }

    g_helper->remove_flip("vol_fake_io_delay_simulation");

    g_helper->restart(2);

    // the destroy resumed on reboot completes
    ASSERT_TRUE(g_helper->wait_for_volumes_removed(vol_ids));
}

TEST_F(VolumeTest, ShutdownWithOutstandingIO) {
    if (craft()) { GTEST_SKIP() << legacy_io; }
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        uint32_t delay_sec = 6;
        g_helper->set_delay_flip("vol_fake_io_delay_simulation", delay_sec * 1000 * 1000 /*delay_usec*/, 2, 100);

        auto num_vols = 1ul;
        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);

            // fake a write + read that will be delayed (the delay flip keeps them outstanding on the volume)
            sisl::sg_list fake_sgs{.size = 0, .iovs = {iovec{nullptr, 0}}};
            homeblocks::detail::detach(homeblocks::async_write(vol_ptr, 0, fake_sgs));
            homeblocks::detail::detach(homeblocks::async_read(vol_ptr, 0, fake_sgs));
        }
    }

    g_helper->remove_flip("vol_fake_io_delay_simulation");

    // trigger graceful shutdown
    g_helper->restart(2);
}

TEST_F(VolumeTest, CreateDestroyVolumeWithOutstandingIO) {
    if (craft()) { GTEST_SKIP() << legacy_io; }
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        uint32_t delay_sec = 6;
        g_helper->set_delay_flip("vol_fake_io_delay_simulation", delay_sec * 1000 * 1000 /*delay_usec*/, 2, 100);

        auto num_vols = 1ul;

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);

            // fake a write + read that will be delayed (the delay flip keeps them outstanding on the volume)
            sisl::sg_list fake_sgs{.size = 0, .iovs = {iovec{nullptr, 0}}};
            homeblocks::detail::detach(homeblocks::async_write(vol_ptr, 0, fake_sgs));
            homeblocks::detail::detach(homeblocks::async_read(vol_ptr, 0, fake_sgs));
        }

        auto const s = hb->get_stats();
        auto const dtype = hb->data_drive_type();
        LOGINFO("Stats: {}, drive_type: {}", s.to_string(), dtype);

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto id = vol_ids[i];
            auto ret = homeblocks::detail::sync_get(vol_mgr->remove_volume(id));
            ASSERT_TRUE(ret);
            while (true) {
                auto delay_secs = 1;
                LOGINFO("Remove volume {} triggered, waiting for {} seconds for IO to complete",
                        boost::uuids::to_string(id), delay_secs);
                // sleep for a while
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_secs * 1000));
                auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
                if (!vol_ptr) { break; }
            }
        }
    }

    g_helper->remove_flip("vol_fake_io_delay_simulation");

    g_helper->restart(2);
}
#endif

TEST_F(VolumeTest, CreateDestroyVolume) {
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        auto num_vols = SISL_OPTIONS["num_vols"].as< uint32_t >();

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);
        }

        auto const s = hb->get_stats();
        auto const dtype = hb->data_drive_type();
        LOGINFO("Stats: {}, drive_type: {}", s.to_string(), dtype);

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto id = vol_ids[i];
            auto ret = homeblocks::detail::sync_get(vol_mgr->remove_volume(id));
            ASSERT_TRUE(ret);
            // verify the volume is not there
            ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));
        }
    }

    g_helper->restart(2);
}

// This instance runs legacy volumes (the default DISABLED mode): a CRAFT volume needs one in CRAFT mode.
TEST_F(VolumeTest, CraftVolumeNeedsCraftMode) {
    if (craft()) { GTEST_SKIP() << "a legacy-mode case"; }
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    vinfo.repl_mode = replication_mode::CRAFT;
    auto ret = homeblocks::detail::sync_get(g_helper->inst()->create_volume(std::move(vinfo)));
    ASSERT_FALSE(ret);
    EXPECT_EQ(ret.error(), std::errc::not_supported);
    EXPECT_FALSE(g_helper->inst()->get_volume(id));
}

TEST_F(VolumeTest, ALegacyVolumeHasNoExposure) {
    if (craft()) { GTEST_SKIP() << "a legacy-mode case"; }
    auto const hb = g_helper->inst();
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
    EXPECT_EQ(hb->get_exposure(id), std::nullopt);
    auto const r = homeblocks::detail::sync_get(hb->expose_volume(id, {.name = "c", .addr = "10.9.8.7"}));
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), std::errc::operation_not_supported);
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
}

TEST_F(VolumeTest, LegacyVolumeStatus) {
    if (craft()) { GTEST_SKIP() << legacy_io; }
    auto const hb = g_helper->inst();
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
    auto const before = hb->get_status(id);
    ASSERT_TRUE(before);
    EXPECT_EQ(before->id, id);
    EXPECT_EQ(before->state, volume_state::ONLINE);
    EXPECT_EQ(before->repl_mode, replication_mode::DISABLED);
    EXPECT_FALSE(before->raft);
    EXPECT_FALSE(before->craft);

    auto const io_size = hb->max_vol_io_size();
    {
        auto vol_ptr = hb->get_volume(id).value_or(nullptr);
        ASSERT_TRUE(vol_ptr != nullptr);
        auto data = sisl::make_byte_array(io_size, 512);
        sisl::sg_list sgs{.size = io_size, .iovs = {iovec{data->bytes(), io_size}}};
        ASSERT_TRUE(homeblocks::detail::sync_get(homeblocks::async_write(vol_ptr, 0, sgs)));
    }
    auto const after = hb->get_status(id);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->data_used_bytes, before->data_used_bytes + io_size);

    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));
    auto const gone = hb->get_status(id);
    ASSERT_FALSE(gone);
    EXPECT_EQ(gone.error(), volume_error::UNKNOWN_VOLUME);
}

// This instance runs legacy volumes, which aren't partitions: partition_ids() and purge_volume() are CRAFT's and
// refuse, and the volume is untouched.
TEST_F(VolumeTest, PartitionCallsInLegacyMode) {
    if (craft()) { GTEST_SKIP() << "a legacy-mode case"; }
    auto hb = g_helper->inst();
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
    auto const listed = hb->partition_ids();
    ASSERT_FALSE(listed);
    EXPECT_EQ(listed.error(), std::errc::operation_not_supported);
    auto const purged = homeblocks::detail::sync_get(hb->purge_volume(id));
    ASSERT_FALSE(purged);
    EXPECT_EQ(purged.error(), std::errc::operation_not_supported);
    EXPECT_TRUE(hb->get_volume(id)) << "untouched";
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));
}

TEST_F(VolumeTest, CreateVolumeThenRecover) {
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        auto num_vols = SISL_OPTIONS["num_vols"].as< uint32_t >();

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);
        }
    }

    g_helper->restart(2);

    // verify the volumes are still there
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        for (const auto& id : vol_ids) {
            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);
        }
    }

    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;
        for (const auto& id : vol_ids) {
            // Right after the restart, a CRAFT volume's group may still be electing its leader.
            auto ret = remove_resending(vol_mgr, id);
            ASSERT_TRUE(ret);
            // verify the volume is not there
            ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));
        }
    }

    ASSERT_TRUE(g_helper->wait_for_volumes_removed(vol_ids));
}

TEST_F(VolumeTest, DestroyVolumeCrashRecovery) {
    auto num_vols = SISL_OPTIONS["num_vols"].as< uint32_t >();
#ifdef _PRERELEASE
    // every volume crashes: each destroy checks the flip twice, in volume::destroy and in do_remove_volume
    g_helper->set_flip_point("vol_destroy_crash_simulation", 2 * num_vols);
#endif
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);
        }

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto id = vol_ids[i];
            auto ret = homeblocks::detail::sync_get(vol_mgr->remove_volume(id));
            ASSERT_TRUE(ret);
        }
        // the destroys crash before the restart
        ASSERT_TRUE(wait_until([&vol_ids] { return destroying(vol_ids); }));
    }
    // The stop waits for the destroys running, each of which crashes at the flip. A remove that backed off (a request
    // in flight on the volume, such as a checkpoint saving its CRAFT state) left its destroy to the reaper: it resumes
    // after the restart, and mustn't crash there, so the flip goes in between.
    g_helper->stop();
#ifdef _PRERELEASE
    g_helper->remove_flip("vol_destroy_crash_simulation");
#endif
    std::this_thread::sleep_for(std::chrono::seconds(2));
    g_helper->start();

    // the resumed destroys complete and the volumes are gone
    ASSERT_TRUE(g_helper->wait_for_volumes_removed(vol_ids));
}

#ifdef _PRERELEASE
TEST_F(VolumeTest, DestroyVolumeCrashBeforeChunkRelease) {
    if (craft()) { GTEST_SKIP() << legacy_io; }
    // Crash after the volume superblock is destroyed but before the chunks are released: after the restart nothing owns
    // the chunks, but their allocators still hold the volume's blks. Recovery has to reclaim them.
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    auto hb = g_helper->inst();
    auto const used_before = hb->get_stats().used_capacity_bytes;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
    {
        auto vol_ptr = hb->get_volume(id).value_or(nullptr);
        ASSERT_TRUE(vol_ptr != nullptr);

        // the contents don't matter, only the blks they take
        auto const io_size = hb->max_vol_io_size();
        auto data = sisl::make_byte_array(io_size, 512);
        for (uint64_t i = 0; i < 4; ++i) {
            sisl::sg_list sgs{.size = io_size, .iovs = {iovec{data->bytes(), io_size}}};
            ASSERT_TRUE(homeblocks::detail::sync_get(homeblocks::async_write(vol_ptr, i * io_size, sgs)));
        }
    }
    ASSERT_GT(hb->get_stats().used_capacity_bytes, used_before);

    // The volume is destroyed for good before the restart: only its chunks are left behind
    g_helper->set_flip_point("vol_destroy_crash_before_chunk_release");
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    hb.reset();
    g_helper->restart(2);

    // The blks of the destroyed volume are free again
    hb = g_helper->inst();
    ASSERT_TRUE(hb->get_volume(id).value_or(nullptr) == nullptr);
    ASSERT_EQ(hb->get_stats().used_capacity_bytes, used_before);
}

// Two removals of one volume at once (e.g. a GC pass and the removal that marked it DESTROYING): only the one that
// claims the destroy runs it.
TEST_F(VolumeTest, ConcurrentRemovesDestroyOnce) {
    auto hb = g_helper->inst();
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
    auto vol_ptr = hb->get_volume(id).value_or(nullptr);
    ASSERT_TRUE(vol_ptr != nullptr);

    // The first removal holds on to its claim; the second starts meanwhile, once the volume is DESTROYING.
    auto const hold = std::chrono::seconds(5);
    g_helper->set_delay_flip("vol_remove_delay_after_claim",
                             std::chrono::duration_cast< std::chrono::microseconds >(hold).count());
    auto const hold_over = std::chrono::steady_clock::now() + hold + std::chrono::seconds(1);
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    while (!vol_ptr->is_destroying()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (craft()) {
        // The first removal is the one HomeStore's reaper started as it destroyed the volume's group. With the group
        // gone, a purge starts another one of the replica.
        ASSERT_TRUE(wait_until([&id] { return !homestore::hs()->repl_service().get_repl_dev(id); }));
        ASSERT_TRUE(homeblocks::detail::sync_get(hb->purge_volume(id)));
    } else {
        ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
    }
    vol_ptr.reset();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));

    // Destroyed once: a volume created now takes the freed ordinal and keeps it. A second destroy would release that
    // ordinal and its chunks once more, now the new volume's: the next volume would get the same ordinal, or the
    // removals below would never settle.
    auto first = gen_vol_info(1);
    auto const first_id = first.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(first))));
    std::this_thread::sleep_until(hold_over);
    auto second = gen_vol_info(2);
    auto const second_id = second.id;
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(second))));
    EXPECT_NE(hb->get_volume(first_id).value()->ordinal(), hb->get_volume(second_id).value()->ordinal());

    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(first_id)));
    ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(second_id)));
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({first_id, second_id}));
}
#endif

TEST_F(VolumeTest, DestroyVolumeAfterIndexCrashRecovery) {
    // Crash after the index table is destroyed but before the volume superblock is: recovery finds a volume being
    // destroyed without index table and has to resume its destroy.
    auto num_vols = SISL_OPTIONS["num_vols"].as< uint32_t >();
#ifdef _PRERELEASE
    // every volume crashes: each destroy checks the flip twice, in volume::destroy and in do_remove_volume
    g_helper->set_flip_point("vol_destroy_crash_after_index_destroy", 2 * num_vols);
#endif
    std::vector< volume_id_t > vol_ids;
    {
        auto hb = g_helper->inst();
        auto vol_mgr = hb;

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto vinfo = gen_vol_info(i);
            auto id = vinfo.id;
            vol_ids.emplace_back(id);
            auto ret = homeblocks::detail::sync_get(vol_mgr->create_volume(std::move(vinfo)));
            ASSERT_TRUE(ret);

            auto vol_ptr = vol_mgr->get_volume(id).value_or(nullptr);
            // verify the volume is there
            ASSERT_TRUE(vol_ptr != nullptr);
        }

        for (uint32_t i = 0; i < num_vols; ++i) {
            auto id = vol_ids[i];
            auto ret = homeblocks::detail::sync_get(vol_mgr->remove_volume(id));
            ASSERT_TRUE(ret);
        }
        // the destroys crash before the restart
        ASSERT_TRUE(wait_until([&vol_ids] { return destroying(vol_ids); }));
    }
    // The stop waits for the destroys running, each of which crashes at the flip. A remove that backed off (a request
    // in flight on the volume, such as a checkpoint saving its CRAFT state) left its destroy to the reaper: it resumes
    // after the restart, and mustn't crash there, so the flip goes in between.
    g_helper->stop();
#ifdef _PRERELEASE
    g_helper->remove_flip("vol_destroy_crash_after_index_destroy");
#endif
    std::this_thread::sleep_for(std::chrono::seconds(2));
    g_helper->start();

    // the resumed destroys complete and the volumes are gone
    ASSERT_TRUE(g_helper->wait_for_volumes_removed(vol_ids));
}

TEST_F(VolumeTest, ShutdownWithBackedOffRemoveVol) {
    // A remove that finds IO outstanding marks the volume DESTROYING and backs off, leaving the destroy to the reaper.
    // Shutdown starting before the reaper gets to it must not wait for that destroy: it resumes on the next boot. In
    // CRAFT mode the remove is the replica's, which starts as HomeStore's reaper destroys the deleted group.
    auto vinfo = gen_vol_info(0);
    auto const id = vinfo.id;
    volume_handle vol_ptr;
    HomeBlocksImpl* hb_impl{nullptr};
    {
        auto hb = g_helper->inst();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb->create_volume(std::move(vinfo))));
        vol_ptr = hb->get_volume(id).value_or(nullptr);
        ASSERT_TRUE(vol_ptr != nullptr);

        // an outstanding IO makes the remove back off
        vol_ptr->inc_ref();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb->remove_volume(id)));
        while (!vol_ptr->is_destroying()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        hb_impl = dynamic_cast< HomeBlocksImpl* >(hb.get());
        ASSERT_TRUE(hb_impl != nullptr);
    }

    // Shutdown waits for the outstanding IO, so hb_impl stays valid until the IO completes below
    auto restarted = std::async(std::launch::async, []() { g_helper->restart(); });
    while (!hb_impl->is_shutting_down()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    // Meanwhile the control calls refuse: the node can't serve them, nor list what it holds.
    auto const refused = std::make_error_condition(std::errc::operation_not_supported);
    auto const removed = homeblocks::detail::sync_get(hb_impl->remove_volume(id));
    EXPECT_FALSE(removed);
    if (!removed) { EXPECT_EQ(removed.error(), refused); }
    auto const purged = homeblocks::detail::sync_get(hb_impl->purge_volume(id));
    EXPECT_FALSE(purged);
    if (!purged) { EXPECT_EQ(purged.error(), refused); }
    auto const listed = hb_impl->partition_ids();
    EXPECT_FALSE(listed);
    if (!listed) { EXPECT_EQ(listed.error(), refused); }
    vol_ptr->dec_ref();
    vol_ptr.reset();

    // A hung shutdown can't be cancelled, so abort instead of failing the test
    RELEASE_ASSERT(restarted.wait_for(std::chrono::seconds(60)) == std::future_status::ready,
                   "shutdown hangs on volume {} left DESTROYING by a backed-off remove", boost::uuids::to_string(id));
    restarted.get();

    // the destroy resumed on reboot completes
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}));
}

int main(int argc, char* argv[]) {
    int parsed_argc = argc;
    char** orig_argv = argv;

    std::vector< std::string > args;
    for (int i = 0; i < argc; ++i) {
        args.emplace_back(argv[i]);
    }

    ::testing::InitGoogleTest(&parsed_argc, argv);
    SISL_OPTIONS_LOAD(parsed_argc, argv, logging, test_common_setup, test_volume_setup, config);
    spdlog::set_pattern("[%D %T%z] [%^%l%$] [%n] [%t] %v");
    // The settings files (with any --override_config) are written there when HomeStore registers its settings.
    if (SISL_OPTIONS.count("config_path")) {
        std::filesystem::create_directories(SISL_OPTIONS["config_path"].as< std::string >());
    }

    auto const craft = SISL_OPTIONS["craft"].as< bool >();
    // Its own device files: the CRAFT run may run alongside the legacy one.
    g_helper =
        std::make_unique< test_common::HBTestHelper >(craft ? "test_volume_craft" : "test_volume", args, orig_argv);
    if (craft) {
        auto const port = SISL_OPTIONS["repl_port"].as< uint16_t >();
        g_helper->set_config_hook([port](home_blocks_config& cfg) {
            cfg.repl_mode = replication_mode::CRAFT;
            cfg.repl_svc_port = port;
            // A single node: every group has this node as its only member.
            cfg.lookup_peer = [port](peer_id_t const&) {
                return std::pair< std::string, uint16_t >{"127.0.0.1", port};
            };
        });
    }
    g_helper->setup();
    auto ret = RUN_ALL_TESTS();
    g_helper->teardown();

    return ret;
}
